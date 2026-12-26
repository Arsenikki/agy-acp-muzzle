// Command agy-acp-muzzle runs Google's Antigravity ACP kernel as a child
// process and relays ACP (JSON-RPC over NDJSON) between it and the client on
// stdio. By default it is a transparent pass-through; with --locked (or
// AGY_LOCKDOWN=1) the session is locked down for untrusted input (see
// docs/DESIGN.md).
//
// Usage:
//
//	agy-acp-muzzle [flags] [-- kernel-argv...]
//
// Without a kernel argv the kernel path comes from --kernel or
// $AGY_ACP_MUZZLE_KERNEL.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Arsenikki/agy-acp-muzzle/internal/policy"
	"github.com/Arsenikki/agy-acp-muzzle/internal/relay"
	"github.com/Arsenikki/agy-acp-muzzle/internal/sandbox"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) > 1 && os.Args[1] == sandboxExecArg {
		os.Exit(sandboxExecMain(os.Args[2:]))
	}
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("agy-acp-muzzle", flag.ContinueOnError)
	kernel := fs.String("kernel", os.Getenv("AGY_ACP_MUZZLE_KERNEL"), "path to the official agy_acp_server binary (or .par)")
	locked := fs.Bool("locked", truthy(os.Getenv("AGY_LOCKDOWN")), "locked session for untrusted input: no tools, no MCP, empty workdir (default from $AGY_LOCKDOWN)")
	tmpBase := fs.String("tmpdir", os.TempDir(), "where locked connections create their private directories")
	var sb sandboxConfig
	fs.BoolVar(&sb.disabled, "no-sandbox", false, "locked mode without the Landlock sandbox (debugging only)")
	fs.Var(&sb.exec, "sandbox-exec", "extra paths the locked kernel may execute (repeatable, comma-separated)")
	fs.Var(&sb.readOnly, "sandbox-ro", "extra paths the locked kernel may read")
	fs.Var(&sb.readWrite, "sandbox-rw", "extra paths the locked kernel may write")
	fs.Var(&sb.ports, "sandbox-port", "TCP ports the locked kernel may connect to (default 443)")
	verbose := fs.Bool("v", truthy(os.Getenv("AGY_ACP_MUZZLE_DEBUG")), "debug logging, incl. every client request's method (default from $AGY_ACP_MUZZLE_DEBUG)")
	var disabledTools listFlag
	fs.Var(&disabledTools, "disabled-tools", "built-in kernel tools to disable in open sessions (repeatable, comma-separated; replaces the default \"run_workflow\"; also $AGY_ACP_MUZZLE_DISABLED_TOOLS)")
	var additionalDirs listFlag
	fs.Var(&additionalDirs, "additional-dirs", "extra existing directories exposed to open sessions via ACP additionalDirectories (repeatable, comma-separated; also $AGY_ACP_MUZZLE_ADDITIONAL_DIRS)")
	turnGuard := fs.Bool("turn-guard", true, "fail turns that end in a kernel error text or without any output")
	turnTimeout := fs.Duration("turn-timeout", envDuration("AGY_ACP_MUZZLE_TURN_TIMEOUT", 10*time.Minute), "fail and cancel a turn whose kernel produces no output for this long (0 disables)")
	autoResume := fs.Bool("auto-resume", envBool("AGY_ACP_MUZZLE_AUTO_RESUME", true), "resume a conversation that stopped responding in a fresh session, with a transcript of the old one")
	toolTimeout := fs.Duration("tool-timeout", envDuration("AGY_ACP_MUZZLE_TOOL_TIMEOUT", 2*time.Hour), "while a tool call runs (e.g. a background command), allow this long without output instead (0: no limit)")
	autoContinue := fs.Int("auto-continue", envInt("AGY_ACP_MUZZLE_AUTO_CONTINUE", 2), "continue a turn the kernel's harness crashed in up to this many times before failing it (0 disables)")
	steerGrace := fs.Duration("steer-grace", envDuration("AGY_ACP_MUZZLE_STEER_GRACE", time.Second), "hold a cancel back this long: a prompt within it steers, cancelling the turn only once no tool call runs (0 forwards cancels at once)")
	steerWait := fs.Duration("steer-wait", envDuration("AGY_ACP_MUZZLE_STEER_WAIT", 30*time.Second), "when steering, cancel the turn after this long even if a tool call still runs")
	flatModels := fs.Bool("flat-models", false, "pass the kernel's flat per-thinking-level model list to the client (default: one model per family plus a thinking-level option)")
	noCache := fs.Bool("no-cache", false, "always start the kernel for initialize and session/new (no probe fast path)")
	idle := fs.Duration("idle-timeout", envDuration("AGY_ACP_MUZZLE_IDLE_TIMEOUT", 3*time.Minute), "stop the kernel after this long with nothing in flight; the next request restores it (0 disables)")
	convRetention, convMaxBytes, convRetentionErr, convMaxBytesErr := registerConversationFlags(fs)
	logFile := fs.String("log-file", os.Getenv("AGY_ACP_MUZZLE_LOG_FILE"), "append logs to this file instead of stderr (clients often discard stderr)")
	login := fs.Bool("login", false, "log the kernel in interactively (consumer OAuth) on a headless machine, then exit")
	showVersion := fs.Bool("version", false, "print version and exit")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	disabledTools = resolveDisabledTools(fs, disabledTools)
	additionalDirs = resolveAdditionalDirs(fs, additionalDirs)
	if *showVersion {
		fmt.Println(version)
		return 0
	}

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	// stdout carries the protocol, so logs never go there.
	var logOut io.Writer = os.Stderr
	if *logFile != "" {
		f, err := os.OpenFile(*logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			fmt.Fprintln(os.Stderr, "agy-acp-muzzle: open log file:", err)
			return 2
		}
		defer f.Close()
		logOut = f
	}
	log := slog.New(slog.NewTextHandler(logOut, &slog.HandlerOptions{Level: level})).With("pid", os.Getpid())
	if convRetentionErr != nil {
		log.Warn("invalid AGY_ACP_MUZZLE_CONVERSATION_RETENTION, using default", "err", convRetentionErr, "default", defaultConversationRetention)
	}
	if convMaxBytesErr != nil {
		log.Warn("invalid AGY_ACP_MUZZLE_CONVERSATION_MAX_BYTES, using default", "err", convMaxBytesErr)
	}
	startReaper(log)

	argv, err := kernelArgv(*kernel, fs.Args())
	if err != nil {
		log.Error("no kernel to run", "err", err)
		return 2
	}

	o := options{argv: argv, locked: *locked, tmpBase: *tmpBase, sandbox: sb, flatModels: *flatModels, disabledTools: disabledTools, additionalDirs: additionalDirs, idleTimeout: *idle, turnGuard: *turnGuard, turnTimeout: *turnTimeout, toolTimeout: *toolTimeout, autoResume: *autoResume, autoContinue: *autoContinue, steerGrace: *steerGrace, steerWait: *steerWait, convRetention: *convRetention, convMaxBytes: *convMaxBytes, cache: !*noCache, stdin: os.Stdin, stdout: os.Stdout}
	if o.srcHome, err = sourceGeminiHome(); err != nil {
		log.Error("cannot resolve the Gemini home", "err", err)
		return 1
	}
	if *login {
		if err := runLogin(log, argv, o.srcHome, os.Stdin, os.Stderr); err != nil {
			log.Error("login failed", "err", err)
			return 1
		}
		return 0
	}
	code, err := serve(log, o)
	if err != nil {
		log.Error("relay failed", "err", err)
		if code == 0 {
			code = 1
		}
	}
	return code
}

// kernelArgv resolves the kernel command line. An explicit argv after "--"
// wins; otherwise the kernel path is used, with the "--uid=" flag the official
// linux .par build expects.
func kernelArgv(kernel string, rest []string) ([]string, error) {
	if len(rest) > 0 {
		return rest, nil
	}
	kernel = strings.TrimSpace(kernel)
	if kernel == "" {
		return nil, errors.New("set --kernel or AGY_ACP_MUZZLE_KERNEL, or pass the kernel argv after --")
	}
	if strings.HasSuffix(filepath.Base(kernel), ".par") {
		return []string{kernel, "--uid="}, nil
	}
	return []string{kernel}, nil
}

// options configures one serve call.
type options struct {
	argv           []string // kernel command line
	locked         bool     // apply the locked policy
	tmpBase        string   // parent of a locked connection's private directories
	srcHome        string   // Gemini home holding the kernel credentials (locked)
	sandbox        sandboxConfig
	idleTimeout    time.Duration // stop an idle kernel after this long (0: never)
	cache          bool          // answer probes from the kernel's cached answers
	flatModels     bool          // keep the kernel's flat per-thinking-level model list
	turnGuard      bool          // fail kernel-error and empty turns
	disabledTools  []string      // built-in tools taken away from open sessions
	additionalDirs []string      // extra directories exposed to open sessions
	turnTimeout    time.Duration // fail a turn after this long without kernel output
	toolTimeout    time.Duration // the same while a tool call runs
	autoResume     bool          // resume stuck conversations in a fresh session
	autoContinue   int           // continuations of a turn after harness crashes
	steerGrace     time.Duration // hold a cancel back this long to see whether it steers
	steerWait      time.Duration // longest wait for a safe point when steering
	convRetention  time.Duration // delete inactive conversations older than this (0 disables)
	convMaxBytes   int64         // cap conversation dir size in bytes (<=0 disables)
	stdin          io.Reader     // client -> muzzle
	stdout         io.Writer     // muzzle -> client
}

const (
	defaultConversationRetention = 48 * time.Hour
	conversationPruneInterval    = time.Hour
)

// serve starts the kernel, relays until its output ends and returns its exit
// code.
func serve(log *slog.Logger, o options) (int, error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	argv := o.argv
	var kernelEnv []string // nil: inherit
	var r struct{ FromClient, FromKernel relay.Filter }
	if o.locked {
		if !o.sandbox.disabled {
			// Fail closed before touching anything.
			if _, err := sandbox.Check(); err != nil {
				return 1, fmt.Errorf("locked mode needs Landlock (--no-sandbox runs without it): %w", err)
			}
		}
		env, err := prepareLocked(o.tmpBase, o.srcHome)
		if err != nil {
			return 1, err
		}
		defer func() {
			if err := env.Cleanup(); err != nil {
				log.Warn("cleanup of locked directories failed", "err", err)
			}
		}()
		kernelEnv = env.KernelEnv(os.Environ())
		if o.sandbox.disabled {
			log.Warn("locked session without Landlock sandbox")
		} else {
			rules, err := kernelRules(o.argv[0], env.root, o.sandbox)
			if err != nil {
				return 1, err
			}
			var rulesEnv string
			if argv, rulesEnv, err = sandboxedArgv(o.argv, rules); err != nil {
				return 1, err
			}
			kernelEnv = append(kernelEnv, rulesEnv)
			log.Debug("landlock rules", "exec", rules.Exec, "readWrite", rules.ReadWrite, "connectTCP", rules.ConnectTCP)
		}
		p := policy.NewLocked(env.Workdir)
		r.FromClient, r.FromKernel = p.FromClient, p.FromKernel
		log.Debug("locked session", "workdir", env.Workdir)
	}

	if !o.locked && (len(o.disabledTools) > 0 || len(o.additionalDirs) > 0) {
		r.FromClient = (&policy.Open{DisabledTools: o.disabledTools, AdditionalDirs: o.additionalDirs}).FromClient
	}
	start := func() (*relay.Process, error) {
		return startKernel(log, argv, filepath.Dir(o.argv[0]), kernelEnv, os.Stderr)
	}

	// The supervisor ends when the client's input ends; a termination
	// signal ends it the same way, so the kernel is stopped cleanly.
	clientIn, closeClient := io.Pipe()
	go func() {
		_, err := io.Copy(closeClient, o.stdin)
		closeClient.CloseWithError(err)
	}()
	go func() {
		<-ctx.Done()
		closeClient.Close()
	}()

	s := &relay.Supervisor{
		ClientIn:          clientIn,
		ClientOut:         o.stdout,
		Start:             start,
		FromClient:        r.FromClient,
		FromKernel:        r.FromKernel,
		IdleTimeout:       o.idleTimeout,
		TurnGuard:         o.turnGuard,
		HideModelVariants: !o.flatModels,
		TurnTimeout:       o.turnTimeout,
		ToolTimeout:       o.toolTimeout,
		AutoResume:        o.autoResume,
		AutoContinue:      o.autoContinue,
		SteerGrace:        o.steerGrace,
		SteerWait:         o.steerWait,
		Log:               log,
	}
	if o.cache {
		s.Cache, s.Sessions = probeCache(log, o)
	}
	if !o.locked && o.srcHome != "" {
		s.Live = &relay.LiveRegistry{Dir: filepath.Join(o.srcHome, "antigravity-acp", "agy-acp-muzzle", "live")}
		convDir := filepath.Join(o.srcHome, "antigravity-acp", "conversations")
		s.QuotaError = func(session string) string { return relay.StoredQuotaError(convDir, session, time.Now()) }
	}
	if log.Enabled(ctx, slog.LevelDebug) {
		s.FromClient = traced(log, s.FromClient)
	}

	var (
		pruneCancel context.CancelFunc
		pruneDone   chan struct{}
	)
	if o.srcHome != "" && (o.convRetention > 0 || o.convMaxBytes > 0) {
		pruneCtx, cancel := context.WithCancel(ctx)
		pruneCancel = cancel
		pruneDone = make(chan struct{})
		liveDir := filepath.Join(o.srcHome, "antigravity-acp", "agy-acp-muzzle", "live")
		pruner := &relay.Pruner{
			Dir:       filepath.Join(o.srcHome, "antigravity-acp", "conversations"),
			LockPath:  filepath.Join(o.srcHome, "antigravity-acp", "agy-acp-muzzle", "prune.lock"),
			Retention: o.convRetention,
			MaxBytes:  o.convMaxBytes,
			LiveSessions: func() map[string]bool {
				live := (&relay.LiveRegistry{Dir: liveDir}).Active()
				for _, id := range s.LiveSessionIDs() {
					live[id] = true
				}
				return live
			},
			Log: log,
		}
		go func() {
			defer close(pruneDone)
			pruner.RunOnce(pruneCtx)
			ticker := time.NewTicker(conversationPruneInterval)
			defer ticker.Stop()
			for {
				select {
				case <-pruneCtx.Done():
					return
				case <-ticker.C:
					pruner.RunOnce(pruneCtx)
				}
			}
		}()
	}

	err := s.Run()
	if pruneCancel != nil {
		pruneCancel()
		<-pruneDone
	}
	if err != nil {
		return 1, err
	}
	return 0, nil
}

func registerConversationFlags(fs *flag.FlagSet) (ret *time.Duration, maxBytes *int64, retErr, maxErr error) {
	retDef, retErr := parseEnvDuration("AGY_ACP_MUZZLE_CONVERSATION_RETENTION", defaultConversationRetention)
	maxDef, maxErr := parseEnvInt64("AGY_ACP_MUZZLE_CONVERSATION_MAX_BYTES", 0)
	ret = fs.Duration("conversation-retention", retDef, "delete inactive Antigravity conversation files older than this (0 disables)")
	maxBytes = fs.Int64("conversation-max-bytes", maxDef, "cap total Antigravity conversation bytes on disk, deleting oldest inactive first (<=0 disables)")
	return ret, maxBytes, retErr, maxErr
}

func parseEnvDuration(name string, def time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(v) == "" {
		return def, nil
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return def, err
	}
	return d, nil
}

func parseEnvInt64(name string, def int64) (int64, error) {
	v, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(v) == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return def, err
	}
	return n, nil
}

// envDuration reads a duration from the environment, falling back to def.
func envDuration(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(name)); err == nil {
		return d
	}
	return def
}

func envInt(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return def
}

// envBool reads a boolean from the environment (see truthy), falling back to
// def when unset.
func envBool(name string, def bool) bool {
	if v, ok := os.LookupEnv(name); ok && strings.TrimSpace(v) != "" {
		return truthy(v)
	}
	return def
}
