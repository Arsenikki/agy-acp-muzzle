package relay

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Arsenikki/agy-acp-muzzle/internal/acp"
)

// Process is one running kernel.
type Process struct {
	Stdin  io.WriteCloser
	Stdout io.Reader
	// Stop terminates the kernel and waits for it to exit.
	Stop func() error
}

// Starter starts a kernel.
type Starter func() (*Process, error)

// svIDPrefix marks requests the supervisor sends while restoring a kernel.
// It extends the policy's prefix, so a policy also never forwards them.
const svIDPrefix = "agy-acp-muzzle-sv-"

// Supervisor relays one client connection to a kernel it starts on demand.
// It stops the kernel after IdleTimeout with nothing in flight and, on the
// next client request, restarts it and restores the connection: initialize,
// session/load for every session the client opened, and the client's mode
// and model settings. The client sees one continuous connection.
type Supervisor struct {
	ClientIn  io.Reader
	ClientOut io.Writer
	Start     Starter

	FromClient Filter // applied to client -> kernel lines
	FromKernel Filter // applied to kernel -> client lines

	// IdleTimeout stops an idle kernel; zero keeps it running.
	IdleTimeout time.Duration
	// ReplayLinger is how long a kernel started only for a session/load
	// replay stays after answering it (default 1 s).
	ReplayLinger time.Duration
	// RestoreTimeout bounds each request of a restore (default 2 minutes).
	RestoreTimeout time.Duration
	Log            *slog.Logger

	// TurnGuard fails turns that end in a kernel error text or with no
	// output; TurnTimeout fails and cancels a turn whose kernel is silent
	// for that long (zero disables). See turns.go.
	TurnGuard   bool
	TurnTimeout time.Duration
	// ToolTimeout replaces TurnTimeout while a tool call of the turn is still
	// running: the kernel is silent while it waits for a background command
	// (zero: wait for the tool however long it takes).
	ToolTimeout time.Duration
	// AutoResume resumes a stuck conversation in a fresh kernel session (see resume.go).
	AutoResume bool
	// AutoContinue is how often a turn the kernel's harness crashed in is
	// continued before the crash reaches the client (zero disables).
	AutoContinue int
	// QuotaError, if set, returns the kernel's quota error recorded for a
	// kernel session (see StoredQuotaError), to explain turns that end
	// without output or time out.
	QuotaError func(session string) string

	// SteerGrace holds a cancel back from the kernel this long: a prompt
	// within it steers, cancelling the turn only at the next safe point (no
	// tool call running), waiting at most SteerWait. Zero forwards cancels at
	// once. See steer.go.
	SteerGrace time.Duration
	SteerWait  time.Duration

	// HideModelVariants drops the kernel's flat per-thinking-level model list
	// from results, leaving one model per family plus the thinking_level option
	// (see models.go).
	HideModelVariants bool

	// Cache, if set, answers initialize and session/new without a kernel
	// (see lazy.go); Sessions persists the placeholder ids it hands out.
	Cache    Cache
	Sessions SessionStore
	// Live, if set, registers active kernel session IDs across processes so
	// concurrent conversation pruning never deletes a live session.
	Live *LiveRegistry

	liveMu       sync.Mutex
	liveSnapshot []string
	lazy         map[string]*lazySession // placeholder -> session
	fillRelease  func()                  // held while this connection fills a cold cache
	startRelease func()                  // held while starting/restoring a kernel
	// replayKernel is set while a kernel started only to answer a client's
	// session/load replays the history: the start lock stays held until the
	// load is answered, and the kernel is then stopped unless something else
	// is in flight (see replayed).
	replayKernel bool
	// replayLinger is set once a replay kernel answered the load: it stays
	// ReplayLinger longer (holding the start lock) for output the kernel sends
	// after the answer, such as its slash commands, then stops.
	replayLinger     bool
	realToLazy       map[string]string // kernel session id -> placeholder
	turns            map[string]*turn  // prompt request id -> turn
	resumes          []*turn           // stuck turns the main loop resumes (see resume.go)
	lastKernelOutput time.Time
	blockedBy        string // last logged reason the kernel could not idle

	clientCh     chan []byte
	clientClosed bool                 // client input ended while the loop was blocked
	backlog      [][]byte             // client lines read while the loop was blocked
	trigger      *trigger             // client request being handled (see cancel.go)
	draining     map[string]time.Time // kernel session -> cancelled turn not yet over
	held         map[string][][]byte  // kernel session -> prompts waiting for the drain
	steers       map[string]*steer    // kernel session -> cancel held back (see steer.go)

	toClient *lineWriter
	k        *kernelConn
	seq      int

	// What the client set up, as forwarded to the kernel (after policy).
	init     []byte
	sessions map[string]*sessionRec
	order    []string // session ids in creation order
	pending  map[string]pendingSession

	inflightClient map[string]string // client request id -> method
	inflightKernel map[string]bool   // kernel request ids awaiting the client
}

type sessionRec struct {
	params        json.RawMessage // session/new|load|resume params (without sessionId for new)
	settings      [][]byte        // forwarded set_mode / set_model / set_config_option lines
	configOptions json.RawMessage // last known configOptions array, for lazy set_config_option
}

type pendingSession struct {
	method string
	params json.RawMessage
}

type kernelConn struct {
	proc  *Process
	lines chan []byte // closed when the kernel's output ends
	out   chan []byte // lines for the kernel, written by writeLines
	done  chan struct{}
}

// kernelQueue is how many lines may wait for the kernel to read its stdin
// before the main loop blocks.
const kernelQueue = 4096

// Run serves the client until its input ends.
func (s *Supervisor) Run() error {
	if s.Log == nil {
		s.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if s.RestoreTimeout == 0 {
		s.RestoreTimeout = 2 * time.Minute
	}
	if s.ReplayLinger == 0 {
		s.ReplayLinger = time.Second
	}
	s.toClient = newLineWriter(s.ClientOut)
	defer s.toClient.Close(5 * time.Second) // runs last: flush the final answers
	s.sessions = map[string]*sessionRec{}
	s.pending = map[string]pendingSession{}
	s.inflightClient = map[string]string{}
	s.inflightKernel = map[string]bool{}
	s.lazy = map[string]*lazySession{}
	s.realToLazy = map[string]string{}
	s.turns = map[string]*turn{}
	s.draining = map[string]time.Time{}
	s.held = map[string][][]byte{}
	s.steers = map[string]*steer{}

	s.clientCh = make(chan []byte)
	go readLines(s.ClientIn, s.clientCh, nil)

	idle := time.NewTimer(time.Hour)
	idle.Stop()
	// Tick often enough for the shortest limit: cancelled-turn drains, and with
	// AutoResume the early give-ups on silent turns (see turnLimit).
	tick := min(watchdogInterval(s.TurnTimeout), watchdogInterval(drainTimeout))
	if s.AutoResume && s.TurnTimeout > 0 {
		tick = min(tick, watchdogInterval(resumeRetryTimeout), watchdogInterval(resumeSilentTimeout))
	}
	watchdog := time.NewTicker(tick)
	defer watchdog.Stop()
	steerTicker := time.NewTicker(steerTick)
	defer steerTicker.Stop()
	defer s.stopKernel("client gone")
	defer s.releaseFill()
	defer s.releaseStart()
	if s.Live != nil {
		defer func() { _ = s.Live.Close() }()
	}

	for {
		if len(s.resumes) > 0 {
			s.runResumes()
			s.armIdle(idle)
		}
		// Client lines queued while the loop was blocked come first, in order.
		if len(s.backlog) > 0 {
			line := s.backlog[0]
			s.backlog = s.backlog[1:]
			if err := s.fromClient(line); err != nil {
				return err
			}
			s.armIdle(idle)
			continue
		}
		if s.clientClosed {
			return nil
		}
		var kernelLines chan []byte
		if s.k != nil {
			kernelLines = s.k.lines
		}
		var steerC <-chan time.Time
		if len(s.steers) > 0 {
			steerC = steerTicker.C
		}
		select {
		case line, ok := <-s.clientCh:
			if !ok {
				return nil
			}
			if err := s.fromClient(line); err != nil {
				return err
			}
		case line, ok := <-kernelLines:
			if !ok {
				s.kernelExited()
				break
			}
			if err := s.fromKernel(line); err != nil {
				return err
			}
		case <-idle.C:
			if s.idle() {
				reason := "idle"
				if s.replayLinger {
					reason = "history replayed"
				}
				s.stopKernel(reason)
			}
		case now := <-watchdog.C:
			// A tick is not activity: re-arming the idle timer on every
			// tick would postpone idle shutdown forever.
			stalled := s.checkStalledTurns(now)
			if expired := s.expireDrains(now); !stalled && !expired {
				continue
			}
		case now := <-steerC:
			if !s.checkSteers(now) {
				continue
			}
		}
		s.armIdle(idle)
	}
}

func (s *Supervisor) idle() bool {
	return s.k != nil && len(s.inflightClient) == 0 && len(s.inflightKernel) == 0
}

func (s *Supervisor) armIdle(t *time.Timer) {
	t.Stop()
	if s.replayLinger && s.idle() {
		t.Reset(s.ReplayLinger)
		return
	}
	if s.IdleTimeout > 0 && s.idle() {
		t.Reset(s.IdleTimeout)
		s.blockedBy = ""
		return
	}
	if s.k != nil && s.IdleTimeout > 0 {
		// Say once per change what keeps the kernel from idling.
		if why := fmt.Sprintf("client=%v kernel=%v", s.inflightClient, s.inflightKernel); why != s.blockedBy {
			s.blockedBy = why
			s.Log.Debug("idle blocked", "inflight", why)
		}
	}
}

func (s *Supervisor) fromClient(line []byte) error {
	d := Decision{Forward: line}
	if s.FromClient != nil {
		d = s.FromClient(line)
	}
	if d.Reply != nil {
		if err := s.toClient.WriteLine(d.Reply); err != nil {
			return err
		}
	}
	if d.Forward == nil {
		return nil
	}
	env, err := acp.Parse(d.Forward)
	if err != nil {
		return s.toKernel(d.Forward)
	}
	// Decode params.sessionId once: params can be megabytes (images).
	clientSID := sessionIDOf(env.Params)
	if env.Kind() == acp.KindRequest {
		if handled, err := s.answerFromCache(env, d.Forward); handled {
			return err
		}
		// While this request is handled the loop may block (lazy session,
		// restore); a cancel for it is answered meanwhile (see cancel.go).
		s.trigger = &trigger{id: env.ID, method: env.Method, session: clientSID}
		defer func() { s.trigger = nil }()
	}
	forward, env, sid, ls := s.resolvePlaceholder(env, d.Forward, clientSID)
	if ls != nil && ls.real == "" {
		switch {
		case env.Kind() != acp.KindRequest:
			return nil // e.g. session/cancel: nothing started yet
		case env.Method == "session/load" || env.Method == "session/resume":
			return s.replyError(env.ID, -32002, "agy-acp-muzzle: session "+clientSID+" was never used")
		}
	}
	if env.Kind() == acp.KindRequest {
		if handled, err := s.answerLazyRequest(env, forward, sid, ls); handled {
			return err
		}
	}
	if ls != nil && ls.real == "" {
		if err := s.materialize(clientSID, ls); err != nil {
			s.Log.Error("cannot create kernel session", "placeholder", clientSID, "err", err)
			return s.replyError(env.ID, acp.CodeInternalError, "agy-acp-muzzle: cannot create session: "+err.Error())
		}
		if s.trigger.isCancelled() {
			return nil
		}
		forward = withSessionID(forward, ls.real)
		if mapped, err := acp.Parse(forward); err == nil {
			env = mapped
		}
		sid = ls.real
	}
	if s.trigger.isCancelled() {
		return nil
	}
	d.Forward = forward
	id := string(env.ID)
	switch env.Kind() {
	case acp.KindResponse:
		_, known := s.inflightKernel[id]
		s.Log.Debug("client response", "id", id, "matched", known)
		delete(s.inflightKernel, id)
		// The kernel was waiting on the client; its silence starts now.
		s.lastKernelOutput = time.Now()
		if s.k == nil {
			return nil // answers a kernel that has since been stopped
		}
		return s.toKernel(d.Forward)
	case acp.KindNotification:
		if env.Method == "session/cancel" {
			if _, held := s.steers[sid]; held {
				// Cancelled again (the steering prompt, or before one came):
				// a stop, at once.
				s.cancelTurns(sid)
				s.releaseCancel(sid)
				return nil
			}
			if s.cancelTurns(sid) {
				if s.SteerGrace > 0 && s.k != nil {
					s.deferCancel(sid)
					return nil
				}
				s.draining[sid] = time.Now()
			}
		}
		if s.k == nil {
			return nil // e.g. session/cancel: nothing is running
		}
		return s.toKernel(d.Forward)
	case acp.KindRequest:
	default:
		if s.k == nil {
			return nil
		}
		return s.toKernel(d.Forward)
	}

	if s.k == nil {
		// A session/load from a client with no kernel running is a restore
		// (e.g. after a daemon restart, for every agent at once). The client
		// needs the kernel's history replay, so start one, but only for the
		// replay and one at a time across processes.
		s.replayKernel = env.Method == "session/load" && s.Cache != nil
		err := s.startKernel(env.Method != "initialize")
		if s.k == nil {
			s.replayKernel = false // no kernel, no replay to wait for
		}
		if err != nil {
			s.Log.Error("kernel unavailable", "err", err)
			return s.replyError(env.ID, acp.CodeInternalError, "agy-acp-muzzle: kernel unavailable: "+err.Error())
		}
		if s.trigger.isCancelled() {
			return nil
		}
	}
	if env.Method == "session/prompt" && s.holdPrompt(env, d.Forward, sid) {
		return nil
	}
	if env.Method == "session/prompt" {
		s.startTurn(id, sid, env.Params)
		s.lastKernelOutput = time.Now() // waiting for the kernel from now
	}
	s.track(env, d.Forward)
	s.inflightClient[id] = env.Method
	if s.replayLinger && env.Method == "session/prompt" {
		// A turn: the kernel is an ordinary one now. (Settings the client
		// sends right after a load just pass; the linger then resumes.)
		s.replayLinger = false
		s.releaseStart()
	}
	return s.toKernel(d.Forward)
}

// track records what a restore must replay.
func (s *Supervisor) track(env *acp.Envelope, forwarded []byte) {
	switch env.Method {
	case "initialize":
		s.init = forwarded
	case "session/new", "session/load", "session/resume":
		s.pending[string(env.ID)] = pendingSession{method: env.Method, params: env.Params}
	case "session/set_mode", "session/set_model", "session/set_config_option":
		var p struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(env.Params, &p)
		if rec := s.sessions[p.SessionID]; rec != nil {
			rec.settings = append(rec.settings, forwarded)
			if env.Method == "session/set_config_option" {
				rec.configOptions = updatedConfigOptions(rec.configOptions, env.Params)
			}
		}
	}
}

func (s *Supervisor) fromKernel(line []byte) error {
	env, err := acp.Parse(line)
	s.lastKernelOutput = time.Now()
	if err == nil && env.Kind() != acp.KindResponse {
		if s.drainingLine(env) {
			return nil // belongs to a turn the client already saw cancelled
		}
		if s.steerLine(env, line) {
			return nil // held until it's clear whether the cancel steers
		}
	}
	return s.relay(env, err, line)
}

// relayKernel relays kernel output held back earlier (see steer.go).
func (s *Supervisor) relayKernel(line []byte) error {
	env, err := acp.Parse(line)
	return s.relay(env, err, line)
}

// relay handles one kernel line on its way to the client.
func (s *Supervisor) relay(env *acp.Envelope, err error, line []byte) error {
	if err == nil && env.Kind() == acp.KindResponse {
		id := string(env.ID)
		if strings.HasPrefix(id, `"`+svIDPrefix) {
			return nil // late answer to a timed-out restore request
		}
		var drop bool
		if line, drop = s.finishTurn(env, line); drop {
			return nil // already answered, or continued
		}
		id = string(env.ID) // a continuation's answer names the client's prompt
		method := s.inflightClient[id]
		delete(s.inflightClient, id)
		if method == "initialize" {
			if len(env.Result) > 0 && s.Cache != nil {
				s.Cache.SaveInitialize(env.Result)
			}
			s.releaseStart()
		}
		replayed := false
		if p, ok := s.pending[id]; ok {
			replayed = p.method == "session/load" && s.replayKernel
			delete(s.pending, id)
			if len(env.Result) > 0 {
				s.rememberSession(p, env.Result)
				if s.Cache != nil {
					if p.method == "session/new" {
						s.Cache.SaveSessionNew(env.Result)
					} else if hasSessionMetadata(env.Result) {
						if _, existing := s.Cache.Load(); existing == nil {
							s.Cache.SaveSessionNew(defaultSessionNewMetadata(env.Result))
						}
					}
				}
			}
			s.releaseFill()
		}
		// The cache above keeps the kernel's full answer; the client gets it
		// without the flat model list.
		if s.HideModelVariants && len(env.Result) > 0 {
			line = lineWithoutModelList(line)
		}
		if replayed {
			defer s.replayed()
		}
	} else if err == nil {
		s.observeUpdate(env)
		line = hideTranscript(line)
		// Kernel requests and notifications name kernel session ids; the
		// client knows lazily created sessions by their placeholders.
		if ph, ok := s.realToLazy[sessionIDOf(env.Params)]; ok {
			line = withSessionID(line, ph)
		}
	}

	d := Decision{Forward: line}
	if s.FromKernel != nil {
		d = s.FromKernel(line)
	}
	if d.Reply != nil {
		if err := s.toKernel(d.Reply); err != nil {
			return err
		}
	}
	if d.Forward == nil {
		return nil
	}
	if fe, err := acp.Parse(d.Forward); err == nil && fe.Kind() == acp.KindRequest {
		s.inflightKernel[string(fe.ID)] = true
		s.Log.Debug("kernel request", "method", fe.Method, "id", string(fe.ID))
	}
	return s.toClient.WriteLine(d.Forward)
}

// replayed ends a kernel started only to replay a client's session/load once
// the load is answered: unless something else is in flight it lingers briefly
// (see replayLinger, still holding the start lock) and is then stopped, so a
// restore storm holds one replay kernel at a time.
//
// It runs from relay, possibly while the main loop is blocked handling
// another client request (e.g. creating a lazy session through call), which
// still needs the kernel; and a held cancel, drain or held prompt still has
// work for it. The kernel then stays and idles out as usual.
func (s *Supervisor) replayed() {
	s.replayKernel = false
	if s.idle() && s.trigger == nil && len(s.steers) == 0 && len(s.draining) == 0 && len(s.held) == 0 {
		s.replayLinger = true
		return
	}
	s.releaseStart()
}

func (s *Supervisor) rememberSession(p pendingSession, result json.RawMessage) {
	var params map[string]json.RawMessage
	if json.Unmarshal(p.params, &params) != nil {
		params = map[string]json.RawMessage{}
	}
	var sid string
	if raw, ok := params["sessionId"]; ok {
		_ = json.Unmarshal(raw, &sid)
	}
	if sid == "" {
		var r struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(result, &r)
		sid = r.SessionID
	}
	if sid == "" {
		return
	}
	delete(params, "sessionId")
	raw, _ := json.Marshal(params)
	if _, seen := s.sessions[sid]; !seen {
		s.order = append(s.order, sid)
	}
	s.sessions[sid] = &sessionRec{
		params:        raw,
		configOptions: extractConfigOptions(result),
	}
	s.syncLive()
}

// startKernel starts a kernel and, if restore is set and the client had
// initialized, replays the connection state into it.
func (s *Supervisor) startKernel(restore bool) error {
	if err := s.acquireStartLock(); err != nil {
		return err
	}
	if s.trigger.isCancelled() {
		s.releaseStart()
		return nil
	}
	proc, err := s.Start()
	if err != nil {
		s.releaseStart()
		return err
	}
	k := &kernelConn{proc: proc, lines: make(chan []byte), out: make(chan []byte, kernelQueue), done: make(chan struct{})}
	go readLines(proc.Stdout, k.lines, k.done)
	go s.writeLines(k)
	s.k = k
	if !restore {
		return nil // startRelease stays held until initialize completes in relay
	}
	if s.init == nil {
		s.releaseStart()
		return nil
	}
	started := time.Now()
	if err := s.restore(); err != nil {
		s.stopKernel("restore failed")
		return err
	}
	if !s.replayKernel {
		s.releaseStart() // a replay kernel holds it until the load is answered
	}
	s.Log.Info("kernel restored", "sessions", len(s.sessions), "took", time.Since(started).Round(time.Millisecond))
	return nil
}

func (s *Supervisor) restore() error {
	result, err := s.call(s.init, false)
	if err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	if s.Cache != nil {
		s.Cache.SaveInitialize(result)
	}
	for _, sid := range s.order {
		s.restoreSession(sid, s.sessions[sid])
	}
	return nil
}

// restoreSession loads a session into the running kernel (dropping its
// history replay) and re-applies its settings.
func (s *Supervisor) restoreSession(sid string, rec *sessionRec) {
	var params map[string]json.RawMessage
	if json.Unmarshal(rec.params, &params) != nil || params == nil {
		params = map[string]json.RawMessage{}
	}
	params["sessionId"], _ = json.Marshal(sid)
	req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 0, "method": "session/load", "params": params})
	if _, err := s.call(req, false); err != nil {
		// (e.g. already loaded, after a resume that failed late): the settings still apply
		s.Log.Warn("session not restored", "session", sid, "err", err)
	}
	for _, setting := range rec.settings {
		if _, err := s.call(setting, false); err != nil {
			s.Log.Warn("setting not restored", "session", sid, "err", err)
		}
	}
}

// call sends req (its id replaced by a supervisor id) to the kernel and waits
// for the answer. Other kernel output meanwhile is either dropped (restore:
// notifications are the history replay the client already has, requests are
// refused) or, with passthrough, handled normally so concurrent sessions on
// the connection are unaffected.
func (s *Supervisor) call(req []byte, passthrough bool) (json.RawMessage, error) {
	return s.callWith(req, passthrough, nil)
}

// callWith is call that also hands the dropped notifications (without
// passthrough) to onNote, e.g. a history replay to keep.
func (s *Supervisor) callWith(req []byte, passthrough bool, onNote func(*acp.Envelope)) (json.RawMessage, error) {
	var msg map[string]json.RawMessage
	if err := json.Unmarshal(req, &msg); err != nil {
		return nil, err
	}
	s.seq++
	id := fmt.Sprintf("%s%d", svIDPrefix, s.seq)
	msg["id"], _ = json.Marshal(id)
	out, _ := json.Marshal(msg)
	if err := s.toKernel(out); err != nil {
		return nil, err
	}
	want, _ := json.Marshal(id)
	deadline := time.After(s.RestoreTimeout)
	for {
		// Keep reading the client meanwhile: a cancel must be answered fast.
		var clientCh chan []byte
		if !s.clientClosed {
			clientCh = s.clientCh
		}
		if s.k == nil {
			return nil, errors.New("kernel stopped")
		}
		select {
		case line, ok := <-clientCh:
			if !ok {
				s.clientClosed = true
				continue
			}
			s.readClient(line)
		case line, ok := <-s.k.lines:
			if !ok {
				return nil, errors.New("kernel exited")
			}
			env, err := acp.Parse(line)
			if err == nil && env.Kind() == acp.KindResponse && bytes.Equal(env.ID, want) {
				if len(env.Error) > 0 {
					return nil, fmt.Errorf("%s", env.Error)
				}
				return env.Result, nil
			}
			if passthrough {
				if err := s.fromKernel(line); err != nil {
					return nil, err
				}
				continue
			}
			if err == nil && env.Kind() == acp.KindRequest {
				reply, _ := acp.ErrorResponse(env.ID, acp.RPCError{Code: acp.CodeInternalError, Message: "agy-acp-muzzle: restoring"})
				_ = s.toKernel(reply)
			}
			if err == nil && env.Kind() == acp.KindNotification && onNote != nil {
				onNote(env)
			}
		case <-deadline:
			return nil, errors.New("timed out")
		}
	}
}

// kernelExited handles a kernel that stopped on its own: every request still
// waiting for it gets an error instead of hanging.
func (s *Supervisor) kernelExited() {
	s.Log.Warn("kernel exited", "inflight", len(s.inflightClient))
	for id, method := range s.inflightClient {
		_ = s.replyError(json.RawMessage(id), acp.CodeInternalError, "agy-acp-muzzle: kernel exited during "+method)
	}
	close(s.k.done)
	_ = s.k.proc.Stop() // reaps it and releases the pipes
	s.reset()
}

func (s *Supervisor) stopKernel(reason string) {
	if s.k == nil {
		return
	}
	s.Log.Info("stopping kernel", "reason", reason)
	close(s.k.done)
	if err := s.k.proc.Stop(); err != nil {
		s.Log.Debug("kernel stop", "err", err)
	}
	s.reset()
}

func (s *Supervisor) reset() {
	clear(s.draining)
	clear(s.held)
	clear(s.steers)
	clear(s.turns)
	s.releaseFill() // a kernel that died cannot fill the cache
	s.releaseStart()
	s.replayKernel = false
	s.replayLinger = false
	s.k = nil
	clear(s.inflightClient)
	clear(s.inflightKernel)
	clear(s.pending)
}

// toKernel queues a line for the kernel. Writing happens in writeLines, so the
// main loop never blocks on the kernel's stdin while the kernel may itself be
// blocked writing output only the main loop reads.
func (s *Supervisor) toKernel(line []byte) error {
	if s.k == nil {
		return nil
	}
	buf := make([]byte, 0, len(line)+1)
	select {
	case s.k.out <- append(append(buf, line...), '\n'):
	case <-s.k.done:
	}
	return nil
}

// writeLines writes queued lines to the kernel until it is stopped.
func (s *Supervisor) writeLines(k *kernelConn) {
	for {
		select {
		case line := <-k.out:
			if _, err := k.proc.Stdin.Write(line); err != nil {
				// The exit is noticed when its output ends; don't fail the client.
				s.Log.Debug("write to kernel failed", "err", err)
			}
		case <-k.done:
			return
		}
	}
}

func (s *Supervisor) replyError(id json.RawMessage, code int, msg string) error {
	out, err := acp.ErrorResponse(id, acp.RPCError{Code: code, Message: msg})
	if err != nil {
		return err
	}
	return s.toClient.WriteLine(out)
}

// readLines sends each non-empty line of r (without its newline) to ch and
// closes ch at EOF. It gives up once done is closed.
func readLines(r io.Reader, ch chan<- []byte, done <-chan struct{}) {
	defer close(ch)
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadBytes('\n')
		if line = bytes.TrimRight(line, "\r\n"); len(line) > 0 {
			select {
			case ch <- line:
			case <-done:
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// answerFromCache answers initialize (with no kernel running) and
// session/new from the cache, without starting a kernel.
func (s *Supervisor) answerFromCache(env *acp.Envelope, forwarded []byte) (bool, error) {
	if s.Cache == nil {
		return false, nil
	}
	initResult, newResult := s.Cache.Load()
	if env.Method == "initialize" && s.k == nil && (initResult == nil || newResult == nil) {
		initResult, newResult = s.awaitCacheFill()
	}
	switch {
	case env.Method == "initialize" && s.k == nil && initResult != nil:
		s.init = forwarded
		return true, s.replyResult(env.ID, initResult)
	case env.Method == "session/new" && newResult != nil:
		ph := newPlaceholder()
		s.lazy[ph] = &lazySession{
			params:        env.Params,
			cachedResult:  newResult,
			configOptions: extractConfigOptions(newResult),
		}
		s.Log.Debug("session answered from cache", "placeholder", ph)
		if s.HideModelVariants {
			newResult = withoutModelList(newResult)
		}
		return true, s.replyResult(env.ID, withResultSessionID(newResult, ph))
	}
	return false, nil
}

// resolvePlaceholder maps a client placeholder session id to its lazySession
// (if created on this connection) or persisted kernel session id (if found in
// s.Sessions). When a real kernel session id is already known, line, env, and
// sid are rewritten to use it; otherwise they are returned unchanged.
func (s *Supervisor) resolvePlaceholder(env *acp.Envelope, line []byte, ph string) ([]byte, *acp.Envelope, string, *lazySession) {
	if ph == "" {
		return line, env, ph, nil
	}
	ls, known := s.lazy[ph]
	if !known && s.Sessions != nil {
		// A placeholder from an earlier connection (e.g. before a restart).
		if real, ok := s.Sessions.Lookup(ph); ok {
			ls = &lazySession{real: real}
			s.lazy[ph], s.realToLazy[real] = ls, ph
			known = true
			s.syncLive()
		}
	}
	if !known || ls.real == "" {
		return line, env, ph, ls
	}
	line = withSessionID(line, ls.real)
	if mapped, err := acp.Parse(line); err == nil {
		env = mapped
	}
	return line, env, ls.real, ls
}

// answerLazyRequest answers session/resume and session setting requests from
// the cache while no kernel is running, deferring kernel startup until a
// request that genuinely needs the kernel (e.g. session/prompt) arrives.
// session/load is not among them: it must replay the history, which only the
// kernel has (see replayKernel).
func (s *Supervisor) answerLazyRequest(env *acp.Envelope, forwarded []byte, sid string, ls *lazySession) (bool, error) {
	if s.k != nil || s.Cache == nil {
		return false, nil
	}
	_, newResult := s.Cache.Load()
	if newResult == nil {
		return false, nil
	}
	switch env.Method {
	case "session/resume":
		if sid == "" {
			return false, nil
		}
		s.rememberSession(pendingSession{method: env.Method, params: env.Params}, newResult)
		s.Log.Debug("session restore answered from cache", "method", env.Method, "session", sid)
		if s.HideModelVariants {
			newResult = withoutModelList(newResult)
		}
		return true, s.replyResult(env.ID, newResult)
	case "session/set_mode", "session/set_model", "session/set_config_option":
		if ls != nil && ls.real == "" {
			ls.settings = append(ls.settings, forwarded)
			if env.Method == "session/set_config_option" {
				ls.configOptions = updatedConfigOptions(ls.configOptions, env.Params)
				return true, s.replyResult(env.ID, configOptionsResult(ls.configOptions))
			}
			return true, s.replyResult(env.ID, json.RawMessage(`{}`))
		}
		if rec := s.sessions[sid]; rec != nil {
			rec.settings = append(rec.settings, forwarded)
			if env.Method == "session/set_config_option" {
				rec.configOptions = updatedConfigOptions(rec.configOptions, env.Params)
				return true, s.replyResult(env.ID, configOptionsResult(rec.configOptions))
			}
			return true, s.replyResult(env.ID, json.RawMessage(`{}`))
		}
	}
	return false, nil
}

// materialize creates the kernel session behind a placeholder.
func (s *Supervisor) materialize(ph string, ls *lazySession) error {
	if s.k == nil {
		if err := s.startKernel(true); err != nil {
			return err
		}
		if s.trigger.isCancelled() {
			return nil
		}
	}
	started := time.Now()
	req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 0, "method": "session/new", "params": ls.params})
	result, err := s.call(req, true)
	if err != nil {
		return err
	}
	var r struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(result, &r)
	real := r.SessionID
	if real == "" {
		return errors.New("kernel returned no session id")
	}
	ls.real = real
	s.realToLazy[real] = ph
	s.rememberSession(pendingSession{method: "session/new", params: ls.params}, result)
	if s.Sessions != nil {
		s.Sessions.Store(ph, real)
	}
	if s.Cache != nil {
		s.Cache.SaveSessionNew(result)
	}
	applySetting := func(mapped []byte) {
		res, err := s.call(mapped, true)
		if err != nil {
			s.Log.Warn("lazy setting not applied", "session", real, "err", err)
			return
		}
		if rec := s.sessions[real]; rec != nil {
			rec.settings = append(rec.settings, mapped)
			if opts := extractConfigOptions(res); len(opts) > 0 {
				rec.configOptions = opts
			} else if env, err := acp.Parse(mapped); err == nil && env.Method == "session/set_config_option" {
				rec.configOptions = updatedConfigOptions(rec.configOptions, env.Params)
			}
		}
	}
	for _, setting := range s.reconciledSettings(real, ls.cachedResult, result, ls.settings) {
		applySetting(setting)
	}
	for _, setting := range ls.settings {
		applySetting(withSessionID(setting, real))
	}
	ls.settings = nil
	ls.cachedResult = nil
	s.Log.Info("kernel session created", "placeholder", ph, "session", real, "took", time.Since(started).Round(time.Millisecond))
	return nil
}

// reconciledSettings builds setting requests for any initial state (mode, model,
// configOptions) that differed between the cached session/new result returned to
// the client and the kernel's real session/new result, unless the client already
// set that option explicitly. Any synthesized request is filtered through
// FromClient so policy invariants (such as locked mode) still hold.
func (s *Supervisor) reconciledSettings(real string, cachedResult, realResult json.RawMessage, clientSettings [][]byte) [][]byte {
	if len(cachedResult) == 0 {
		return nil
	}
	type configOpt struct {
		ID           string          `json:"id"`
		Category     string          `json:"category"`
		CurrentValue json.RawMessage `json:"currentValue"`
	}
	var cachedOpts, realOpts []configOpt
	if raw := extractConfigOptions(cachedResult); len(raw) > 0 {
		_ = json.Unmarshal(raw, &cachedOpts)
	}
	if raw := extractConfigOptions(realResult); len(raw) > 0 {
		_ = json.Unmarshal(raw, &realOpts)
	}
	optCategory := map[string]string{}
	realByID := map[string]json.RawMessage{}
	for _, opt := range cachedOpts {
		if opt.ID != "" && opt.Category != "" {
			optCategory[opt.ID] = opt.Category
		}
	}
	for _, opt := range realOpts {
		if opt.ID != "" {
			if opt.Category != "" && optCategory[opt.ID] == "" {
				optCategory[opt.ID] = opt.Category
			}
			if len(bytes.TrimSpace(opt.CurrentValue)) > 0 {
				realByID[opt.ID] = opt.CurrentValue
			}
		}
	}

	var setMode, setModel bool
	setConfig := map[string]bool{}
	for _, line := range clientSettings {
		env, err := acp.Parse(line)
		if err != nil {
			continue
		}
		switch env.Method {
		case "session/set_mode":
			setMode = true
		case "session/set_model":
			setModel = true
		case "session/set_config_option":
			var p struct {
				ConfigID string `json:"configId"`
			}
			if json.Unmarshal(env.Params, &p) == nil && p.ConfigID != "" {
				setConfig[p.ConfigID] = true
				cat := optCategory[p.ConfigID]
				if p.ConfigID == "mode" || cat == "mode" {
					setMode = true
				}
				if p.ConfigID == "model" || cat == "model" {
					setModel = true
				}
			}
		}
	}

	var raw [][]byte
	reconciledMode := false
	if cachedMode, realMode := currentModeID(cachedResult), currentModeID(realResult); !setMode && cachedMode != "" && realMode != "" && cachedMode != realMode {
		if req, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      0,
			"method":  "session/set_mode",
			"params":  map[string]string{"sessionId": real, "modeId": cachedMode},
		}); err == nil {
			raw = append(raw, req)
			reconciledMode = true
		}
	}

	reconciledModel := false
	if !s.HideModelVariants && !setModel {
		cachedModel, cachedAvail := currentModelID(cachedResult)
		realModel, realAvail := currentModelID(realResult)
		if cachedAvail && realAvail && cachedModel != "" && realModel != "" && cachedModel != realModel {
			if req, err := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      0,
				"method":  "session/set_model",
				"params":  map[string]string{"sessionId": real, "modelId": cachedModel},
			}); err == nil {
				raw = append(raw, req)
				reconciledModel = true
			}
		}
	}

	for _, opt := range cachedOpts {
		if opt.ID == "" || len(bytes.TrimSpace(opt.CurrentValue)) == 0 {
			continue
		}
		realVal, ok := realByID[opt.ID]
		if !ok || jsonValuesEqual(opt.CurrentValue, realVal) {
			continue
		}
		if setConfig[opt.ID] {
			continue
		}
		if (opt.ID == "mode" || opt.Category == "mode") && (setMode || reconciledMode) {
			continue
		}
		if (opt.ID == "model" || opt.Category == "model") && (setModel || reconciledModel) {
			continue
		}
		if req, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      0,
			"method":  "session/set_config_option",
			"params": map[string]any{
				"sessionId": real,
				"configId":  opt.ID,
				"value":     opt.CurrentValue,
			},
		}); err == nil {
			raw = append(raw, req)
		}
	}

	var allowed [][]byte
	for _, req := range raw {
		if s.FromClient != nil {
			d := s.FromClient(req)
			if d.Forward == nil {
				continue
			}
			req = d.Forward
		}
		allowed = append(allowed, req)
	}
	return allowed
}

func currentModeID(result json.RawMessage) string {
	var r struct {
		Modes *struct {
			CurrentModeID string `json:"currentModeId"`
		} `json:"modes"`
	}
	if json.Unmarshal(result, &r) != nil || r.Modes == nil {
		return ""
	}
	return r.Modes.CurrentModeID
}

func currentModelID(result json.RawMessage) (string, bool) {
	var r struct {
		Models *struct {
			CurrentModelID  string            `json:"currentModelId"`
			AvailableModels []json.RawMessage `json:"availableModels"`
		} `json:"models"`
	}
	if json.Unmarshal(result, &r) != nil || r.Models == nil {
		return "", false
	}
	return r.Models.CurrentModelID, len(r.Models.AvailableModels) > 0
}

func jsonValuesEqual(a, b json.RawMessage) bool {
	var va, vb any
	if json.Unmarshal(a, &va) == nil && json.Unmarshal(b, &vb) == nil {
		return reflect.DeepEqual(va, vb)
	}
	return bytes.Equal(bytes.TrimSpace(a), bytes.TrimSpace(b))
}

func (s *Supervisor) replyResult(id json.RawMessage, result json.RawMessage) error {
	out, err := acp.ResultResponse(id, result)
	if err != nil {
		return err
	}
	return s.toClient.WriteLine(out)
}

func hasSessionMetadata(result json.RawMessage) bool {
	var r struct {
		Modes         json.RawMessage `json:"modes"`
		Models        json.RawMessage `json:"models"`
		ConfigOptions json.RawMessage `json:"configOptions"`
	}
	if json.Unmarshal(result, &r) != nil {
		return false
	}
	nonNull := func(raw json.RawMessage) bool {
		t := bytes.TrimSpace(raw)
		return len(t) > 0 && !bytes.Equal(t, []byte("null"))
	}
	return nonNull(r.Modes) || nonNull(r.Models) || nonNull(r.ConfigOptions)
}

func extractConfigOptions(result json.RawMessage) json.RawMessage {
	var r struct {
		ConfigOptions json.RawMessage `json:"configOptions"`
	}
	if json.Unmarshal(result, &r) != nil {
		return nil
	}
	t := bytes.TrimSpace(r.ConfigOptions)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil
	}
	return t
}

func updatedConfigOptions(current, params json.RawMessage) json.RawMessage {
	if len(current) == 0 {
		return current
	}
	var p struct {
		ConfigID string          `json:"configId"`
		Value    json.RawMessage `json:"value"`
	}
	if json.Unmarshal(params, &p) != nil || p.ConfigID == "" || len(p.Value) == 0 {
		return current
	}
	var opts []map[string]json.RawMessage
	if json.Unmarshal(current, &opts) != nil {
		return current
	}
	for _, opt := range opts {
		var id string
		if json.Unmarshal(opt["id"], &id) == nil && id == p.ConfigID {
			opt["currentValue"] = p.Value
		}
	}
	out, err := json.Marshal(opts)
	if err != nil {
		return current
	}
	return out
}

func configOptionsResult(opts json.RawMessage) json.RawMessage {
	t := bytes.TrimSpace(opts)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return json.RawMessage(`{}`)
	}
	out, err := json.Marshal(map[string]json.RawMessage{"configOptions": t})
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return out
}

// fillLockTimeout bounds how long a connection waits for another one to fill
// an empty cache before starting its own kernel.
const fillLockTimeout = 90 * time.Second

// startLockTimeout and startLockPoll bound how long a connection waits for
// another muzzle process to finish starting/restoring its kernel. A replay
// (session/load) waits longer: after a daemon restart every agent queues for
// one, each holding the lock for a kernel start plus its replay, and clients
// such as Paseo wait for session/load without a timeout.
const (
	startLockTimeout       = 90 * time.Second
	replayStartLockTimeout = 15 * time.Minute
	startLockPoll          = 50 * time.Millisecond
)

// awaitCacheFill handles a cold cache: it takes the cache's fill lock (waiting
// while another connection fills it), then re-reads the cache. If the cache is
// still cold this connection fills it and keeps the lock until session/new is
// cached; otherwise it answers from what the other connection stored.
func (s *Supervisor) awaitCacheFill() (json.RawMessage, json.RawMessage) {
	l, ok := s.Cache.(CacheLocker)
	if !ok || s.fillRelease != nil {
		return s.Cache.Load()
	}
	release, err := l.LockFill(fillLockTimeout)
	if err != nil {
		s.Log.Warn("cache fill lock unavailable", "err", err)
		return s.Cache.Load()
	}
	initResult, newResult := s.Cache.Load()
	if initResult != nil && newResult != nil {
		release()
		return initResult, newResult
	}
	s.fillRelease = release
	return initResult, newResult
}

// releaseFill drops the cache fill lock, if held.
func (s *Supervisor) releaseFill() {
	if s.fillRelease != nil {
		s.fillRelease()
		s.fillRelease = nil
	}
}

// acquireStartLock waits for the kernel start lock so concurrent muzzles start
// kernels one at a time, while continuing to read client input for cancels.
func (s *Supervisor) acquireStartLock() error {
	l, ok := s.Cache.(StartLocker)
	if !ok || s.startRelease != nil {
		return nil
	}
	wait := startLockTimeout
	if s.replayKernel {
		wait = replayStartLockTimeout
	}
	deadline := time.Now().Add(wait)
	for {
		release, locked, err := l.TryLockStart()
		if err != nil {
			s.Log.Warn("start lock unavailable", "err", err)
			return nil
		}
		if locked {
			s.startRelease = release
			return nil
		}
		if s.trigger.isCancelled() {
			return nil
		}
		if s.clientClosed {
			// Nobody is left to use the kernel; don't start one (and hold up
			// the other waiters) for nothing.
			return errors.New("client gone")
		}
		if time.Now().After(deadline) {
			s.Log.Warn("timed out waiting for start lock")
			return nil
		}
		var clientCh chan []byte
		if !s.clientClosed {
			clientCh = s.clientCh
		}
		timer := time.NewTimer(startLockPoll)
		select {
		case line, ok := <-clientCh:
			timer.Stop()
			if !ok {
				s.clientClosed = true
				continue
			}
			s.readClient(line)
			if s.trigger.isCancelled() {
				return nil
			}
		case <-timer.C:
		}
	}
}

// releaseStart drops the kernel start lock, if held.
func (s *Supervisor) releaseStart() {
	if s.startRelease != nil {
		s.startRelease()
		s.startRelease = nil
	}
}

// LiveSessionIDs returns a snapshot of all real kernel session IDs currently
// held by this supervisor (active/idle sessions and materialized lazy
// sessions). Safe for concurrent use.
func (s *Supervisor) LiveSessionIDs() []string {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	if len(s.liveSnapshot) == 0 {
		return nil
	}
	out := make([]string, len(s.liveSnapshot))
	copy(out, s.liveSnapshot)
	return out
}

func (s *Supervisor) liveSessionIDs() []string {
	seen := make(map[string]bool, len(s.sessions)+len(s.lazy))
	var ids []string
	for sid := range s.sessions {
		if sid != "" && !seen[sid] {
			seen[sid] = true
			ids = append(ids, sid)
		}
	}
	for _, ls := range s.lazy {
		if ls.real != "" && !seen[ls.real] {
			seen[ls.real] = true
			ids = append(ids, ls.real)
		}
	}
	sort.Strings(ids)
	return ids
}

func (s *Supervisor) syncLive() {
	ids := s.liveSessionIDs()
	s.liveMu.Lock()
	s.liveSnapshot = ids
	s.liveMu.Unlock()
	if s.Live == nil || len(ids) == 0 {
		return
	}
	if err := s.Live.Set(ids); err != nil {
		s.Log.Warn("live session registry update failed", "err", err)
	}
}
