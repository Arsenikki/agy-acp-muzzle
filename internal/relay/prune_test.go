package relay

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func writeSizedFile(t *testing.T, path string, size int, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte("x"), size), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func TestPrunerAgeAndGrouping(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-72 * time.Hour)
	freshTime := now.Add(-12 * time.Hour)

	// Old conversation with grouped files (.db, .db-shm, .db-wal, .meta) and subdir.
	writeSizedFile(t, filepath.Join(dir, "conv-old.db"), 100, oldTime)
	writeSizedFile(t, filepath.Join(dir, "conv-old.db-shm"), 50, oldTime)
	writeSizedFile(t, filepath.Join(dir, "conv-old.db-wal"), 200, oldTime)
	writeSizedFile(t, filepath.Join(dir, "conv-old.meta"), 25, oldTime)
	writeSizedFile(t, filepath.Join(dir, "conv-old", "nested", "blob.pb"), 125, oldTime)
	for _, d := range []string{filepath.Join(dir, "conv-old", "nested"), filepath.Join(dir, "conv-old")} {
		if err := os.Chtimes(d, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}

	// Mixed mtime group: .db is old, .db-wal is fresh -> max mtime is fresh -> keep whole group.
	writeSizedFile(t, filepath.Join(dir, "conv-mixed.db"), 300, oldTime)
	writeSizedFile(t, filepath.Join(dir, "conv-mixed.db-wal"), 100, freshTime)

	// Fresh conversation -> keep.
	writeSizedFile(t, filepath.Join(dir, "conv-fresh.db"), 400, freshTime)

	// Dot-prefixed file with old mtime -> never touched.
	dotFile := filepath.Join(dir, ".keep")
	writeSizedFile(t, dotFile, 10, oldTime)

	var logBuf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	p := &Pruner{
		Dir:       dir,
		LockPath:  filepath.Join(t.TempDir(), "prune.lock"),
		Retention: 48 * time.Hour,
		Log:       log,
		Now:       func() time.Time { return now },
	}
	p.RunOnce(context.Background())

	for _, gone := range []string{"conv-old.db", "conv-old.db-shm", "conv-old.db-wal", "conv-old.meta", "conv-old"} {
		if _, err := os.Stat(filepath.Join(dir, gone)); !os.IsNotExist(err) {
			t.Errorf("%s should have been deleted, err=%v", gone, err)
		}
	}
	for _, kept := range []string{"conv-mixed.db", "conv-mixed.db-wal", "conv-fresh.db", ".keep"} {
		if _, err := os.Stat(filepath.Join(dir, kept)); err != nil {
			t.Errorf("%s should have been kept: %v", kept, err)
		}
	}

	out := logBuf.String()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 summary log line, got %d:\n%s", len(lines), out)
	}
	if !strings.Contains(out, "level=INFO") || !strings.Contains(out, "deleted=1") || !strings.Contains(out, "freedBytes=500") {
		t.Fatalf("unexpected summary log: %s", out)
	}
	for _, secret := range []string{"conv-old", "conv-mixed", "conv-fresh"} {
		if strings.Contains(out, secret) {
			t.Fatalf("conversation ID %q leaked into log: %s", secret, out)
		}
	}
}

func TestPrunerLiveProtectionAndCrossProcessRegistry(t *testing.T) {
	dir := t.TempDir()
	liveDir := filepath.Join(t.TempDir(), "live")
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-100 * time.Hour)

	writeSizedFile(t, filepath.Join(dir, "live-inmem.db"), 100, oldTime)
	writeSizedFile(t, filepath.Join(dir, "live-reg.db"), 100, oldTime)
	writeSizedFile(t, filepath.Join(dir, "live-subproc.db"), 100, oldTime)
	writeSizedFile(t, filepath.Join(dir, "dead-old.db"), 150, oldTime)

	// In-process LiveRegistry entry.
	reg := &LiveRegistry{Dir: liveDir}
	if err := reg.Set([]string{"live-reg"}); err != nil {
		t.Fatalf("reg.Set: %v", err)
	}
	defer reg.Close()

	// Stale lock+json from a crashed process (no flock held).
	staleLock := filepath.Join(liveDir, "999999-stale.lock")
	staleJSON := filepath.Join(liveDir, "999999-stale.json")
	writeSizedFile(t, staleLock, 0, oldTime)
	if err := os.WriteFile(staleJSON, []byte(`["dead-old"]`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Real subprocess holding a LiveRegistry lock for "live-subproc".
	readyFile := filepath.Join(t.TempDir(), "ready")
	cmd := exec.Command(os.Args[0], "-test.run=^TestLiveRegistryHelperProcess$")
	cmd.Env = append(os.Environ(),
		"GO_WANT_LIVE_HELPER=1",
		"LIVE_HELPER_DIR="+liveDir,
		"LIVE_HELPER_READY="+readyFile,
		"LIVE_HELPER_SESSION=live-subproc",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	defer func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("helper did not become ready")
		}
		time.Sleep(20 * time.Millisecond)
	}

	p := &Pruner{
		Dir:       dir,
		Retention: 48 * time.Hour,
		LiveSessions: func() map[string]bool {
			live := (&LiveRegistry{Dir: liveDir}).Active()
			live["live-inmem"] = true
			return live
		},
		Now: func() time.Time { return now },
	}
	p.RunOnce(context.Background())

	// Dead session should be deleted; all 3 live sessions must remain; stale files cleaned up.
	if _, err := os.Stat(filepath.Join(dir, "dead-old.db")); !os.IsNotExist(err) {
		t.Fatalf("dead-old.db should have been deleted")
	}
	for _, sid := range []string{"live-inmem.db", "live-reg.db", "live-subproc.db"} {
		if _, err := os.Stat(filepath.Join(dir, sid)); err != nil {
			t.Errorf("%s should be protected: %v", sid, err)
		}
	}
	if _, err := os.Stat(staleLock); !os.IsNotExist(err) {
		t.Errorf("stale lock not cleaned up: %v", err)
	}
	if _, err := os.Stat(staleJSON); !os.IsNotExist(err) {
		t.Errorf("stale json not cleaned up: %v", err)
	}

	// Kill the subprocess abruptly (simulating SIGKILL crash) and run again.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	cmd.Process = nil

	p.RunOnce(context.Background())
	if _, err := os.Stat(filepath.Join(dir, "live-subproc.db")); !os.IsNotExist(err) {
		t.Fatalf("live-subproc.db should be deleted after owner process died")
	}
	if _, err := os.Stat(filepath.Join(dir, "live-reg.db")); err != nil {
		t.Fatalf("live-reg.db should still be protected: %v", err)
	}
}

func TestLiveRegistryHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_LIVE_HELPER") != "1" {
		return
	}
	reg := &LiveRegistry{Dir: os.Getenv("LIVE_HELPER_DIR")}
	if err := reg.Set([]string{os.Getenv("LIVE_HELPER_SESSION")}); err != nil {
		os.Exit(2)
	}
	if err := os.WriteFile(os.Getenv("LIVE_HELPER_READY"), []byte("ok"), 0o600); err != nil {
		os.Exit(3)
	}
	for {
		time.Sleep(time.Second) // stay alive holding flock until killed without triggering Go's deadlock detector
	}
}

func TestPrunerSizeCapOldestFirstAndLiveExceedingCap(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	// Total: 1000 (live) + 300 (oldest) + 300 (middle) + 300 (newest) = 1900 bytes.
	// MaxBytes = 1350: live alone is 1000, so oldest (300) and middle (300) must be deleted,
	// leaving 1000 + 300 = 1300 <= 1350.
	writeSizedFile(t, filepath.Join(dir, "live-big.db"), 1000, now.Add(-10*time.Hour))
	writeSizedFile(t, filepath.Join(dir, "s-oldest.db"), 300, now.Add(-5*time.Hour))
	writeSizedFile(t, filepath.Join(dir, "s-middle.db"), 300, now.Add(-3*time.Hour))
	writeSizedFile(t, filepath.Join(dir, "s-newest.db"), 300, now.Add(-1*time.Hour))

	p := &Pruner{
		Dir:      dir,
		MaxBytes: 1350,
		LiveSessions: func() map[string]bool {
			return map[string]bool{"live-big": true}
		},
		Now: func() time.Time { return now },
	}
	p.RunOnce(context.Background())

	for _, gone := range []string{"s-oldest.db", "s-middle.db"} {
		if _, err := os.Stat(filepath.Join(dir, gone)); !os.IsNotExist(err) {
			t.Errorf("%s should be deleted by size cap", gone)
		}
	}
	for _, kept := range []string{"live-big.db", "s-newest.db"} {
		if _, err := os.Stat(filepath.Join(dir, kept)); err != nil {
			t.Errorf("%s should be kept: %v", kept, err)
		}
	}

	// Now test when live alone exceeds MaxBytes: live must STILL never be deleted.
	p.MaxBytes = 500
	p.RunOnce(context.Background())
	if _, err := os.Stat(filepath.Join(dir, "s-newest.db")); !os.IsNotExist(err) {
		t.Errorf("s-newest.db should be deleted when live > MaxBytes")
	}
	if _, err := os.Stat(filepath.Join(dir, "live-big.db")); err != nil {
		t.Errorf("live-big.db must never be deleted even when live > MaxBytes: %v", err)
	}
}

func TestPrunerDisabledAndDebugLogAndMissingDir(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	writeSizedFile(t, filepath.Join(dir, "old.db"), 100, now.Add(-1000*time.Hour))

	var logBuf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// Both Retention=0 and MaxBytes=0: does nothing and returns immediately.
	p := &Pruner{Dir: dir, Retention: 0, MaxBytes: 0, Log: log, Now: func() time.Time { return now }}
	p.RunOnce(context.Background())
	if _, err := os.Stat(filepath.Join(dir, "old.db")); err != nil {
		t.Fatalf("disabled pruner deleted file: %v", err)
	}
	if logBuf.Len() != 0 {
		t.Fatalf("disabled pruner logged unexpectedly: %s", logBuf.String())
	}

	// Retention enabled, nothing old enough -> logs 1 Debug line with deleted=0, freedBytes=0.
	p.Retention = 2000 * time.Hour
	p.RunOnce(context.Background())
	out := logBuf.String()
	if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "deleted=0") || !strings.Contains(out, "freedBytes=0") {
		t.Fatalf("expected debug summary when nothing deleted, got: %s", out)
	}

	// Missing Dir -> logs 1 Debug line with deleted=0, freedBytes=0.
	logBuf.Reset()
	p.Dir = filepath.Join(t.TempDir(), "missing")
	p.RunOnce(context.Background())
	out = logBuf.String()
	if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "deleted=0") || !strings.Contains(out, "freedBytes=0") {
		t.Fatalf("expected debug summary for missing dir, got: %s", out)
	}
}

func TestPrunerSkipsWhenLockHeld(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(t.TempDir(), "prune.lock")
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	writeSizedFile(t, filepath.Join(dir, "old.db"), 100, now.Add(-100*time.Hour))

	rel, locked, err := tryLockFile(lockPath)
	if err != nil || !locked {
		t.Fatalf("tryLockFile = (%v, %v)", locked, err)
	}
	defer rel()

	p := &Pruner{Dir: dir, LockPath: lockPath, Retention: time.Hour, Now: func() time.Time { return now }}
	p.RunOnce(context.Background())
	if _, err := os.Stat(filepath.Join(dir, "old.db")); err != nil {
		t.Fatalf("pruner ran while lock held: %v", err)
	}
}

func TestLiveRegistrySetWritesJSONBeforeLock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("flock-based LiveRegistry is unix-only")
	}
	for i := 0; i < 50; i++ {
		liveDir := t.TempDir()
		reg := &LiveRegistry{Dir: liveDir}
		done := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			done <- reg.Set([]string{"sess-1"})
		}()

		for {
			entries, err := os.ReadDir(liveDir)
			if err == nil {
				sawLock := false
				for _, e := range entries {
					name := e.Name()
					if !strings.HasPrefix(name, ".") && strings.HasSuffix(name, ".lock") {
						sawLock = true
						active := (&LiveRegistry{Dir: liveDir}).Active()
						if !active["sess-1"] {
							_ = reg.Close()
							wg.Wait()
							t.Fatalf("iter %d: saw lock %s before session was readable in Active(): %v", i, name, active)
						}
					}
				}
				if sawLock {
					break
				}
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("iter %d: Set failed: %v", i, err)
				}
				active := (&LiveRegistry{Dir: liveDir}).Active()
				if !active["sess-1"] {
					_ = reg.Close()
					t.Fatalf("iter %d: session missing after Set: %v", i, active)
				}
				goto next
			default:
				runtime.Gosched()
			}
		}
		if err := <-done; err != nil {
			_ = reg.Close()
			t.Fatalf("iter %d: Set failed: %v", i, err)
		}
	next:
		wg.Wait()
		if err := reg.Close(); err != nil {
			t.Fatalf("iter %d: Close failed: %v", i, err)
		}
	}
}

func TestPrunerPartialRemoveLogsInfoAndWarning(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("requires unix non-root chmod enforcement")
	}
	dir := t.TempDir()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-72 * time.Hour)

	writeSizedFile(t, filepath.Join(dir, "conv-partial.db"), 100, oldTime)
	lockedDir := filepath.Join(dir, "conv-partial", "locked")
	writeSizedFile(t, filepath.Join(lockedDir, "inner.db"), 200, oldTime)
	for _, d := range []string{lockedDir, filepath.Join(dir, "conv-partial")} {
		if err := os.Chtimes(d, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(lockedDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(lockedDir, 0o700) })

	var logBuf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	p := &Pruner{
		Dir:       dir,
		Retention: 48 * time.Hour,
		Log:       log,
		Now:       func() time.Time { return now },
	}
	p.RunOnce(context.Background())

	if _, err := os.Stat(filepath.Join(dir, "conv-partial.db")); !os.IsNotExist(err) {
		t.Fatalf("conv-partial.db should have been deleted, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "conv-partial")); err != nil {
		t.Fatalf("conv-partial dir should still exist after failed remove: %v", err)
	}

	out := logBuf.String()
	if !strings.Contains(out, "level=INFO") || !strings.Contains(out, "deleted=0") || !strings.Contains(out, "freedBytes=100") {
		t.Fatalf("expected INFO summary with deleted=0 freedBytes=100, got: %s", out)
	}
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "failedGroups=1") {
		t.Fatalf("expected WARN for failed group removal, got: %s", out)
	}
	if strings.Contains(out, "conv-partial") {
		t.Fatalf("conversation ID leaked into log: %s", out)
	}
}
