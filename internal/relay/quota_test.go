package relay

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// pluginQuotaRe is the quota-resume Paseo plugin's pattern for the kernel's
// quota wording (paseo-plugins plugins/quota-resume/shared/quota.ts); failure
// messages must keep matching it so the plugin can schedule a resume.
var pluginQuotaRe = regexp.MustCompile(`(?:^|\n)(?:agy-acp-muzzle:\s*kernel error:\s*)?Usage Limit Reached\n\nYou have reached your current quota for this period\.(?:[ \t]+Your limit will reset (in [^\n.]+|on [^\n.]+)\.)?$`)

// storedRecord is how the kernel's store holds a backend quota error.
func storedRecord(reset string) []byte {
	return []byte("(Agent execution terminated due to error.\x12agent executor error: Error 429, Message: Individual quota reached. " +
		"Details: [map[@type:type.googleapis.com/google.rpc.ErrorInfo domain:cloudcode-pa.googleapis.com metadata:map[model:gemini-4-hydrogen-high " +
		"quotaResetDelay:94h17m13.826220495s quotaResetTimeStamp:" + reset + " uiMessage:true] reason:QUOTA_EXHAUSTED]")
}

func TestStoredQuotaError(t *testing.T) {
	now := time.Date(2026, 12, 5, 17, 0, 0, 0, time.UTC)
	const session = "cbc524c9-5bc5-4874-9e49-c9ace49f8849"
	write := func(t *testing.T, dir, name string, parts ...[]byte) {
		t.Helper()
		var b bytes.Buffer
		b.Write(bytes.Repeat([]byte{0, 1, 'x'}, 5000)) // SQLite pages around it
		for _, p := range parts {
			b.Write(p)
			b.Write(bytes.Repeat([]byte{0}, 3000))
		}
		if err := os.WriteFile(filepath.Join(dir, name), b.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want := "Usage Limit Reached\n\nYou have reached your current quota for this period. Your limit will reset on Dec 8, 2026 06:31 UTC."

	t.Run("latest future reset, rounded up", func(t *testing.T) {
		dir := t.TempDir()
		write(t, dir, session+".db", storedRecord("2026-11-20T01:00:00Z"), storedRecord("2026-12-08T06:30:57Z"))
		got := StoredQuotaError(dir, session, now)
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if !pluginQuotaRe.MatchString("agy-acp-muzzle: turn ended without any output; the kernel recorded a quota error:\n" + got) {
			t.Fatalf("quota-resume plugin would not parse %q", got)
		}
	})
	t.Run("only in the write-ahead log", func(t *testing.T) {
		dir := t.TempDir()
		write(t, dir, session+".db")
		write(t, dir, session+".db-wal", storedRecord("2026-12-08T06:30:57Z"))
		if got := StoredQuotaError(dir, session, now); got != want {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("expired", func(t *testing.T) {
		dir := t.TempDir()
		write(t, dir, session+".db", storedRecord("2026-12-05T16:59:59Z"))
		if got := StoredQuotaError(dir, session, now); got != "" {
			t.Fatalf("an expired quota error was reported: %q", got)
		}
	})
	t.Run("none, missing, or unsafe id", func(t *testing.T) {
		dir := t.TempDir()
		write(t, dir, session+".db", []byte("plain conversation"))
		for _, s := range []string{session, "0c0c0c0c-0000-4000-8000-000000000000", "../" + session} {
			if got := StoredQuotaError(dir, s, now); got != "" {
				t.Fatalf("%s: got %q", s, got)
			}
		}
	})
	t.Run("match split across reads", func(t *testing.T) {
		old := quotaScanChunk
		quotaScanChunk = 4096
		defer func() { quotaScanChunk = old }()
		rec := storedRecord("2026-12-08T06:30:57Z")
		cut := bytes.Index(rec, []byte("quotaResetTimeStamp:")) + 10
		dir := t.TempDir()
		pad := bytes.Repeat([]byte{0}, 4*quotaScanChunk-cut) // the chunk boundary falls inside the timestamp key
		if err := os.WriteFile(filepath.Join(dir, session+".db"), append(pad, rec...), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := StoredQuotaError(dir, session, now); got != want {
			t.Fatalf("got %q", got)
		}
	})
}

func TestQuotaMessageExactMinute(t *testing.T) {
	got := quotaMessage(time.Date(2026, 12, 8, 6, 30, 0, 0, time.UTC))
	if !strings.HasSuffix(got, "reset on Dec 8, 2026 06:30 UTC.") {
		t.Fatalf("got %q", got)
	}
}
