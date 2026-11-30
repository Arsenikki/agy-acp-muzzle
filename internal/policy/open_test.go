package policy

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestOpenAddsDisabledTools(t *testing.T) {
	p := &Open{DisabledTools: []string{"run_workflow", "run_command"}}
	m := forwardedOnly(t, p.FromClient([]byte(`{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w","_meta":{"antigravity":{"enabledTools":["view_file","run_command"],"disabledTools":["run_command","schedule"]},"x":1}}}`)))
	got := path(m, "params", "_meta", "antigravity", "disabledTools")
	if !reflect.DeepEqual(got, []any{"run_command", "schedule", "run_workflow"}) {
		t.Fatalf("disabledTools = %v", got)
	}
	if !reflect.DeepEqual(path(m, "params", "_meta", "antigravity", "enabledTools"), []any{"view_file", "run_command"}) || path(m, "params", "_meta", "x") != float64(1) {
		t.Fatalf("other meta changed: %v", m)
	}
	if path(m, "params", "cwd") != "/w" {
		t.Fatalf("cwd changed: %v", m)
	}
}

func TestOpenAddsAdditionalDirs(t *testing.T) {
	cwd := t.TempDir()
	extra1 := t.TempDir()
	extra2 := t.TempDir()
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	file := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	p := &Open{AdditionalDirs: []string{cwd, extra1 + "/", missing, file, "relative/dir", extra2, extra1}}
	for _, method := range []string{"session/new", "session/load", "session/resume"} {
		req := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":{"cwd":"` + cwd + `/","additionalDirectories":["` + extra1 + `"]}}`
		m := forwardedOnly(t, p.FromClient([]byte(req)))
		got := path(m, "params", "additionalDirectories")
		want := []any{extra1, extra2}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s additionalDirectories = %v, want %v", method, got, want)
		}
	}
}

func TestOpenSkipsMissingAdditionalDirs(t *testing.T) {
	cwd := t.TempDir()
	missing := filepath.Join(t.TempDir(), "missing")
	p := &Open{AdditionalDirs: []string{cwd, missing}}
	m := forwardedOnly(t, p.FromClient([]byte(`{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"`+cwd+`"}}`)))
	if got := path(m, "params", "additionalDirectories"); got != nil {
		t.Fatalf("unexpected additionalDirectories = %v", got)
	}
}

func TestOpenWithoutToolsPassesThrough(t *testing.T) {
	p := &Open{}
	line := `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w"}}`
	if d := p.FromClient([]byte(line)); string(d.Forward) != line {
		t.Fatalf("changed: %s", d.Forward)
	}
}

func TestOpenLeavesOtherRequests(t *testing.T) {
	p := &Open{DisabledTools: []string{"run_workflow"}, AdditionalDirs: []string{t.TempDir()}}
	line := `{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"s"}}`
	if d := p.FromClient([]byte(line)); string(d.Forward) != line {
		t.Fatalf("changed: %s", d.Forward)
	}
}
