package relay

import (
	"encoding/json"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestFileCacheRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "cache.json")
	c := &FileCache{Path: path, Key: "k1", TTL: time.Hour}
	if i, n := c.Load(); i != nil || n != nil {
		t.Fatal("empty cache returned data")
	}
	c.SaveInitialize(json.RawMessage(`{"a":1}`))
	c.SaveSessionNew(json.RawMessage(`{"sessionId":"s1","models":{"x":1}}`))
	i, n := c.Load()
	if string(i) != `{"a":1}` || strings.Contains(string(n), "sessionId") || !strings.Contains(string(n), "models") {
		t.Fatalf("got %s / %s", i, n)
	}
	if i, _ := (&FileCache{Path: path, Key: "k2", TTL: time.Hour}).Load(); i != nil {
		t.Fatal("cache with another key was used")
	}
	if i, _ := (&FileCache{Path: path, Key: "k1", TTL: time.Nanosecond}).Load(); i != nil {
		t.Fatal("expired cache was used")
	}
}

func TestFileSessionStore(t *testing.T) {
	s := &FileSessionStore{Dir: filepath.Join(t.TempDir(), "sessions")}
	s.Store("11111111-2222-4333-8444-555555555555", "real-1")
	if r, ok := s.Lookup("11111111-2222-4333-8444-555555555555"); !ok || r != "real-1" {
		t.Fatalf("lookup = %q %v", r, ok)
	}
	if _, ok := s.Lookup("../etc/passwd"); ok {
		t.Fatal("unsafe id accepted")
	}
	s.Store("../x", "y")
	if _, ok := s.Lookup("missing"); ok {
		t.Fatal("missing id found")
	}
}

func TestNewPlaceholderIsUUIDv4(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := map[string]bool{}
	for range 100 {
		p := newPlaceholder()
		if !re.MatchString(p) || seen[p] {
			t.Fatalf("bad or repeated placeholder %q", p)
		}
		seen[p] = true
	}
}

func TestWithSessionID(t *testing.T) {
	got := withSessionID([]byte(`{"jsonrpc":"2.0","method":"x","params":{"sessionId":"a","k":1}}`), "b")
	if sessionIDOf(mustParams(t, got)) != "b" || !strings.Contains(string(got), `"k":1`) {
		t.Fatalf("got %s", got)
	}
	if string(withSessionID([]byte("junk"), "b")) != "junk" {
		t.Fatal("junk line changed")
	}
}

func mustParams(t *testing.T, line []byte) json.RawMessage {
	t.Helper()
	var m struct {
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(line, &m); err != nil {
		t.Fatal(err)
	}
	return m.Params
}

func TestFileCacheTryLockStart(t *testing.T) {
	c := &FileCache{Path: filepath.Join(t.TempDir(), "sub", "cache.json"), Key: "k1", TTL: time.Hour}
	release1, locked, err := c.TryLockStart()
	if err != nil || !locked {
		t.Fatalf("first TryLockStart = (%v, %v), want (true, nil)", locked, err)
	}
	// A second TryLockStart must fail immediately with locked=false, err=nil.
	if r2, locked2, err2 := c.TryLockStart(); err2 != nil || locked2 {
		if r2 != nil {
			r2()
		}
		t.Fatalf("second TryLockStart while held = (%v, %v), want (false, nil)", locked2, err2)
	}
	// LockFill uses a separate lock file and must not deadlock while TryLockStart is held.
	fillRel, err := c.LockFill(time.Second)
	if err != nil {
		release1()
		t.Fatalf("LockFill while TryLockStart held: %v", err)
	}
	fillRel()

	release1()
	release3, locked3, err3 := c.TryLockStart()
	if err3 != nil || !locked3 {
		t.Fatalf("TryLockStart after release = (%v, %v), want (true, nil)", locked3, err3)
	}
	release3()
}

func TestDefaultSessionNewMetadata(t *testing.T) {
	t.Run("resets mode to default while keeping models and non-mode options", func(t *testing.T) {
		in := json.RawMessage(`{
			"_meta": {"tier": "pro"},
			"modes": {"currentModeId": "yolo", "availableModes": [{"id": "auto_edit"}, {"id": "default"}, {"id": "yolo"}]},
			"models": {"currentModelId": "m-alt-low"},
			"configOptions": [
				{"id": "model", "category": "model", "currentValue": "m-alt"},
				{"id": "thinking_level", "category": "thought_level", "currentValue": "low"},
				{"id": "mode", "category": "mode", "currentValue": "yolo", "options": [{"value": "auto_edit"}, {"value": "default"}, {"value": "yolo"}]}
			]
		}`)
		got := defaultSessionNewMetadata(in)
		var out map[string]any
		if err := json.Unmarshal(got, &out); err != nil {
			t.Fatal(err)
		}
		if m := out["modes"].(map[string]any)["currentModeId"]; m != "default" {
			t.Fatalf("modes.currentModeId = %v, want default", m)
		}
		opts := out["configOptions"].([]any)
		if opts[0].(map[string]any)["currentValue"] != "m-alt" {
			t.Fatalf("model configOption changed: %v", opts[0])
		}
		if opts[1].(map[string]any)["currentValue"] != "low" {
			t.Fatalf("thinking_level configOption changed: %v", opts[1])
		}
		if opts[2].(map[string]any)["currentValue"] != "default" {
			t.Fatalf("mode configOption currentValue = %v, want default", opts[2])
		}
		if out["models"].(map[string]any)["currentModelId"] != "m-alt-low" {
			t.Fatalf("models changed: %v", out["models"])
		}
	})

	t.Run("falls back to first available mode or default when availableModes absent", func(t *testing.T) {
		gotNoAvail := defaultSessionNewMetadata(json.RawMessage(`{"modes":{"currentModeId":"yolo"}}`))
		if !strings.Contains(string(gotNoAvail), `"currentModeId":"default"`) {
			t.Fatalf("no availableModes: %s", gotNoAvail)
		}
		gotGrouped := defaultSessionNewMetadata(json.RawMessage(`{
			"modes":{"currentModeId":"yolo","availableModes":[{"id":"plan"},{"id":"yolo"}]},
			"configOptions":[{"id":"perm","category":"mode","currentValue":"yolo","options":[{"group":"g","options":[{"value":"plan"},{"value":"yolo"}]}]}]
		}`))
		var out map[string]any
		if err := json.Unmarshal(gotGrouped, &out); err != nil {
			t.Fatal(err)
		}
		if m := out["modes"].(map[string]any)["currentModeId"]; m != "plan" {
			t.Fatalf("modes.currentModeId = %v, want plan", m)
		}
		opts := out["configOptions"].([]any)
		if v := opts[0].(map[string]any)["currentValue"]; v != "plan" {
			t.Fatalf("grouped mode currentValue = %v, want plan", v)
		}
	})

	t.Run("handles null or invalid json cleanly", func(t *testing.T) {
		for _, in := range []json.RawMessage{json.RawMessage(`{}`), json.RawMessage(`{"modes":null,"configOptions":null}`), json.RawMessage(`not-json`)} {
			if got := defaultSessionNewMetadata(in); string(got) != string(in) {
				t.Fatalf("for %s got %s, want unchanged", in, got)
			}
		}
	})
}
