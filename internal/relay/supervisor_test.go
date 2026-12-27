package relay

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Arsenikki/agy-acp-muzzle/internal/acp"
)

// fakeKernels starts in-process kernels and records what each one received.
type fakeKernels struct {
	mu         sync.Mutex
	started    int
	stopped    int
	received   [][]map[string]any // per kernel instance, the messages received
	initDelay  time.Duration      // delay before answering initialize (a slow kernel start)
	startDelay time.Duration      // delay inside start() (a slow process spawn)
	loadEmpty  bool               // session/load returns {} without modes/models/configOptions
	loadDelay  time.Duration      // delay before answering session/load (a long replay)
	// continueCrashes is how many continuation prompts crash the harness
	// again after a "harness-crash" prompt did.
	continueCrashes int
	continueHang    bool // continuation prompts wait for session/cancel
	continueEmpty   bool // continuation prompts end without output
	// A "tool" prompt starts tool call t1, which completes after toolDuration
	// (never if zero); with toolEndsTurn the turn then ends by itself,
	// otherwise it waits for session/cancel.
	toolDuration time.Duration
	toolEndsTurn bool
	events       []string // "tool-done" and "cancel", in order

	activeStarts    int
	maxActiveStarts int
	alive           int // kernels started and not yet stopped
	maxAlive        int
	missingSessions map[string]bool // sessionIds whose load/prompt return a JSON-RPC error
	freshIDs        bool            // session/new returns s1, s2, ... instead of always s1
	newSessions     int
	alwaysEmpty     bool            // every prompt ends without output
	emptySessions   map[string]bool // prompts in these sessions end without output (stuck conversations)
	emptyPrompts    int             // the first n prompts end without output (a one-off)
	newFailAfter    int             // session/new fails once this many sessions exist (0: never)
	stuckSessions   map[string]bool // first prompt ends without output, later ones hang (a stuck conversation)
	stuckSeen       map[string]bool
	newResult       map[string]any // optional custom result for session/new
	loadResult      map[string]any // optional custom result for session/load and session/resume
}

func (f *fakeKernels) event(e string) {
	f.mu.Lock()
	f.events = append(f.events, e)
	f.mu.Unlock()
}

func (f *fakeKernels) eventLog() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fmt.Sprint(f.events)
}

func (f *fakeKernels) start() (*Process, error) {
	f.mu.Lock()
	f.started++
	n := len(f.received)
	f.received = append(f.received, nil)
	f.activeStarts++
	if f.activeStarts > f.maxActiveStarts {
		f.maxActiveStarts = f.activeStarts
	}
	f.alive++
	f.maxAlive = max(f.maxAlive, f.alive)
	delay := f.startDelay
	f.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	f.mu.Lock()
	f.activeStarts--
	f.mu.Unlock()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer outW.Close()
		sc := bufio.NewScanner(inR)
		sc.Buffer(make([]byte, 64<<10), 64<<20)
		var sendMu sync.Mutex
		send := func(v any) {
			b, _ := json.Marshal(v)
			sendMu.Lock()
			fmt.Fprintf(outW, "%s\n", b)
			sendMu.Unlock()
		}
		var askID any
		var slowID any // a "slow-cancel" prompt waiting for session/cancel
		for sc.Scan() {
			var m map[string]any
			if json.Unmarshal(sc.Bytes(), &m) != nil {
				continue
			}
			f.mu.Lock()
			f.received[n] = append(f.received[n], m)
			f.mu.Unlock()
			id := m["id"]
			reply := func(result any) { send(map[string]any{"jsonrpc": "2.0", "id": id, "result": result}) }
			msgSID := "s1"
			if p, ok := m["params"].(map[string]any); ok {
				if sid, ok := p["sessionId"].(string); ok && sid != "" {
					msgSID = sid
				}
			}
			update := func(text string) {
				send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": msgSID, "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"text": text}},
				}})
			}
			switch m["method"] {
			case "initialize":
				time.Sleep(f.initDelay)
				reply(map[string]any{})
			case "session/cancel":
				f.event("cancel")
				// Like the real kernel, take a while, emit a late update and
				// answer the cancelled prompt with an error.
				if slowID != nil {
					pid := slowID
					slowID = nil
					go func() {
						time.Sleep(300 * time.Millisecond)
						update("late chunk of the cancelled turn")
						send(map[string]any{"jsonrpc": "2.0", "id": pid, "error": map[string]any{"code": -32603, "message": "The request was cancelled by the client."}})
					}()
				}
			case "session/new":
				f.mu.Lock()
				res := f.newResult
				f.mu.Unlock()
				if res != nil {
					reply(res)
					continue
				}
				newID := "s1"
				f.mu.Lock()
				if f.newFailAfter > 0 && f.newSessions >= f.newFailAfter {
					f.mu.Unlock()
					send(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32603, "message": "no more sessions"}})
					continue
				}
				f.newSessions++
				if f.freshIDs {
					newID = fmt.Sprintf("s%d", f.newSessions)
				}
				f.mu.Unlock()
				reply(map[string]any{"sessionId": newID,
					"models":        map[string]any{"currentModelId": "m-medium", "availableModels": []any{map[string]any{"modelId": "m-low"}, map[string]any{"modelId": "m-medium"}}},
					"configOptions": []any{map[string]any{"id": "model", "currentValue": "m"}, map[string]any{"id": "thinking_level", "currentValue": "medium"}},
				})
			case "session/load", "session/resume":
				sid, _ := m["params"].(map[string]any)["sessionId"].(string)
				f.mu.Lock()
				missing := f.missingSessions[sid]
				loadRes := f.loadResult
				f.mu.Unlock()
				if missing {
					send(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32002, "message": "session not found"}})
					continue
				}
				if m["method"] == "session/load" {
					update("replayed history")
					time.Sleep(f.loadDelay)
				}
				if f.loadEmpty {
					reply(map[string]any{})
					continue
				}

				if loadRes != nil {
					reply(loadRes)
				} else {
					reply(map[string]any{
						"modes":         map[string]any{"currentModeId": "default"},
						"models":        map[string]any{"currentModelId": "m-medium", "availableModels": []any{map[string]any{"modelId": "m-low"}, map[string]any{"modelId": "m-medium"}}},
						"configOptions": []any{map[string]any{"id": "model", "currentValue": "m"}, map[string]any{"id": "thinking_level", "currentValue": "medium"}},
					})
				}
				if m["method"] == "session/load" {
					// Like the kernel: the slash commands follow the answer.
					send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sid, "update": map[string]any{"sessionUpdate": "available_commands_update"},
					}})
				}
			case "session/prompt":
				sid, _ := m["params"].(map[string]any)["sessionId"].(string)
				f.mu.Lock()
				missing := f.missingSessions[sid]
				if f.stuckSessions[sid] {
					seen := f.stuckSeen[sid]
					if f.stuckSeen == nil {
						f.stuckSeen = map[string]bool{}
					}
					f.stuckSeen[sid] = true
					f.mu.Unlock()
					if !seen {
						reply(map[string]any{"stopReason": "end_turn"})
					}
					continue
				}
				empty := f.alwaysEmpty || f.emptySessions[sid] || f.emptyPrompts > 0
				if f.emptyPrompts > 0 {
					f.emptyPrompts--
				}
				f.mu.Unlock()
				if empty {
					reply(map[string]any{"stopReason": "end_turn"})
					continue
				}
				if missing {
					send(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32002, "message": "session not found"}})
					continue
				}
				if strings.HasPrefix(promptText(m), "size:") {
					update(fmt.Sprint(len(promptText(m))))
					reply(map[string]any{"stopReason": "end_turn"})
					continue
				}
				switch promptText(m) {
				case "harness-crash", continuePrompt:
					f.mu.Lock()
					if promptText(m) == continuePrompt && f.continueHang {
						f.mu.Unlock()
						slowID = id
						continue
					}
					crash := promptText(m) == "harness-crash" || f.continueCrashes > 0
					if crash && promptText(m) == continuePrompt {
						f.continueCrashes--
					}
					empty := f.continueEmpty
					f.mu.Unlock()
					switch {
					case !crash && empty:
					case !crash:
						update("continued")
					default:
						update("Agent execution error: Harness process exited unexpectedly (WS close code 1011).")
					}
					reply(map[string]any{"stopReason": "end_turn"})
				case "quoted-error":
					update("Agent execution error: Harness process exited unexpectedly, as the log said")
					send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": "s1", "update": map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1"},
					}})
					update("fixed it")
					reply(map[string]any{"stopReason": "end_turn"})
				case "late-error":
					update("working on it")
					update("Agent execution error: model output error: boom")
					reply(map[string]any{"stopReason": "end_turn"})
				case "kernel-error":
					update("Agent execution error: model output error: boom")
					reply(map[string]any{"stopReason": "end_turn"})
				case "usage-limit":
					update(usageLimitText)
					reply(map[string]any{"stopReason": "end_turn"})
				case "usage-limit-heading":
					update("Usage Limit Reached\n\nHere is the dialog copy you asked for.")
					reply(map[string]any{"stopReason": "end_turn"})
				case "work-then-hang":
					update("working on it") // then silent

				case "empty":
					reply(map[string]any{"stopReason": "end_turn"})
				case "flood":
					for i := range 200 {
						update(fmt.Sprint("chunk ", i))
					}
					reply(map[string]any{"stopReason": "end_turn"})
				case "slow-cancel":
					slowID = id
				case "tool":
					toolUpdate := func(kind, status string) {
						send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
							"sessionId": "s1", "update": map[string]any{"sessionUpdate": kind, "toolCallId": "t1", "status": status, "title": "sleep 120"},
						}})
					}
					toolUpdate("tool_call", "in_progress")
					f.mu.Lock()
					dur, ends := f.toolDuration, f.toolEndsTurn
					f.mu.Unlock()
					if !ends {
						slowID = id
					}
					if dur > 0 {
						pid := id
						go func() {
							time.Sleep(dur)
							f.event("tool-done")
							toolUpdate("tool_call_update", "completed")
							if ends {
								update("turn done")
								send(map[string]any{"jsonrpc": "2.0", "id": pid, "result": map[string]any{"stopReason": "end_turn"}})
							}
						}()
					}
				case "self-cancel":
					send(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32603, "message": "Internal error", "data": map[string]any{"details": "The request was cancelled by the client."}}})
				case "hang":
					// never answers
				case "ask":
					askID = id
					send(map[string]any{"jsonrpc": "2.0", "id": "k1", "method": "session/request_permission", "params": map[string]any{"sessionId": "s1"}})
				default:
					update("hi")
					reply(map[string]any{"stopReason": "end_turn"})
				}
			case "ask":
				// Ask the client and answer only once it replies.
				askID = id
				send(map[string]any{"jsonrpc": "2.0", "id": "k1", "method": "session/request_permission", "params": map[string]any{}})
			case "crash":
				return
			case nil:
				// a response from the client
				if m["id"] == "k1" && askID != nil {
					update("done")
					send(map[string]any{"jsonrpc": "2.0", "id": askID, "result": map[string]any{"stopReason": "end_turn"}})
					askID = nil
				}
			default:
				reply(map[string]any{})
			}
		}
	}()
	return &Process{Stdin: inW, Stdout: outR, Stop: func() error {
		inW.Close()
		<-done
		f.mu.Lock()
		f.stopped++
		f.alive--
		f.mu.Unlock()
		return nil
	}}, nil
}

func (f *fakeKernels) counts() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.started, f.stopped
}

func (f *fakeKernels) methods(instance int) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, m := range f.received[instance] {
		if s, ok := m["method"].(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func (f *fakeKernels) message(instance int, method string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.received[instance] {
		if m["method"] == method {
			return m
		}
	}
	return nil
}

type testClient struct {
	t    *testing.T
	in   *io.PipeWriter
	out  chan string
	done chan error
}

func runSupervisor(t *testing.T, f *fakeKernels, idle time.Duration) *testClient {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	c := &testClient{t: t, in: inW, out: make(chan string, 64), done: make(chan error, 1)}
	go func() {
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
			c.out <- sc.Text()
		}
		close(c.out)
	}()
	s := &Supervisor{ClientIn: inR, ClientOut: outW, Start: f.start, IdleTimeout: idle, RestoreTimeout: 5 * time.Second}
	go func() {
		c.done <- s.Run()
		outW.Close()
	}()
	t.Cleanup(func() { inW.Close() })
	return c
}

func (c *testClient) send(line string) {
	c.t.Helper()
	if _, err := io.WriteString(c.in, line+"\n"); err != nil {
		c.t.Fatal(err)
	}
}

func (c *testClient) next() map[string]any {
	c.t.Helper()
	select {
	case line, ok := <-c.out:
		if !ok {
			c.t.Fatal("supervisor output ended")
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			c.t.Fatalf("bad line %q", line)
		}
		return m
	case <-time.After(5 * time.Second):
		c.t.Fatal("timed out waiting for the supervisor")
	}
	return nil
}

// response reads until the response with the given id, returning it and the
// notifications seen before it.
func (c *testClient) response(id float64) (map[string]any, []map[string]any) {
	c.t.Helper()
	var notes []map[string]any
	for {
		m := c.next()
		if m["id"] == id {
			return m, notes
		}
		notes = append(notes, m)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestIdleStopAndTransparentRestore(t *testing.T) {
	f := &fakeKernels{}
	c := runSupervisor(t, f, 50*time.Millisecond)

	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/work","mcpServers":[]}}`)
	if r, _ := c.response(2); r["result"].(map[string]any)["sessionId"] != "s1" {
		t.Fatalf("session/new: %v", r)
	}
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/set_model","params":{"sessionId":"s1","modelId":"m2"}}`)
	c.response(3)
	c.send(`{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"s1","prompt":[]}}`)
	c.response(4)

	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })

	c.send(`{"jsonrpc":"2.0","id":5,"method":"session/prompt","params":{"sessionId":"s1","prompt":[]}}`)
	resp, notes := c.response(5)
	if resp["result"] == nil {
		t.Fatalf("prompt after restore: %v", resp)
	}
	for _, n := range notes {
		if strings.Contains(fmt.Sprint(n), "replayed history") {
			t.Errorf("history replay leaked to the client: %v", n)
		}
	}
	if started, _ := f.counts(); started != 2 {
		t.Fatalf("started %d kernels, want 2", started)
	}
	want := []string{"initialize", "session/load", "session/set_model", "session/prompt"}
	if got := f.methods(1); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("restored kernel got %v, want %v", got, want)
	}
	load := f.message(1, "session/load")["params"].(map[string]any)
	if load["sessionId"] != "s1" || load["cwd"] != "/work" {
		t.Fatalf("session/load params = %v", load)
	}
}

func TestNoIdleStopWhileWaitingOnClient(t *testing.T) {
	f := &fakeKernels{}
	c := runSupervisor(t, f, 20*time.Millisecond)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	// The kernel asks the client (like a permission request) and waits; the
	// client takes longer than the idle timeout to answer.
	c.send(`{"jsonrpc":"2.0","id":2,"method":"ask","params":{}}`)
	if req := c.next(); req["id"] != "k1" {
		t.Fatalf("want the kernel request, got %v", req)
	}
	time.Sleep(100 * time.Millisecond)
	if _, stopped := f.counts(); stopped != 0 {
		t.Fatal("kernel stopped while a request was in flight")
	}
	c.send(`{"jsonrpc":"2.0","id":"k1","result":{"outcome":{"outcome":"cancelled"}}}`)
	if r, _ := c.response(2); r["result"] == nil {
		t.Fatalf("ask: %v", r)
	}
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })
}

func TestNotificationWhileStoppedDoesNotStartKernel(t *testing.T) {
	f := &fakeKernels{}
	c := runSupervisor(t, f, 20*time.Millisecond)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })
	c.send(`{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s1"}}`)
	time.Sleep(50 * time.Millisecond)
	if started, _ := f.counts(); started != 1 {
		t.Fatalf("a notification restarted the kernel")
	}
}

func TestKernelCrashFailsInflightAndRecovers(t *testing.T) {
	f := &fakeKernels{}
	c := runSupervisor(t, f, 0)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"crash","params":{}}`)
	if r, _ := c.response(2); r["error"] == nil {
		t.Fatalf("in-flight request after crash: %v", r)
	}
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/new","params":{"cwd":"/w"}}`)
	if r, _ := c.response(3); r["result"] == nil {
		t.Fatalf("request after crash: %v", r)
	}
	if got := f.methods(1); fmt.Sprint(got) != "[initialize session/new]" {
		t.Fatalf("recovered kernel got %v", got)
	}
}

func TestFiltersApply(t *testing.T) {
	f := &fakeKernels{}
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	s := &Supervisor{ClientIn: inR, ClientOut: outW, Start: f.start,
		FromClient: func(line []byte) Decision {
			if strings.Contains(string(line), "refuse") {
				return Decision{Reply: []byte(`{"jsonrpc":"2.0","id":9,"error":{"code":1,"message":"no"}}`)}
			}
			return Decision{Forward: line}
		},
	}
	go func() { _ = s.Run(); outW.Close() }()
	sc := bufio.NewScanner(outR)
	io.WriteString(inW, `{"jsonrpc":"2.0","id":9,"method":"refuse"}`+"\n")
	if !sc.Scan() || !strings.Contains(sc.Text(), `"error"`) {
		t.Fatalf("got %q", sc.Text())
	}
	if started, _ := f.counts(); started != 0 {
		t.Fatalf("a refused request started the kernel")
	}
	inW.Close()
}

type memCache struct {
	mu        sync.Mutex
	init, new json.RawMessage
}

func (c *memCache) Load() (json.RawMessage, json.RawMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.init, c.new
}
func (c *memCache) SaveInitialize(r json.RawMessage) { c.mu.Lock(); c.init = r; c.mu.Unlock() }
func (c *memCache) SaveSessionNew(r json.RawMessage) {
	var m map[string]json.RawMessage
	_ = json.Unmarshal(r, &m)
	delete(m, "sessionId")
	b, _ := json.Marshal(m)
	c.mu.Lock()
	c.new = b
	c.mu.Unlock()
}

type memStore struct {
	mu sync.Mutex
	m  map[string]string
}

func (s *memStore) Lookup(ph string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.m[ph]
	return r, ok
}
func (s *memStore) Store(ph, real string) { s.mu.Lock(); s.m[ph] = real; s.mu.Unlock() }

func warmCache() *memCache {
	return &memCache{
		init: json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}`),
		new:  json.RawMessage(`{"modes":{"currentModeId":"default"},"models":{"currentModelId":"m1"}}`),
	}
}

func runLazy(t *testing.T, f *fakeKernels, cache Cache, store SessionStore, idle time.Duration) *testClient {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	c := &testClient{t: t, in: inW, out: make(chan string, 64), done: make(chan error, 1)}
	go func() {
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
			c.out <- sc.Text()
		}
		close(c.out)
	}()
	s := &Supervisor{ClientIn: inR, ClientOut: outW, Start: f.start, Cache: cache, Sessions: store,
		IdleTimeout: idle, RestoreTimeout: 5 * time.Second}
	go func() {
		c.done <- s.Run()
		outW.Close()
	}()
	t.Cleanup(func() { inW.Close() })
	return c
}

func placeholderOf(t *testing.T, r map[string]any) string {
	t.Helper()
	res, _ := r["result"].(map[string]any)
	ph, _ := res["sessionId"].(string)
	if ph == "" || ph == "s1" {
		t.Fatalf("want a placeholder session id, got %v", r)
	}
	return ph
}

func TestProbeAnsweredWithoutKernel(t *testing.T) {
	f := &fakeKernels{}
	c := runLazy(t, f, warmCache(), &memStore{m: map[string]string{}}, 0)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	if r, _ := c.response(1); r["result"].(map[string]any)["agentCapabilities"] == nil {
		t.Fatalf("initialize from cache: %v", r)
	}
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	r, _ := c.response(2)
	placeholderOf(t, r)
	if r["result"].(map[string]any)["models"] == nil {
		t.Fatalf("cached models missing: %v", r)
	}
	c.in.Close()
	<-c.done
	if started, _ := f.counts(); started != 0 {
		t.Fatalf("a probe started %d kernels", started)
	}
}

func TestLazySessionCreatedOnFirstUse(t *testing.T) {
	f := &fakeKernels{}
	store := &memStore{m: map[string]string{}}
	c := runLazy(t, f, warmCache(), store, 0)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w","mcpServers":[]}}`)
	r, _ := c.response(2)
	ph := placeholderOf(t, r)

	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/set_model","params":{"sessionId":"` + ph + `","modelId":"m2"}}`)
	if r, _ := c.response(3); r["result"] == nil {
		t.Fatalf("set_model: %v", r)
	}
	if started, _ := f.counts(); started != 0 {
		t.Fatalf("set_model started %d kernels, want 0", started)
	}

	c.send(`{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
	_, notes := c.response(4)
	if got := f.methods(0); fmt.Sprint(got) != "[initialize session/new session/set_model session/prompt]" {
		t.Fatalf("kernel got %v", got)
	}
	if p := f.message(0, "session/set_model")["params"].(map[string]any); p["sessionId"] != "s1" {
		t.Fatalf("set_model not mapped to the kernel session: %v", p)
	}
	if p := f.message(0, "session/new")["params"].(map[string]any); p["cwd"] != "/w" {
		t.Fatalf("session/new params lost: %v", p)
	}
	if len(notes) == 0 || notes[0]["params"].(map[string]any)["sessionId"] != ph {
		t.Fatalf("notification not mapped back to the placeholder: %v", notes)
	}
	if real, ok := store.Lookup(ph); !ok || real != "s1" {
		t.Fatalf("placeholder not persisted: %q %v", real, ok)
	}
}

func TestCacheFilledByRealKernel(t *testing.T) {
	f := &fakeKernels{}
	cache := &memCache{}
	c := runLazy(t, f, cache, nil, 0)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	if r, _ := c.response(2); r["result"].(map[string]any)["sessionId"] != "s1" {
		t.Fatalf("cold session/new should be the kernel's: %v", r)
	}
	init, sn := cache.Load()
	if init == nil || sn == nil || strings.Contains(string(sn), "sessionId") {
		t.Fatalf("cache = %s / %s", init, sn)
	}
}

func TestPlaceholderLoadAfterReconnect(t *testing.T) {
	const ph = "11111111-2222-4333-8444-555555555555"

	t.Run("warm cache", func(t *testing.T) {
		f := &fakeKernels{}
		store := &memStore{m: map[string]string{ph: "s1"}}
		c := runLazy(t, f, warmCache(), store, 0)
		c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		c.response(1)
		c.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"` + ph + `","cwd":"/w"}}`)
		r, notes := c.response(2)
		if r["result"] == nil {
			t.Fatalf("load: %v", r)
		}
		// session/load must replay the history: a kernel is started for it,
		// the replay reaches the client under the placeholder, and the kernel
		// is stopped again once the load is answered.
		if len(notes) == 0 || notes[0]["params"].(map[string]any)["sessionId"] != ph || !strings.Contains(fmt.Sprint(notes[0]), "replayed history") {
			t.Fatalf("replay = %v", notes)
		}
		if got := f.methods(0); fmt.Sprint(got) != "[initialize session/load]" {
			t.Fatalf("replay kernel got %v", got)
		}
		if p := f.message(0, "session/load")["params"].(map[string]any); p["sessionId"] != "s1" {
			t.Fatalf("load not mapped: %v", p)
		}
		// What the kernel sends right after the answer (its slash commands)
		// still reaches the client; then the replay kernel stops.
		if n := c.next(); !strings.Contains(fmt.Sprint(n), "available_commands_update") || n["params"].(map[string]any)["sessionId"] != ph {
			t.Fatalf("want the commands update after the load, got %v", n)
		}
		waitFor(t, func() bool { started, stopped := f.counts(); return started == 1 && stopped == 1 })

		// First real prompt triggers transparent restore using the real session ID.
		c.send(`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
		r, notes = c.response(3)
		if r["result"] == nil {
			t.Fatalf("prompt after lazy load: %v", r)
		}
		if started, _ := f.counts(); started != 2 {
			t.Fatalf("started %d kernels, want 2", started)
		}
		if got := f.methods(1); fmt.Sprint(got) != "[initialize session/load session/prompt]" {
			t.Fatalf("restored kernel got %v", got)
		}
		if p := f.message(1, "session/load")["params"].(map[string]any); p["sessionId"] != "s1" {
			t.Fatalf("load not mapped: %v", p)
		}
		for _, n := range notes {
			if strings.Contains(fmt.Sprint(n), "replayed history") {
				t.Fatalf("restore history leaked to client: %v", n)
			}
		}
		if len(notes) == 0 || notes[0]["params"].(map[string]any)["sessionId"] != ph {
			t.Fatalf("prompt update not mapped back to placeholder: %v", notes)
		}
	})

	t.Run("no cache", func(t *testing.T) {
		f := &fakeKernels{}
		store := &memStore{m: map[string]string{ph: "s1"}}
		c := runLazy(t, f, nil, store, 0)
		c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		c.response(1)
		c.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"` + ph + `","cwd":"/w"}}`)
		r, notes := c.response(2)
		if r["result"] == nil {
			t.Fatalf("load: %v", r)
		}
		if p := f.message(0, "session/load")["params"].(map[string]any); p["sessionId"] != "s1" {
			t.Fatalf("load not mapped: %v", p)
		}
		// Without cache the client asked the kernel directly, so it gets the
		// history replay under its own placeholder id.
		if len(notes) == 0 || notes[0]["params"].(map[string]any)["sessionId"] != ph {
			t.Fatalf("replay = %v", notes)
		}
	})
}

func TestUnusedPlaceholderCannotBeLoaded(t *testing.T) {
	f := &fakeKernels{}
	c := runLazy(t, f, warmCache(), &memStore{m: map[string]string{}}, 0)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{}}`)
	r, _ := c.response(2)
	ph := placeholderOf(t, r)
	c.send(`{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"` + ph + `"}}`)
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/load","params":{"sessionId":"` + ph + `"}}`)
	if r, _ := c.response(3); r["error"] == nil {
		t.Fatalf("load of an unused placeholder: %v", r)
	}
	if started, _ := f.counts(); started != 0 {
		t.Fatalf("started %d kernels", started)
	}
}

func TestLazySessionSurvivesIdleRestore(t *testing.T) {
	f := &fakeKernels{}
	c := runLazy(t, f, warmCache(), &memStore{m: map[string]string{}}, 50*time.Millisecond)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	r, _ := c.response(2)
	ph := placeholderOf(t, r)
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
	c.response(3)
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })
	c.send(`{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
	c.response(4)
	if got := f.methods(1); fmt.Sprint(got) != "[initialize session/load session/prompt]" {
		t.Fatalf("restored kernel got %v", got)
	}
	if p := f.message(1, "session/prompt")["params"].(map[string]any); p["sessionId"] != "s1" {
		t.Fatalf("prompt after restore not mapped: %v", p)
	}
}

func TestColdCacheFilledOnce(t *testing.T) {
	f := &fakeKernels{}
	cache := &FileCache{Path: filepath.Join(t.TempDir(), "cache.json"), Key: "k", TTL: time.Hour}
	c1 := runLazy(t, f, cache, nil, 0)
	c2 := runLazy(t, f, cache, nil, 0)

	c1.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c1.response(1) // c1 holds the fill lock and started the only kernel
	c2.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	time.Sleep(100 * time.Millisecond) // c2 is now waiting on the lock

	c1.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	c1.response(2) // fills the cache and releases the lock
	c2.response(1)
	c2.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	r, _ := c2.response(2)
	placeholderOf(t, r)
	if started, _ := f.counts(); started != 1 {
		t.Fatalf("started %d kernels for a cold cache, want 1", started)
	}
}

func TestLazyRestoreStartup(t *testing.T) {
	const (
		ph1 = "11111111-1111-4111-8111-111111111111"
		ph2 = "22222222-2222-4222-8222-222222222222"
	)
	f := &fakeKernels{}
	cache := &memCache{
		init: json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}`),
		new: json.RawMessage(`{
			"modes":{"currentModeId":"default"},
			"models":{"currentModelId":"m-medium","availableModels":[{"modelId":"m-low"},{"modelId":"m-medium"}]},
			"configOptions":[{"id":"model","currentValue":"m"},{"id":"thinking_level","currentValue":"medium"}]
		}`),
	}
	store := &memStore{m: map[string]string{ph1: "s1", ph2: "s2"}}
	c := runWith(t, f, func(s *Supervisor) {
		s.Cache = cache
		s.Sessions = store
		s.HideModelVariants = true
		s.ReplayLinger = 20 * time.Millisecond
	})

	// Replay Paseo's startup sequence across N existing sessions (persisted
	// placeholders + a real session id): initialize, load/resume, set_mode,
	// set_model, set_config_option. Each load starts a kernel only for its
	// history replay; resume and the settings start none.
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	c.response(1)

	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"` + ph1 + `","cwd":"/w1"}}`)
	r2, _ := c.response(2)
	res2 := r2["result"].(map[string]any)
	if res2["models"] != nil || res2["configOptions"] == nil {
		t.Fatalf("HideModelVariants on lazy load: %v", r2)
	}
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 }) // the replay kernel lingered, then stopped

	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"` + ph2 + `","cwd":"/w2"}}`)
	r3, _ := c.response(3)
	res3 := r3["result"].(map[string]any)
	if res3["models"] != nil || res3["configOptions"] == nil {
		t.Fatalf("HideModelVariants on lazy resume: %v", r3)
	}

	c.send(`{"jsonrpc":"2.0","id":4,"method":"session/load","params":{"sessionId":"s3","cwd":"/w3"}}`)
	if r, _ := c.response(4); r["result"] == nil {
		t.Fatalf("real id load: %v", r)
	}
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 2 })

	c.send(`{"jsonrpc":"2.0","id":5,"method":"session/set_mode","params":{"sessionId":"` + ph1 + `","modeId":"default"}}`)
	if r, _ := c.response(5); r["result"] == nil {
		t.Fatalf("set_mode: %v", r)
	}
	c.send(`{"jsonrpc":"2.0","id":6,"method":"session/set_model","params":{"sessionId":"` + ph2 + `","modelId":"m-low"}}`)
	if r, _ := c.response(6); r["result"] == nil {
		t.Fatalf("set_model: %v", r)
	}
	c.send(`{"jsonrpc":"2.0","id":7,"method":"session/set_config_option","params":{"sessionId":"` + ph1 + `","configId":"thinking_level","value":"high"}}`)
	r7, _ := c.response(7)
	opts7 := r7["result"].(map[string]any)["configOptions"].([]any)
	if opts7[0].(map[string]any)["currentValue"] != "m" || opts7[1].(map[string]any)["currentValue"] != "high" {
		t.Fatalf("set_config_option did not update matching option: %v", opts7)
	}

	if started, stopped := f.counts(); started != 2 || stopped != 2 {
		t.Fatalf("startup restore started %d and stopped %d kernels, want 2 replay kernels, both stopped", started, stopped)
	}

	// First real prompt starts the kernel, restores all 3 sessions and their
	// settings, and executes the prompt transparently.
	c.send(`{"jsonrpc":"2.0","id":8,"method":"session/prompt","params":{"sessionId":"` + ph1 + `","prompt":[]}}`)
	r8, notes := c.response(8)
	if r8["result"] == nil {
		t.Fatalf("prompt after lazy restore: %v", r8)
	}
	if started, _ := f.counts(); started != 3 {
		t.Fatalf("started %d kernels, want 3", started)
	}
	want := []string{
		"initialize",
		"session/load", "session/set_mode", "session/set_config_option",
		"session/load", "session/set_model",
		"session/load",
		"session/prompt",
	}
	if got := f.methods(2); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("kernel got %v, want %v", got, want)
	}
	// (Earlier notes are the loads' trailing commands updates.)
	if len(notes) == 0 || notes[len(notes)-1]["params"].(map[string]any)["sessionId"] != ph1 {
		t.Fatalf("prompt update not mapped to placeholder: %v", notes)
	}
}

func TestUnknownSessionSettingStartsKernelAndEmptyConfigOptionsReturnsEmptyObj(t *testing.T) {
	f := &fakeKernels{}
	// warmCache() has no configOptions -> set_config_option returns {}.
	c := runLazy(t, f, warmCache(), &memStore{m: map[string]string{}}, 0)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{}}`)
	r2, _ := c.response(2)
	ph := placeholderOf(t, r2)
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/set_config_option","params":{"sessionId":"` + ph + `","configId":"thinking_level","value":"high"}}`)
	r3, _ := c.response(3)
	if len(r3["result"].(map[string]any)) != 0 {
		t.Fatalf("want {} when no configOptions cached, got %v", r3)
	}
	if started, _ := f.counts(); started != 0 {
		t.Fatalf("started %d kernels on cached placeholder setting", started)
	}

	// Unknown session ID must fall through to the kernel.
	c.send(`{"jsonrpc":"2.0","id":4,"method":"session/set_model","params":{"sessionId":"unknown-id","modelId":"m2"}}`)
	c.response(4)
	if started, _ := f.counts(); started != 1 {
		t.Fatalf("unknown sessionId started %d kernels, want 1", started)
	}
}

func TestColdCacheRestoreFilledOnce(t *testing.T) {
	f := &fakeKernels{}
	cache := &FileCache{Path: filepath.Join(t.TempDir(), "cache.json"), Key: "k", TTL: time.Hour}
	c1 := runLazy(t, f, cache, nil, 0)
	c2 := runLazy(t, f, cache, nil, 0)
	c3 := runLazy(t, f, cache, nil, 0)

	c1.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c1.response(1) // c1 holds the fill lock and started the only kernel
	c2.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c3.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	time.Sleep(100 * time.Millisecond) // c2 and c3 are waiting on the fill lock

	// First agent sends session/load instead of session/new on cold restart.
	c1.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s1","cwd":"/w1"}}`)
	c1.response(2) // populates cache from load metadata and releases fill lock

	c2.response(1)
	c3.response(1)
	c2.send(`{"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"s2","cwd":"/w2"}}`)
	c3.send(`{"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"s3","cwd":"/w3"}}`)
	if r, _ := c2.response(2); r["result"] == nil {
		t.Fatalf("c2 load: %v", r)
	}
	if r, _ := c3.response(2); r["result"] == nil {
		t.Fatalf("c3 load: %v", r)
	}
	if started, _ := f.counts(); started != 1 {
		t.Fatalf("started %d kernels for a cold restore, want 1", started)
	}
}

func TestConcurrentStartCap(t *testing.T) {
	f := &fakeKernels{
		startDelay: 80 * time.Millisecond,
		initDelay:  200 * time.Millisecond,
	}
	cache := &FileCache{Path: filepath.Join(t.TempDir(), "cache.json"), Key: "k", TTL: time.Hour}
	cache.SaveInitialize(json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}`))
	cache.SaveSessionNew(json.RawMessage(`{"modes":{"currentModeId":"default"}}`))

	c1 := runLazy(t, f, cache, nil, 0)
	c2 := runLazy(t, f, cache, nil, 0)
	c3 := runLazy(t, f, cache, nil, 0)
	for _, c := range []*testClient{c1, c2, c3} {
		c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		c.response(1)
		c.send(`{"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"s1","cwd":"/w"}}`)
		c.response(2)
	}
	if started, _ := f.counts(); started != 0 {
		t.Fatalf("warm startup started %d kernels", started)
	}

	// Trigger simultaneous kernel starts. c1 goes first; c2 and c3 wait on the start lock.
	c1.send(prompt(3, "hello"))
	time.Sleep(30 * time.Millisecond)
	c2.send(prompt(3, "hello"))
	c3.send(prompt(3, "hello"))

	// Cancel c3 while it is waiting for c1 to finish starting/restoring.
	time.Sleep(80 * time.Millisecond)
	cancelStart := time.Now()
	c3.send(cancelLine("s1"))
	r3, _ := c3.response(3)
	if took := time.Since(cancelStart); took > 150*time.Millisecond {
		t.Fatalf("cancel while waiting for start lock took %s", took)
	}
	if r3["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("cancelled prompt: %v", r3)
	}

	if r1, _ := c1.response(3); r1["result"] == nil {
		t.Fatalf("c1 prompt: %v", r1)
	}
	if r2, _ := c2.response(3); r2["result"] == nil {
		t.Fatalf("c2 prompt: %v", r2)
	}
	if started, _ := f.counts(); started != 2 {
		t.Fatalf("started %d kernels, want 2 (c3 cancelled before start)", started)
	}
	f.mu.Lock()
	maxConcurrent := f.maxActiveStarts
	f.mu.Unlock()
	if maxConcurrent != 1 {
		t.Fatalf("max concurrent starts = %d, want 1", maxConcurrent)
	}
}

func promptText(m map[string]any) string {
	params, _ := m["params"].(map[string]any)
	blocks, _ := params["prompt"].([]any)
	if len(blocks) == 0 {
		return ""
	}
	b, _ := blocks[0].(map[string]any)
	s, _ := b["text"].(string)
	return s
}

func runWith(t *testing.T, f *fakeKernels, configure func(*Supervisor)) *testClient {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	c := &testClient{t: t, in: inW, out: make(chan string, 64), done: make(chan error, 1)}
	go func() {
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
			c.out <- sc.Text()
		}
		close(c.out)
	}()
	s := &Supervisor{ClientIn: inR, ClientOut: outW, Start: f.start, RestoreTimeout: 5 * time.Second}
	configure(s)
	go func() {
		c.done <- s.Run()
		outW.Close()
	}()
	t.Cleanup(func() { inW.Close() })
	return c
}

func prompt(id int, text string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":%q}]}}`, id, text)
}

func openSession(c *testClient) {
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	c.response(2)
}

func TestTurnGuard(t *testing.T) {
	cases := []struct {
		text     string
		guard    bool
		wantFail bool
	}{
		{"hello", true, false},
		{"kernel-error", true, true},
		{"usage-limit", true, true},
		{"usage-limit", false, false},
		{"usage-limit-heading", true, false},
		{"late-error", true, true},
		{"quoted-error", true, false},
		{"empty", true, true},
		{"kernel-error", false, false},
		{"empty", false, false},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%s/guard=%v", tc.text, tc.guard), func(t *testing.T) {
			f := &fakeKernels{}
			c := runWith(t, f, func(s *Supervisor) { s.TurnGuard = tc.guard })
			openSession(c)
			c.send(prompt(3, tc.text))
			r, _ := c.response(3)
			failed := r["error"] != nil
			if failed != tc.wantFail {
				t.Fatalf("failed=%v, want %v: %v", failed, tc.wantFail, r)
			}
			if failed && r["error"].(map[string]any)["code"] != float64(CodeTurnFailed) {
				t.Fatalf("error code: %v", r)
			}
		})
	}
}

func TestAutoContinueAfterHarnessCrash(t *testing.T) {
	cases := []struct {
		name            string
		autoContinue    int
		continueCrashes int
		wantPrompts     int
		wantFail        bool
		continueEmpty   bool // the continuation ends without output
	}{
		{"recovers", 2, 0, 2, false, false},
		{"continuation with nothing left to say", 2, 0, 2, false, true},
		{"recovers on the last attempt", 2, 1, 3, false, false},
		{"gives up", 2, 5, 3, true, false},
		{"disabled", 0, 0, 1, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeKernels{continueCrashes: tc.continueCrashes, continueEmpty: tc.continueEmpty}
			c := runWith(t, f, func(s *Supervisor) { s.TurnGuard = true; s.AutoContinue = tc.autoContinue })
			openSession(c)
			c.send(prompt(3, "harness-crash"))
			r, notes := c.response(3)
			if failed := r["error"] != nil; failed != tc.wantFail {
				t.Fatalf("failed=%v, want %v: %v", failed, tc.wantFail, r)
			}
			var prompts []string
			f.mu.Lock()
			for _, m := range f.received[0] {
				if m["method"] == "session/prompt" {
					prompts = append(prompts, promptText(m))
				}
			}
			f.mu.Unlock()
			if len(prompts) != tc.wantPrompts {
				t.Fatalf("kernel got %d prompts, want %d: %q", len(prompts), tc.wantPrompts, prompts)
			}
			var text strings.Builder
			for _, n := range notes {
				b, _ := json.Marshal(n)
				text.Write(b)
			}
			if tc.wantPrompts > 1 && !strings.Contains(text.String(), "continuing (1/2)") {
				t.Fatalf("client not told about the continuation: %s", text.String())
			}
			if !tc.wantFail && !tc.continueEmpty && !strings.Contains(text.String(), "continued") {
				t.Fatalf("continuation output missing: %s", text.String())
			}
			// The connection is still usable.
			c.send(prompt(4, "hello"))
			if r, _ := c.response(4); r["result"] == nil {
				t.Fatalf("next prompt: %v", r)
			}
		})
	}
}

func TestCancelDuringContinuation(t *testing.T) {
	f := &fakeKernels{continueHang: true}
	c := runWith(t, f, func(s *Supervisor) { s.TurnGuard = true; s.AutoContinue = 2 })
	openSession(c)
	c.send(prompt(3, "harness-crash"))
	waitFor(t, func() bool { return len(f.methods(0)) == 4 }) // the continuation reached the kernel
	c.send(`{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s1"}}`)
	r, _ := c.response(3)
	if res, _ := r["result"].(map[string]any); res["stopReason"] != "cancelled" {
		t.Fatalf("cancel: %v", r)
	}
	// The kernel's late answer to the continuation is dropped; the next
	// prompt goes once it arrived.
	c.send(prompt(4, "hello"))
	r, _ = c.response(4)
	if r["result"] == nil {
		t.Fatalf("next prompt: %v", r)
	}
	select {
	case line := <-c.out:
		t.Fatalf("unexpected output after the turn: %s", line)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestWatchdogFailsSilentTurn(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) { s.TurnTimeout = 100 * time.Millisecond })
	openSession(c)
	start := time.Now()
	c.send(prompt(3, "hang"))
	r, _ := c.response(3)
	if r["error"] == nil {
		t.Fatalf("silent turn: %v", r)
	}
	if took := time.Since(start); took < 100*time.Millisecond {
		t.Fatalf("failed after %s, before the timeout", took)
	}
	waitFor(t, func() bool {
		return fmt.Sprint(f.methods(0)) == "[initialize session/new session/prompt session/cancel]"
	})
}

func TestWatchdogWaitsWhileKernelAsksClient(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) { s.TurnTimeout = 50 * time.Millisecond; s.TurnGuard = true })
	openSession(c)
	c.send(prompt(3, "ask"))
	if req := c.next(); req["id"] != "k1" {
		t.Fatalf("want the permission request, got %v", req)
	}
	select {
	case line := <-c.out:
		t.Fatalf("watchdog fired while the client was deciding: %s", line)
	case <-time.After(300 * time.Millisecond):
	}
	c.send(`{"jsonrpc":"2.0","id":"k1","result":{"outcome":{"outcome":"cancelled"}}}`)
	if r, _ := c.response(3); r["result"] == nil {
		t.Fatalf("turn after the client answered: %v", r)
	}
}

func TestLargeLinesPassIntact(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) {})
	openSession(c)
	text := "size:" + strings.Repeat("A", 12<<20) // like a base64 image
	c.send(prompt(3, text))
	r, notes := c.response(3)
	if r["result"] == nil || len(notes) == 0 {
		t.Fatalf("large prompt: %v", r)
	}
	got := notes[0]["params"].(map[string]any)["update"].(map[string]any)["content"].(map[string]any)["text"]
	if got != fmt.Sprint(len(text)) {
		t.Fatalf("kernel saw a %v-byte prompt, want %d", got, len(text))
	}
}

func TestIdleStopNotPostponedByWatchdogTicks(t *testing.T) {
	// The watchdog ticks every 10ms here; the idle timer (150ms) must still
	// fire. Re-arming it on every tick postponed idle shutdown forever.
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) {
		s.IdleTimeout = 150 * time.Millisecond
		s.TurnTimeout = 40 * time.Millisecond
	})
	openSession(c)
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })
}

func cancelLine(session string) string {
	return `{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"` + session + `"}}`
}

func TestCancelAnsweredAtOnceAndNextPromptHeld(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) { s.TurnGuard = true })
	openSession(c)
	c.send(prompt(3, "slow-cancel"))
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	c.send(cancelLine("s1"))
	r, _ := c.response(3)
	if took := time.Since(start); took > 150*time.Millisecond {
		t.Fatalf("cancel answered after %s; clients give up after ~2s and the kernel takes longer", took)
	}
	if r["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("cancelled prompt: %v", r)
	}

	// The next prompt goes in right away (as Paseo does) and is held until
	// the kernel has finished the cancelled turn; none of that turn's late
	// output may reach the client.
	c.send(prompt(4, "hello"))
	r, notes := c.response(4)
	if r["result"] == nil {
		t.Fatalf("prompt after cancel: %v", r)
	}
	for _, n := range notes {
		if strings.Contains(fmt.Sprint(n), "late chunk") || n["id"] == float64(3) {
			t.Fatalf("output of the cancelled turn leaked: %v", n)
		}
	}
	methods := f.methods(0)
	if got := fmt.Sprint(methods[len(methods)-3:]); got != "[session/prompt session/cancel session/prompt]" {
		t.Fatalf("kernel saw %v", methods)
	}
}

func TestCancelDuringRestoreNeverReachesKernel(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) { s.IdleTimeout = 50 * time.Millisecond })
	openSession(c)
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })

	f.mu.Lock()
	f.initDelay = 500 * time.Millisecond // the restore blocks for a while
	f.mu.Unlock()
	c.send(prompt(3, "hello"))
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	c.send(cancelLine("s1"))
	r, _ := c.response(3)
	if took := time.Since(start); took > 150*time.Millisecond {
		t.Fatalf("cancel during restore answered after %s", took)
	}
	if r["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("cancelled prompt: %v", r)
	}
	// The connection still works, and the cancelled prompt never ran.
	c.send(prompt(4, "hello"))
	if r, _ := c.response(4); r["result"] == nil {
		t.Fatalf("prompt after cancel: %v", r)
	}
	prompts := 0
	for _, m := range f.methods(1) {
		if m == "session/prompt" {
			prompts++
		}
	}
	if prompts != 1 {
		t.Fatalf("restored kernel ran %d prompts, want only the second (%v)", prompts, f.methods(1))
	}
}

func TestKernelCancellationErrorBecomesStopReason(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) { s.TurnGuard = true })
	openSession(c)
	c.send(prompt(3, "self-cancel"))
	r, _ := c.response(3)
	if r["error"] != nil || r["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("kernel cancellation error not mapped: %v", r)
	}
}

func TestCancelHeldPrompt(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) {})
	openSession(c)
	c.send(prompt(3, "slow-cancel"))
	time.Sleep(50 * time.Millisecond)
	c.send(cancelLine("s1"))
	c.response(3)
	c.send(prompt(4, "hello")) // held behind the cancelled turn
	c.send(cancelLine("s1"))   // the client cancels that one too
	r, _ := c.response(4)
	if r["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("held prompt: %v", r)
	}
	time.Sleep(500 * time.Millisecond) // the kernel finishes the first turn
	if n := strings.Count(fmt.Sprint(f.methods(0)), "session/prompt"); n != 1 {
		t.Fatalf("cancelled held prompt reached the kernel: %v", f.methods(0))
	}
}

func TestNoDeadlockWhenBothSidesWrite(t *testing.T) {
	// The kernel floods output while the client sends a burst of requests.
	// Writing to the kernel from the main loop deadlocked here: the loop
	// blocked on the kernel's stdin while the kernel blocked on its stdout,
	// which only the loop reads.
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) {})
	openSession(c)
	c.send(prompt(3, "flood"))
	for i := range 50 {
		c.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"session/set_mode","params":{"sessionId":"s1","modeId":"default"}}`, 100+i))
	}
	seen := map[float64]bool{}
	for len(seen) < 51 {
		m := c.next()
		if id, ok := m["id"].(float64); ok {
			seen[id] = true
		}
	}
}

func TestHideModelVariants(t *testing.T) {
	for _, hide := range []bool{true, false} {
		t.Run(fmt.Sprint("hide=", hide), func(t *testing.T) {
			f := &fakeKernels{}
			cache := &memCache{}
			c := runWith(t, f, func(s *Supervisor) { s.HideModelVariants = hide; s.Cache = cache })
			c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
			c.response(1)
			c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
			r, _ := c.response(2)
			_, hasModels := r["result"].(map[string]any)["models"]
			if hasModels == hide {
				t.Fatalf("models present=%v with hide=%v: %v", hasModels, hide, r)
			}
			if r["result"].(map[string]any)["configOptions"] == nil {
				t.Fatalf("configOptions lost: %v", r)
			}
			// The cache keeps the kernel's full answer...
			if _, sn := cache.Load(); !strings.Contains(string(sn), `"models"`) {
				t.Fatalf("cache lost the model list: %s", sn)
			}
			// ...and answers from it are stripped the same way.
			c.send(`{"jsonrpc":"2.0","id":3,"method":"session/new","params":{"cwd":"/w"}}`)
			r, _ = c.response(3)
			if _, has := r["result"].(map[string]any)["models"]; has == hide {
				t.Fatalf("cached answer: models present=%v with hide=%v", has, hide)
			}
		})
	}
}

func TestLazyRestoreMissingSessionFailsCleanly(t *testing.T) {
	const (
		phMissing = "11111111-1111-4111-8111-111111111111"
		phHealthy = "22222222-2222-4222-8222-222222222222"
	)
	f := &fakeKernels{
		missingSessions: map[string]bool{"s-gone": true},
	}
	cache := warmCache()
	store := &memStore{m: map[string]string{
		phMissing: "s-gone",
		phHealthy: "s-ok",
	}}
	c := runWith(t, f, func(s *Supervisor) {
		s.Cache = cache
		s.Sessions = store
	})

	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	c.response(1)
	// session/resume is answered from the cache, so the missing session is
	// only found out on restore; session/load goes to the kernel (for the
	// replay), so a missing session fails right there.
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"` + phMissing + `","cwd":"/w1"}}`)
	if r, _ := c.response(2); r["result"] == nil {
		t.Fatalf("cached resume missing: %v", r)
	}
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/load","params":{"sessionId":"` + phHealthy + `","cwd":"/w2"}}`)
	if r, _ := c.response(3); r["result"] == nil {
		t.Fatalf("load healthy: %v", r)
	}
	c.send(`{"jsonrpc":"2.0","id":9,"method":"session/load","params":{"sessionId":"s-gone","cwd":"/w1"}}`)
	if r, _ := c.response(9); r["error"] == nil {
		t.Fatalf("load of a missing session: %v", r)
	}

	// Prompting the missing session starts the kernel, tries session/load for
	// both (s-gone fails cleanly with a warning, s-ok succeeds), and returns
	// the kernel's JSON-RPC error for s-gone without crashing.
	c.send(`{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"` + phMissing + `","prompt":[]}}`)
	r4, _ := c.response(4)
	if r4["error"] == nil {
		t.Fatalf("expected JSON-RPC error for missing session, got %v", r4)
	}

	// The healthy session still works cleanly.
	c.send(`{"jsonrpc":"2.0","id":5,"method":"session/prompt","params":{"sessionId":"` + phHealthy + `","prompt":[]}}`)
	r5, _ := c.response(5)
	if r5["result"] == nil {
		t.Fatalf("healthy session failed after missing session: %v", r5)
	}
}

func TestSupervisorLiveRegistry(t *testing.T) {
	liveDir := filepath.Join(t.TempDir(), "live")
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) {
		s.IdleTimeout = 50 * time.Millisecond
		s.Live = &LiveRegistry{Dir: liveDir}
	})

	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	c.response(2)

	reader := &LiveRegistry{Dir: liveDir}
	waitFor(t, func() bool {
		return reader.Active()["s1"]
	})

	// Idle kernel shutdown must keep s1 registered as live.
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })
	if !reader.Active()["s1"] {
		t.Fatal("s1 lost live protection after idle kernel shutdown")
	}

	// Closing the client removes the registration files cleanly.
	_ = c.in.Close()
	if err := <-c.done; err != nil {
		t.Fatalf("supervisor exit: %v", err)
	}
	waitFor(t, func() bool {
		entries, err := os.ReadDir(liveDir)
		return err == nil && len(entries) == 0
	})
}

// A daemon restart loads every agent's session at once. Each load needs a
// kernel for its history replay, but kernels must run one at a time and stop
// once replayed, so the storm never holds more than one.
func TestRestoreStormReplaysOneKernelAtATime(t *testing.T) {
	f := &fakeKernels{startDelay: 30 * time.Millisecond, initDelay: 60 * time.Millisecond, loadDelay: 100 * time.Millisecond}
	cache := &FileCache{Path: filepath.Join(t.TempDir(), "cache.json"), Key: "k", TTL: time.Hour}
	cache.SaveInitialize(json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}`))
	cache.SaveSessionNew(json.RawMessage(`{"modes":{"currentModeId":"default"}}`))

	var clients []*testClient
	for range 4 {
		c := runLazy(t, f, cache, nil, time.Hour) // a long idle timeout must not keep replay kernels
		c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		c.response(1)
		clients = append(clients, c)
	}
	for _, c := range clients {
		c.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s1","cwd":"/w"}}`)
	}
	for i, c := range clients {
		r, notes := c.response(2)
		if r["result"] == nil {
			t.Fatalf("client %d load: %v", i, r)
		}
		if len(notes) == 0 || !strings.Contains(fmt.Sprint(notes), "replayed history") {
			t.Fatalf("client %d got no history replay: %v", i, notes)
		}
	}
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 4 })
	f.mu.Lock()
	maxAlive := f.maxAlive
	f.mu.Unlock()
	if maxAlive != 1 {
		t.Fatalf("%d kernels alive at once during the restore storm, want 1", maxAlive)
	}

	// The sessions stay usable: a prompt restores the kernel as usual.
	clients[0].send(prompt(3, "hello"))
	if r, _ := clients[0].response(3); r["result"] == nil {
		t.Fatalf("prompt after replay: %v", r)
	}
}

// A kernel already running (e.g. another session's turn) is not stopped by a
// session/load on the same connection.
func TestLoadWithKernelRunningKeepsIt(t *testing.T) {
	f := &fakeKernels{}
	c := runLazy(t, f, warmCache(), &memStore{m: map[string]string{}}, time.Hour)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	r, _ := c.response(2)
	ph := placeholderOf(t, r)
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
	c.response(3)
	c.send(`{"jsonrpc":"2.0","id":4,"method":"session/load","params":{"sessionId":"s2","cwd":"/w"}}`)
	if r, notes := c.response(4); r["result"] == nil || len(notes) == 0 {
		t.Fatalf("load: %v %v", r, notes)
	}
	if started, stopped := f.counts(); started != 1 || stopped != 0 {
		t.Fatalf("started %d stopped %d, want the running kernel kept", started, stopped)
	}
}

// A prompt for a lazy session arriving while a replay load is in flight
// creates the session through a passthrough call; the load's answer arrives
// during it and must not stop the kernel under that call.
func TestPromptDuringReplayKeepsKernel(t *testing.T) {
	f := &fakeKernels{loadDelay: 300 * time.Millisecond}
	c := runLazy(t, f, warmCache(), &memStore{m: map[string]string{}}, time.Hour)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	r, _ := c.response(2)
	ph := placeholderOf(t, r)
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/load","params":{"sessionId":"s2","cwd":"/w"}}`)
	time.Sleep(100 * time.Millisecond)
	c.send(`{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
	if r, _ := c.response(3); r["result"] == nil {
		t.Fatalf("load: %v", r)
	}
	if r, _ := c.response(4); r["result"] == nil {
		t.Fatalf("prompt: %v", r)
	}
	if started, _ := f.counts(); started != 1 {
		t.Fatalf("started %d kernels, want 1", started)
	}
}

// A client that goes away while waiting for the start lock must not start a
// kernel once it gets the lock.
func TestClosedClientWaitingForStartLockStartsNothing(t *testing.T) {
	f := &fakeKernels{loadDelay: 500 * time.Millisecond}
	cache := &FileCache{Path: filepath.Join(t.TempDir(), "cache.json"), Key: "k", TTL: time.Hour}
	cache.SaveInitialize(json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}`))
	cache.SaveSessionNew(json.RawMessage(`{"modes":{"currentModeId":"default"}}`))
	c1 := runLazy(t, f, cache, nil, time.Hour)
	c2 := runLazy(t, f, cache, nil, time.Hour)
	for _, c := range []*testClient{c1, c2} {
		c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		c.response(1)
	}
	c1.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s1","cwd":"/w"}}`)
	time.Sleep(100 * time.Millisecond) // c1 holds the start lock
	c2.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s1","cwd":"/w"}}`)
	time.Sleep(50 * time.Millisecond) // c2 waits for it
	c2.in.Close()
	<-c2.done
	c1.response(2)
	time.Sleep(200 * time.Millisecond)
	if started, _ := f.counts(); started != 1 {
		t.Fatalf("started %d kernels, want only the live client's", started)
	}
}

// session/load on a cold cache fills it, replays and stops the replay kernel.
func TestColdCacheLoadReplaysAndFills(t *testing.T) {
	f := &fakeKernels{}
	cache := &FileCache{Path: filepath.Join(t.TempDir(), "cache.json"), Key: "k", TTL: time.Hour}
	c := runLazy(t, f, cache, nil, time.Hour)
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1) // cold: the kernel answered
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s1","cwd":"/w"}}`)
	r, notes := c.response(2)
	if r["result"] == nil || len(notes) == 0 {
		t.Fatalf("load: %v %v", r, notes)
	}
	if init, sn := cache.Load(); init == nil || sn == nil {
		t.Fatalf("cache not filled: %s / %s", init, sn)
	}
}

// Paseo sends mode/model/config settings right after a load. During the
// replay kernel's linger they go to the kernel, and it still stops after.
func TestSettingsDuringReplayLingerStillStop(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) {
		s.Cache = warmCache()
		s.IdleTimeout = time.Hour
		s.ReplayLinger = 200 * time.Millisecond
	})
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s1","cwd":"/w"}}`)
	c.response(2)
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/set_mode","params":{"sessionId":"s1","modeId":"default"}}`)
	c.response(3)
	if got := f.methods(0); fmt.Sprint(got) != "[initialize session/load session/set_mode]" {
		t.Fatalf("kernel got %v", got)
	}
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })

	// The setting is restored with the session on the next prompt.
	c.send(prompt(4, "hello"))
	c.response(4)
	if got := f.methods(1); fmt.Sprint(got) != "[initialize session/load session/set_mode session/prompt]" {
		t.Fatalf("restored kernel got %v", got)
	}
}

// A prompt during the linger turns the replay kernel into an ordinary one,
// kept for the idle timeout.
func TestPromptDuringReplayLingerKeepsKernel(t *testing.T) {
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) {
		s.Cache = warmCache()
		s.IdleTimeout = time.Hour
		s.ReplayLinger = 200 * time.Millisecond
	})
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s1","cwd":"/w"}}`)
	c.response(2)
	c.send(prompt(3, "hello"))
	c.response(3)
	time.Sleep(400 * time.Millisecond)
	if started, stopped := f.counts(); started != 1 || stopped != 0 {
		t.Fatalf("started %d stopped %d, want the kernel kept after a prompt", started, stopped)
	}
}

// usageLimitText is the kernel's quota text (from its quota_errors.py).
const usageLimitText = "Usage Limit Reached\n\nYou have reached your current quota for this period. Your limit will reset in 2 days, 12 hours."

func TestQuotaFailures(t *testing.T) {
	stored := quotaMessage(time.Date(2026, 12, 8, 6, 30, 57, 0, time.UTC))
	cases := []struct {
		name, prompt string
		quota        string // what QuotaError reports for s1
		want         string // the failure message
	}{
		{"kernel text", "usage-limit", "", "agy-acp-muzzle: kernel error: " + usageLimitText},
		{"empty turn, recorded quota", "empty", stored, "agy-acp-muzzle: turn ended without any output; the kernel recorded a quota error:\n" + stored},
		{"empty turn, nothing recorded", "empty", "", "agy-acp-muzzle: turn ended without any output"},
		{"silent turn, recorded quota", "hang", stored, "agy-acp-muzzle: turn timed out: no output from the kernel for 100ms; the kernel recorded a quota error:\n" + stored},
		{"silent after output, recorded quota", "work-then-hang", stored, "agy-acp-muzzle: turn timed out: no output from the kernel for 100ms"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeKernels{}
			var (
				mu    sync.Mutex
				asked []string
			)
			c := runWith(t, f, func(s *Supervisor) {
				s.TurnGuard = true
				s.TurnTimeout = 100 * time.Millisecond
				s.QuotaError = func(session string) string {
					mu.Lock()
					defer mu.Unlock()
					asked = append(asked, session)
					return tc.quota
				}
			})
			openSession(c)
			c.send(prompt(3, tc.prompt))
			r, _ := c.response(3)
			e, _ := r["error"].(map[string]any)
			if e == nil || e["message"] != tc.want {
				t.Fatalf("got %v, want message %q", r, tc.want)
			}
			if strings.Contains(tc.want, "Usage Limit Reached") && !pluginQuotaRe.MatchString(e["message"].(string)) {
				t.Fatalf("quota-resume plugin would not parse %q", e["message"])
			}
			if tc.prompt == "usage-limit" && !pluginQuotaRe.MatchString(e["message"].(string)) {
				t.Fatalf("quota-resume plugin would not parse %q", e["message"])
			}
			mu.Lock()
			defer mu.Unlock()
			switch tc.prompt {
			case "usage-limit", "work-then-hang":
				if len(asked) != 0 {
					t.Fatalf("QuotaError consulted (%v) for a turn that had output", asked)
				}
			default:
				if len(asked) != 1 || asked[0] != "s1" {
					t.Fatalf("QuotaError asked for %v, want the kernel session s1", asked)
				}
			}
		})
	}
}

func TestLoadAndResumeDoNotPoisonSessionNewCache(t *testing.T) {
	f := &fakeKernels{
		loadResult: map[string]any{
			"modes": map[string]any{
				"currentModeId":  "yolo",
				"availableModes": []any{map[string]any{"id": "default"}, map[string]any{"id": "yolo"}},
			},
			"configOptions": []any{
				map[string]any{"id": "model", "category": "model", "currentValue": "m-alt"},
				map[string]any{"id": "thinking_level", "category": "thought_level", "currentValue": "low"},
				map[string]any{"id": "mode", "category": "mode", "currentValue": "yolo", "options": []any{map[string]any{"value": "default"}, map[string]any{"value": "yolo"}}},
			},
		},
	}
	warmNew := json.RawMessage(`{
		"modes":{"currentModeId":"default","availableModes":[{"id":"default"},{"id":"yolo"}]},
		"configOptions":[
			{"id":"model","category":"model","currentValue":"m"},
			{"id":"thinking_level","category":"thought_level","currentValue":"medium"},
			{"id":"mode","category":"mode","currentValue":"default","options":[{"value":"default"},{"value":"yolo"}]}
		]
	}`)
	cache := &memCache{
		init: json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}`),
		new:  warmNew,
	}

	// Loading a persisted "yolo" session must return "yolo" to that client
	// without overwriting the warm sessionNew cache.
	c1 := runWith(t, f, func(s *Supervisor) {
		s.Cache = cache
		s.HideModelVariants = true
		s.ReplayLinger = 20 * time.Millisecond
	})
	c1.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c1.response(1)
	c1.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s-yolo","cwd":"/w"}}`)
	rLoad, _ := c1.response(2)
	if got := rLoad["result"].(map[string]any)["modes"].(map[string]any)["currentModeId"]; got != "yolo" {
		t.Fatalf("session/load currentModeId = %v, want yolo", got)
	}
	// Also exercise session/resume on a running kernel.
	c1.send(`{"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"s-yolo2","cwd":"/w"}}`)
	rResume, _ := c1.response(3)
	if got := rResume["result"].(map[string]any)["modes"].(map[string]any)["currentModeId"]; got != "yolo" {
		t.Fatalf("session/resume currentModeId = %v, want yolo", got)
	}

	_, sn := cache.Load()
	if strings.Contains(string(sn), `"yolo"`) && !strings.Contains(string(sn), `"currentModeId":"default"`) {
		t.Fatalf("warm cache poisoned by load/resume: %s", sn)
	}
	if string(sn) != string(warmNew) {
		t.Fatalf("warm cache modified by load/resume:\ngot:  %s\nwant: %s", sn, warmNew)
	}

	// A new session answered from cache must still report default mode.
	c2 := runWith(t, f, func(s *Supervisor) {
		s.Cache = cache
		s.HideModelVariants = true
	})
	c2.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c2.response(1)
	c2.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	rNew, _ := c2.response(2)
	placeholderOf(t, rNew)
	if got := rNew["result"].(map[string]any)["modes"].(map[string]any)["currentModeId"]; got != "default" {
		t.Fatalf("cached session/new currentModeId = %v, want default", got)
	}
}

func TestColdCacheSeededFromLoadNormalizesModeAndReconcilesDrift(t *testing.T) {
	f := &fakeKernels{
		newResult: map[string]any{
			"sessionId": "s-new",
			"modes": map[string]any{
				"currentModeId":  "default",
				"availableModes": []any{map[string]any{"id": "default"}, map[string]any{"id": "yolo"}},
			},
			"configOptions": []any{
				map[string]any{"id": "model", "category": "model", "currentValue": "m"},
				map[string]any{"id": "thinking_level", "category": "thought_level", "currentValue": "medium"},
				map[string]any{"id": "mode", "category": "mode", "currentValue": "default", "options": []any{map[string]any{"value": "default"}, map[string]any{"value": "yolo"}}},
			},
		},
		loadResult: map[string]any{
			"modes": map[string]any{
				"currentModeId":  "yolo",
				"availableModes": []any{map[string]any{"id": "default"}, map[string]any{"id": "yolo"}},
			},
			"configOptions": []any{
				map[string]any{"id": "model", "category": "model", "currentValue": "m-alt"},
				map[string]any{"id": "thinking_level", "category": "thought_level", "currentValue": "low"},
				map[string]any{"id": "mode", "category": "mode", "currentValue": "yolo", "options": []any{map[string]any{"value": "default"}, map[string]any{"value": "yolo"}}},
			},
		},
	}
	cache := &FileCache{Path: filepath.Join(t.TempDir(), "cache.json"), Key: "k", TTL: time.Hour}

	// Cold cache gets seeded by a session/load of an old yolo session.
	c1 := runWith(t, f, func(s *Supervisor) {
		s.Cache = cache
		s.HideModelVariants = true
		s.ReplayLinger = 20 * time.Millisecond
	})
	c1.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c1.response(1)
	c1.send(`{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s-old","cwd":"/w"}}`)
	rLoad, _ := c1.response(2)
	if got := rLoad["result"].(map[string]any)["modes"].(map[string]any)["currentModeId"]; got != "yolo" {
		t.Fatalf("c1 session/load currentModeId = %v, want yolo", got)
	}
	_ = c1.in.Close()
	<-c1.done
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 1 })

	// Cache must have mode normalized to default, never yolo.
	_, sn := cache.Load()
	var cachedMap map[string]any
	if err := json.Unmarshal(sn, &cachedMap); err != nil {
		t.Fatal(err)
	}
	if got := cachedMap["modes"].(map[string]any)["currentModeId"]; got != "default" {
		t.Fatalf("cold-seeded cached modes.currentModeId = %v, want default", got)
	}
	opts := cachedMap["configOptions"].([]any)
	if got := opts[2].(map[string]any)["currentValue"]; got != "default" {
		t.Fatalf("cold-seeded cached mode configOption = %v, want default", got)
	}

	// A new session answered from this cold-seeded cache sees mode="default"
	// (so client sends set_mode="yolo"), and model="m-alt" / thinking_level="low"
	// (so client skips setting those). On first prompt, materialize must
	// reconcile m-alt + low and apply set_mode="yolo", and refresh cache to real defaults.
	c2 := runWith(t, f, func(s *Supervisor) {
		s.Cache = cache
		s.HideModelVariants = true
		s.IdleTimeout = 50 * time.Millisecond
	})
	c2.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c2.response(1)
	c2.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	rNew, _ := c2.response(2)
	ph := placeholderOf(t, rNew)
	if got := rNew["result"].(map[string]any)["modes"].(map[string]any)["currentModeId"]; got != "default" {
		t.Fatalf("c2 cached session/new currentModeId = %v, want default", got)
	}
	c2.send(`{"jsonrpc":"2.0","id":3,"method":"session/set_mode","params":{"sessionId":"` + ph + `","modeId":"yolo"}}`)
	c2.response(3)
	c2.send(`{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
	c2.response(4)

	want := []string{"initialize", "session/new", "session/set_config_option", "session/set_config_option", "session/set_mode", "session/prompt"}
	if got := f.methods(1); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("materialized kernel got %v, want %v", got, want)
	}

	// Cache is now updated to real session/new defaults (m / medium).
	_, sn2 := cache.Load()
	var cachedAfter map[string]any
	_ = json.Unmarshal(sn2, &cachedAfter)
	if got := cachedAfter["configOptions"].([]any)[0].(map[string]any)["currentValue"]; got != "m" {
		t.Fatalf("cache model after materialize = %v, want m", got)
	}

	// After idle stop, restore must replay reconciled settings too.
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 2 })
	c2.send(`{"jsonrpc":"2.0","id":5,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
	c2.response(5)
	wantRestore := []string{"initialize", "session/load", "session/set_config_option", "session/set_config_option", "session/set_mode", "session/prompt"}
	if got := f.methods(2); fmt.Sprint(got) != fmt.Sprint(wantRestore) {
		t.Fatalf("restored kernel got %v, want %v", got, wantRestore)
	}
}

func TestMaterializeReconcilesStaleCachedModeAndRespectsPolicy(t *testing.T) {
	newRes := map[string]any{
		"sessionId": "s-new",
		"modes":     map[string]any{"currentModeId": "default", "availableModes": []any{map[string]any{"id": "default"}, map[string]any{"id": "yolo"}}},
	}

	t.Run("reconciles stale yolo mode when policy allows", func(t *testing.T) {
		f := &fakeKernels{newResult: newRes}
		cache := &memCache{
			init: json.RawMessage(`{"protocolVersion":1}`),
			new:  json.RawMessage(`{"modes":{"currentModeId":"yolo","availableModes":[{"id":"default"},{"id":"yolo"}]}}`),
		}
		c := runLazy(t, f, cache, nil, 0)
		c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		c.response(1)
		c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
		rNew, _ := c.response(2)
		ph := placeholderOf(t, rNew)
		// Client skipped set_mode because stale cache said yolo.
		c.send(`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
		c.response(3)
		want := []string{"initialize", "session/new", "session/set_mode", "session/prompt"}
		if got := f.methods(0); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("kernel got %v, want %v", got, want)
		}
		if mode := f.message(0, "session/set_mode")["params"].(map[string]any)["modeId"]; mode != "yolo" {
			t.Fatalf("reconciled modeId = %v, want yolo", mode)
		}
	})

	t.Run("policy refusal blocks reconciled mode", func(t *testing.T) {
		f := &fakeKernels{newResult: newRes}
		cache := &memCache{
			init: json.RawMessage(`{"protocolVersion":1}`),
			new:  json.RawMessage(`{"modes":{"currentModeId":"yolo","availableModes":[{"id":"default"},{"id":"yolo"}]}}`),
		}
		c := runWith(t, f, func(s *Supervisor) {
			s.Cache = cache
			s.FromClient = func(line []byte) Decision {
				if strings.Contains(string(line), `"session/set_mode"`) && strings.Contains(string(line), `"yolo"`) {
					return Decision{Reply: []byte(`{"jsonrpc":"2.0","id":0,"error":{"code":-32600,"message":"refused"}}`)}
				}
				return Decision{Forward: line}
			}
		})
		c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		c.response(1)
		c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
		rNew, _ := c.response(2)
		ph := placeholderOf(t, rNew)
		c.send(`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[]}}`)
		c.response(3)
		want := []string{"initialize", "session/new", "session/prompt"}
		if got := f.methods(0); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("kernel got %v, want %v (refused mode must not be sent)", got, want)
		}
	})
}

// The kernel is silent while a tool call it started runs (e.g. a background
// render): the turn is working, so the watchdog waits for the tool instead.
func TestWatchdogWaitsForRunningTool(t *testing.T) {
	f := &fakeKernels{toolDuration: 400 * time.Millisecond, toolEndsTurn: true}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnTimeout = 100 * time.Millisecond
		s.ToolTimeout = time.Minute
	})
	openSession(c)
	c.send(prompt(3, "tool"))
	r, _ := c.response(3)
	if r["result"] == nil {
		t.Fatalf("a turn waiting for its tool call was failed: %v", r)
	}
	if f.eventLog() != "[tool-done]" {
		t.Fatalf("events = %s, want the tool to finish uncancelled", f.eventLog())
	}
}

// A tool call that runs past ToolTimeout without output fails the turn, naming the tool.
func TestWatchdogToolTimeout(t *testing.T) {
	f := &fakeKernels{} // the tool never finishes
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnTimeout = 50 * time.Millisecond
		s.ToolTimeout = 300 * time.Millisecond
	})
	openSession(c)
	start := time.Now()
	c.send(prompt(3, "tool"))
	r, _ := c.response(3)
	took := time.Since(start)
	e, _ := r["error"].(map[string]any)
	if e == nil || !strings.Contains(e["message"].(string), `tool call "sleep 120" still running after 300ms`) {
		t.Fatalf("got %v", r)
	}
	if took < 300*time.Millisecond {
		t.Fatalf("failed after %s: before the tool timeout", took)
	}
	waitFor(t, func() bool { return strings.Contains(f.eventLog(), "cancel") })
}

// ToolTimeout 0 waits for a running tool however long it takes; a turn with
// no tool running still fails after TurnTimeout.
func TestWatchdogNoToolLimit(t *testing.T) {
	f := &fakeKernels{toolDuration: 300 * time.Millisecond, toolEndsTurn: true}
	c := runWith(t, f, func(s *Supervisor) { s.TurnTimeout = 50 * time.Millisecond })
	openSession(c)
	c.send(prompt(3, "tool"))
	if r, _ := c.response(3); r["result"] == nil {
		t.Fatalf("tool turn failed: %v", r)
	}
	c.send(prompt(4, "hang"))
	if r, _ := c.response(4); r["error"] == nil {
		t.Fatalf("silent turn without a tool should fail: %v", r)
	}
}

func promptOf(m map[string]any) []any {
	blocks, _ := m["params"].(map[string]any)["prompt"].([]any)
	return blocks
}

// A conversation that ends every turn without output is resumed in a fresh
// session: history replayed into a transcript, the client's id kept, its
// prompt sent again behind the transcript.
func TestAutoResumeStuckConversation(t *testing.T) {
	f := &fakeKernels{freshIDs: true, emptySessions: map[string]bool{"s1": true}}
	c := runWith(t, f, func(s *Supervisor) { s.TurnGuard = true; s.AutoResume = true })
	openSession(c) // the client knows the session as s1
	c.send(prompt(3, "what next?"))
	r, notes := c.response(3)
	if r["result"] == nil {
		t.Fatalf("resumed turn: %v", r)
	}
	text := fmt.Sprint(notes)
	if !strings.Contains(text, "Continuing in a fresh session") || !strings.Contains(text, "hi") {
		t.Fatalf("notes = %v", notes)
	}
	for _, n := range notes {
		if sid := n["params"].(map[string]any)["sessionId"]; sid != "s1" {
			t.Fatalf("update for %v, want the client's id s1: %v", sid, n)
		}
	}
	// One kernel loads the stuck session for its history; a clean one runs the fresh session.
	if got := f.methods(1); fmt.Sprint(got) != "[initialize session/load]" {
		t.Fatalf("history kernel got %v", got)
	}
	if p := f.message(1, "session/load")["params"].(map[string]any); p["sessionId"] != "s1" || p["cwd"] != "/w" {
		t.Fatalf("history load: %v", p)
	}
	// (the fake's load reports mode "default"; its session/new reports none, so the mode is carried)
	if got := f.methods(2); fmt.Sprint(got) != "[initialize session/new session/set_mode session/prompt]" {
		t.Fatalf("clean kernel got %v", got)
	}
	if p := f.message(2, "session/new")["params"].(map[string]any); p["cwd"] != "/w" {
		t.Fatalf("fresh session params: %v", p)
	}
	pr := f.message(2, "session/prompt")
	blocks := promptOf(pr)
	if pr["params"].(map[string]any)["sessionId"] != "s2" || len(blocks) != 2 {
		t.Fatalf("resumed prompt: %v", pr)
	}
	seed := blocks[0].(map[string]any)["text"].(string)
	if !strings.Contains(seed, "<transcript>") || !strings.Contains(seed, "Assistant: replayed history") {
		t.Fatalf("transcript: %q", seed)
	}
	if blocks[1].(map[string]any)["text"] != "what next?" {
		t.Fatalf("original prompt not sent again: %v", blocks[1])
	}
	// The client's id now names the fresh session.
	c.send(prompt(4, "and then?"))
	if r, _ := c.response(4); r["result"] == nil {
		t.Fatalf("next prompt: %v", r)
	}
	var last map[string]any
	for _, m := range f.received[len(f.received)-1] {
		if m["method"] == "session/prompt" {
			last = m
		}
	}
	if last["params"].(map[string]any)["sessionId"] != "s2" || promptText(last) != "and then?" {
		t.Fatalf("next prompt went to %v", last)
	}
}

// Resumed once per prompt: a fresh session that is stuck too fails as before.
func TestAutoResumeOnlyOnce(t *testing.T) {
	f := &fakeKernels{freshIDs: true, alwaysEmpty: true}
	c := runWith(t, f, func(s *Supervisor) { s.TurnGuard = true; s.AutoResume = true })
	openSession(c)
	c.send(prompt(3, "hello"))
	r, _ := c.response(3)
	e, _ := r["error"].(map[string]any)
	if e == nil || !strings.Contains(e["message"].(string), "turn ended without any output") {
		t.Fatalf("got %v", r)
	}
	if started, _ := f.counts(); started != 3 {
		t.Fatalf("started %d kernels, want 3 (one resume: history + clean)", started)
	}
}

// A turn silent from the start with no tool running is stuck: resumed too.
func TestAutoResumeSilentTurn(t *testing.T) {
	f := &fakeKernels{freshIDs: true}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard = true
		s.AutoResume = true
		s.TurnTimeout = 100 * time.Millisecond
	})
	openSession(c)
	c.send(prompt(3, "hang"))
	r, _ := c.response(3)
	if r["result"] == nil {
		t.Fatalf("silent turn not resumed: %v", r)
	}
	if blocks := promptOf(f.message(2, "session/prompt")); len(blocks) != 2 || blocks[1].(map[string]any)["text"] != "hang" {
		t.Fatalf("resumed prompt: %v", blocks)
	}
}

// No resume when a recorded quota error explains the empty turn, or when disabled.
func TestAutoResumeNotForQuotaOrWhenOff(t *testing.T) {
	for _, tc := range []struct {
		name  string
		on    bool
		quota string
	}{{"quota", true, "Usage Limit Reached\n\nYou have reached your current quota for this period."}, {"off", false, ""}} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeKernels{freshIDs: true, emptySessions: map[string]bool{"s1": true}}
			c := runWith(t, f, func(s *Supervisor) {
				s.TurnGuard = true
				s.AutoResume = tc.on
				s.QuotaError = func(string) string { return tc.quota }
			})
			openSession(c)
			c.send(prompt(3, "hello"))
			if r, _ := c.response(3); r["error"] == nil {
				t.Fatalf("got %v", r)
			}
			if started, _ := f.counts(); started != 1 {
				t.Fatalf("started %d kernels, want no resume", started)
			}
		})
	}
}

func TestTranscriptKeepsFirstAndLatest(t *testing.T) {
	var hist []*acp.Envelope
	add := func(kind, text string) {
		line, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
			"sessionId": "s1", "update": map[string]any{"sessionUpdate": kind, "title": text, "content": map[string]any{"type": "text", "text": text}}}})
		env, _ := acp.Parse(line)
		hist = append(hist, env)
	}
	add("user_message_chunk", "make a reel")
	for i := range 400 {
		add("agent_message_chunk", fmt.Sprintf("reply %d ", i)+strings.Repeat("x", 1000))
		add("tool_call", fmt.Sprintf("render %d", i))
		add("user_message_chunk", fmt.Sprintf("next %d", i))
	}
	got := transcript(hist, "")
	if !strings.HasPrefix(got, "User: make a reel\n[… earlier part of the conversation omitted …]") {
		t.Fatalf("start: %q", got[:120])
	}
	if !strings.HasSuffix(got, "User: next 399") || len(got) > resumeBudget+10_000 {
		t.Fatalf("end/size: %d %q", len(got), got[len(got)-60:])
	}
	if !strings.Contains(got, "Tool: render 399") {
		t.Fatal("tool titles missing")
	}
}

// A one-off empty turn is sent again in the same session; no restart, no move.
func TestAutoResumeRetriesOneOffEmptyTurnInPlace(t *testing.T) {
	f := &fakeKernels{freshIDs: true, emptyPrompts: 1}
	c := runWith(t, f, func(s *Supervisor) { s.TurnGuard = true; s.AutoResume = true })
	openSession(c)
	c.send(prompt(3, "hello"))
	r, notes := c.response(3)
	if r["result"] == nil || strings.Contains(fmt.Sprint(notes), "fresh session") {
		t.Fatalf("got %v %v", r, notes)
	}
	if started, _ := f.counts(); started != 1 {
		t.Fatalf("started %d kernels, want 1", started)
	}
	if got := f.methods(0); fmt.Sprint(got) != "[initialize session/new session/prompt session/prompt]" {
		t.Fatalf("kernel got %v", got)
	}
}

// A lazily created (placeholder) session: the placeholder keeps working and
// its persisted mapping names the fresh session.
func TestAutoResumePlaceholder(t *testing.T) {
	f := &fakeKernels{freshIDs: true, emptySessions: map[string]bool{"s1": true}}
	store := &memStore{m: map[string]string{}}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard, s.AutoResume = true, true
		s.Cache, s.Sessions = warmCache(), store
	})
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	c.response(1)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	r, _ := c.response(2)
	ph := placeholderOf(t, r)
	c.send(`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"` + ph + `","prompt":[{"type":"text","text":"go"}]}}`)
	r, notes := c.response(3)
	if r["result"] == nil {
		t.Fatalf("resumed turn: %v", r)
	}
	for _, n := range notes {
		if n["params"].(map[string]any)["sessionId"] != ph {
			t.Fatalf("update not under the placeholder: %v", n)
		}
	}
	if real, _ := store.Lookup(ph); real != "s2" {
		t.Fatalf("placeholder maps to %q, want s2", real)
	}
}

// A cancel that arrives while the turn waits to be resumed is answered, and
// the stuck session stays the client's.
func TestAutoResumeCancelKeepsSession(t *testing.T) {
	f := &fakeKernels{freshIDs: true, emptySessions: map[string]bool{"s1": true}, startDelay: 150 * time.Millisecond}
	c := runWith(t, f, func(s *Supervisor) { s.TurnGuard, s.AutoResume = true, true })
	openSession(c)
	c.send(prompt(3, "hello"))
	time.Sleep(60 * time.Millisecond) // the retry came back empty; the restart is under way
	c.send(cancelLine("s1"))
	r, _ := c.response(3)
	if r["result"] == nil || r["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("got %v", r)
	}
	// The next prompt still goes to s1 (loaded in the kernel), not to a fresh session.
	f.mu.Lock()
	f.emptySessions = nil
	f.mu.Unlock()
	c.send(prompt(4, "again"))
	if r, _ := c.response(4); r["result"] == nil {
		t.Fatalf("next prompt: %v", r)
	}
	last := f.received[len(f.received)-1]
	var loads, prompts []string
	for _, m := range last {
		if m["method"] == "session/load" {
			loads = append(loads, m["params"].(map[string]any)["sessionId"].(string))
		}
		if m["method"] == "session/prompt" {
			prompts = append(prompts, m["params"].(map[string]any)["sessionId"].(string))
		}
	}
	if fmt.Sprint(prompts) != "[s1]" || len(loads) == 0 || loads[len(loads)-1] != "s1" {
		t.Fatalf("loads %v prompts %v", loads, prompts)
	}
}

// When the fresh session can't be created, the stuck session stays the
// client's (and loaded), and the client gets the error.
func TestAutoResumeFailureKeepsSession(t *testing.T) {
	f := &fakeKernels{freshIDs: true, emptySessions: map[string]bool{"s1": true}, newFailAfter: 1}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard, s.AutoResume = true, true
		s.IdleTimeout = 100 * time.Millisecond
	})
	openSession(c)
	c.send(prompt(3, "hello"))
	r, _ := c.response(3)
	e, _ := r["error"].(map[string]any)
	if e == nil || !strings.Contains(e["message"].(string), "resuming it in a fresh session failed") {
		t.Fatalf("got %v", r)
	}
	f.mu.Lock()
	f.emptySessions = nil
	f.mu.Unlock()
	// The restore must still load s1: it is still the client's session.
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 3 })
	c.send(prompt(4, "again"))
	if r, _ := c.response(4); r["result"] == nil {
		t.Fatalf("next prompt: %v", r)
	}
	if got := f.methods(3); fmt.Sprint(got) != "[initialize session/load session/prompt]" {
		t.Fatalf("restored kernel got %v", got)
	}
	if p := f.message(3, "session/load")["params"].(map[string]any); p["sessionId"] != "s1" {
		t.Fatalf("restore loaded %v", p)
	}
}

// Two sessions stuck at once: one restart resumes both; neither gets an error.
func TestAutoResumeTwoSessionsOneRestart(t *testing.T) {
	f := &fakeKernels{freshIDs: true}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard, s.AutoResume = true, true
		s.TurnTimeout = 100 * time.Millisecond
	})
	openSession(c) // s1
	c.send(`{"jsonrpc":"2.0","id":5,"method":"session/new","params":{"cwd":"/w2"}}`)
	c.response(5) // s2
	c.send(prompt(3, "hang"))
	c.send(`{"jsonrpc":"2.0","id":6,"method":"session/prompt","params":{"sessionId":"s2","prompt":[{"type":"text","text":"hang"}]}}`)
	got := map[float64]map[string]any{}
	for len(got) < 2 {
		m := c.next()
		if id, ok := m["id"].(float64); ok {
			got[id] = m
		}
	}
	for id, r := range got {
		if r["result"] == nil {
			t.Fatalf("turn %v: %v", id, r)
		}
	}
	if started, _ := f.counts(); started != 3 {
		t.Fatalf("started %d kernels, want 3 (one resume for both: history + clean)", started)
	}
}

func TestHideTranscriptOnReplay(t *testing.T) {
	line := []byte(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s2","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"` + resumeMarker + ` The earlier session…"}}}}`)
	if out := string(hideTranscript(line)); !strings.Contains(out, "transcript of it that was sent here is hidden") || strings.Contains(out, "earlier session…") {
		t.Fatalf("got %s", out)
	}
	agent := []byte(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s2","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + resumeMarker + `"}}}}`)
	if string(hideTranscript(agent)) != string(agent) {
		t.Fatal("only user messages are hidden")
	}
}

func TestTranscriptDropsResentPromptAndClipsSafely(t *testing.T) {
	var hist []*acp.Envelope
	add := func(kind, text string) {
		line, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
			"sessionId": "s1", "update": map[string]any{"sessionUpdate": kind, "content": map[string]any{"type": "text", "text": text}}}})
		env, _ := acp.Parse(line)
		hist = append(hist, env)
	}
	add("user_message_chunk", "make a reel")
	add("agent_message_chunk", strings.Repeat("ö", 4000)) // 8000 bytes, cut at 6000
	add("user_message_chunk", "nvm just continue.")
	got := transcript(hist, "nvm just continue.")
	if strings.Contains(got, "nvm just continue") {
		t.Fatalf("resent prompt kept: %q", got)
	}
	if !utf8.ValidString(got) {
		t.Fatal("clip split a character")
	}
}

// In a stuck conversation the first prompt ends empty and the retry hangs:
// the retry is given up on after resumeRetryTimeout, not TurnTimeout.
func TestAutoResumeHangingRetry(t *testing.T) {
	old := resumeRetryTimeout
	resumeRetryTimeout = 150 * time.Millisecond
	defer func() { resumeRetryTimeout = old }()
	f := &fakeKernels{freshIDs: true, stuckSessions: map[string]bool{"s1": true}}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard, s.AutoResume = true, true
		s.TurnTimeout = time.Minute
	})
	openSession(c)
	start := time.Now()
	c.send(prompt(3, "hello"))
	r, notes := c.response(3)
	if r["result"] == nil || !strings.Contains(fmt.Sprint(notes), "fresh session") {
		t.Fatalf("got %v %v", r, notes)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("resumed after %s: waited for the turn timeout", took)
	}
}

// A cancel answered during the history load, followed by that load failing,
// must not answer the prompt a second time.
func TestAutoResumeCancelThenErrorAnswersOnce(t *testing.T) {
	f := &fakeKernels{freshIDs: true, emptySessions: map[string]bool{"s1": true}, loadDelay: 800 * time.Millisecond}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard, s.AutoResume = true, true
		s.RestoreTimeout = 400 * time.Millisecond
	})
	openSession(c)
	c.send(prompt(3, "hello"))
	time.Sleep(150 * time.Millisecond) // empty, retried, empty again: the history load is under way
	c.send(cancelLine("s1"))
	r, _ := c.response(3)
	if r["result"] == nil || r["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("got %v", r)
	}
	deadline := time.After(1500 * time.Millisecond)
	for {
		select {
		case line, ok := <-c.out:
			if !ok {
				return
			}
			if strings.Contains(line, `"id":3`) {
				t.Fatalf("prompt answered twice: %s", line)
			}
		case <-deadline:
			return
		}
	}
}

// The user cancels a hung turn and sends a new message: the kernel never
// acknowledges the cancel, so the held message is resumed in a fresh session
// instead of going to the hung kernel.
func TestAutoResumeHeldPromptAfterUnacknowledgedCancel(t *testing.T) {
	old := drainTimeout
	drainTimeout = 200 * time.Millisecond
	defer func() { drainTimeout = old }()
	f := &fakeKernels{freshIDs: true}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard, s.AutoResume = true, true
		s.TurnTimeout = time.Minute
	})
	openSession(c)
	c.send(prompt(3, "hang"))
	time.Sleep(50 * time.Millisecond)
	c.send(cancelLine("s1"))
	if r, _ := c.response(3); r["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("cancel: %v", r)
	}
	start := time.Now()
	c.send(prompt(4, "still there?"))
	r, notes := c.response(4)
	if r["result"] == nil || !strings.Contains(fmt.Sprint(notes), "fresh session") {
		t.Fatalf("got %v %v", r, notes)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("resumed after %s", took)
	}
	// The held message went to the fresh session, not the hung one.
	pr := f.message(2, "session/prompt")
	if blocks := promptOf(pr); pr["params"].(map[string]any)["sessionId"] != "s2" || blocks[len(blocks)-1].(map[string]any)["text"] != "still there?" {
		t.Fatalf("resumed prompt: %v", pr)
	}
	for _, m := range f.received[0] {
		if m["method"] == "session/prompt" && promptText(m) == "still there?" {
			t.Fatal("held message was sent to the hung kernel")
		}
	}
}

// A turn completely silent from the start counts as stuck after
// resumeSilentTimeout, not TurnTimeout.
func TestAutoResumeSilentFromStartIsQuick(t *testing.T) {
	old := resumeSilentTimeout
	resumeSilentTimeout = 150 * time.Millisecond
	defer func() { resumeSilentTimeout = old }()
	f := &fakeKernels{freshIDs: true}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard, s.AutoResume = true, true
		s.TurnTimeout = time.Minute
	})
	openSession(c)
	start := time.Now()
	c.send(prompt(3, "hang"))
	r, _ := c.response(3)
	if r["result"] == nil {
		t.Fatalf("got %v", r)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("resumed after %s: waited for the turn timeout", took)
	}
}

// Without AutoResume a silent turn still waits the full TurnTimeout.
func TestSilentTurnWithoutAutoResumeWaitsTurnTimeout(t *testing.T) {
	old := resumeSilentTimeout
	resumeSilentTimeout = 50 * time.Millisecond
	defer func() { resumeSilentTimeout = old }()
	f := &fakeKernels{}
	c := runWith(t, f, func(s *Supervisor) { s.TurnTimeout = 400 * time.Millisecond })
	openSession(c)
	start := time.Now()
	c.send(prompt(3, "hang"))
	r, _ := c.response(3)
	if r["error"] == nil || time.Since(start) < 400*time.Millisecond {
		t.Fatalf("got %v after %s", r, time.Since(start))
	}
}

// The kernel restores a conversation's mode and config on load, so the client
// never set them again and the muzzle never saw them: the fresh session gets
// them from the stuck session's load result (live, it came up asking
// permission for every command while the client still showed "yolo").
func TestAutoResumeCarriesModeAndConfig(t *testing.T) {
	f := &fakeKernels{freshIDs: true, emptySessions: map[string]bool{"s1": true}, loadResult: map[string]any{
		"modes":         map[string]any{"currentModeId": "yolo"},
		"configOptions": []any{map[string]any{"id": "model", "currentValue": "m"}, map[string]any{"id": "thinking_level", "currentValue": "high"}},
	}}
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard, s.AutoResume = true, true
		s.IdleTimeout = 150 * time.Millisecond
	})
	openSession(c)
	c.send(prompt(3, "go on"))
	if r, _ := c.response(3); r["result"] == nil {
		t.Fatalf("resumed turn: %v", r)
	}
	want := "[initialize session/new session/set_mode session/set_config_option session/prompt]"
	if got := f.methods(2); fmt.Sprint(got) != want {
		t.Fatalf("clean kernel got %v, want %v", got, want)
	}
	if p := f.message(2, "session/set_mode")["params"].(map[string]any); p["modeId"] != "yolo" || p["sessionId"] != "s2" {
		t.Fatalf("set_mode: %v", p)
	}
	if p := f.message(2, "session/set_config_option")["params"].(map[string]any); p["configId"] != "thinking_level" || p["value"] != "high" {
		t.Fatalf("set_config_option: %v", p)
	}
	// Later restores replay them too.
	waitFor(t, func() bool { _, stopped := f.counts(); return stopped == 3 })
	c.send(prompt(4, "and then?"))
	c.response(4)
	if got := f.methods(3); fmt.Sprint(got) != "[initialize session/load session/set_mode session/set_config_option session/prompt]" {
		t.Fatalf("restored kernel got %v", got)
	}
}
