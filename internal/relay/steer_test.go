package relay

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func runSteer(t *testing.T, f *fakeKernels, wait time.Duration) *testClient {
	t.Helper()
	c := runWith(t, f, func(s *Supervisor) {
		s.TurnGuard = true
		s.SteerGrace = 200 * time.Millisecond
		s.SteerWait = wait
	})
	openSession(c)
	return c
}

// startTool starts a "tool" turn and waits until the client saw its tool call.
func startTool(c *testClient) {
	c.t.Helper()
	c.send(prompt(3, "tool"))
	for {
		m := c.next()
		if b, _ := json.Marshal(m); strings.Contains(string(b), `"tool_call"`) {
			return
		}
	}
}

func cancelled(t *testing.T, r map[string]any) {
	t.Helper()
	if res, _ := r["result"].(map[string]any); res["stopReason"] != "cancelled" {
		t.Fatalf("want cancelled, got %v", r)
	}
}

func joined(notes []map[string]any) string {
	var b strings.Builder
	for _, n := range notes {
		j, _ := json.Marshal(n)
		b.Write(j)
	}
	return b.String()
}

func TestSteerWaitsForRunningTool(t *testing.T) {
	f := &fakeKernels{toolDuration: 600 * time.Millisecond}
	c := runSteer(t, f, 5*time.Second)
	startTool(c)
	c.send(cancelLine("s1"))
	r, _ := c.response(3)
	cancelled(t, r) // answered at once, as without steering
	c.send(prompt(4, "hello"))
	r, notes := c.response(4)
	if r["result"] == nil {
		t.Fatalf("steering prompt: %v", r)
	}
	if got := f.eventLog(); got != "[tool-done cancel]" {
		t.Fatalf("kernel events %s, want the cancel after the tool finished", got)
	}
	out := joined(notes)
	if !strings.Contains(out, `"completed"`) {
		t.Fatalf("client didn't see the tool finish: %s", out)
	}
	if strings.Contains(out, "late chunk") {
		t.Fatalf("output after the kernel's cancel reached the client: %s", out)
	}
	if got := strings.Join(f.methods(0), " "); !strings.HasSuffix(got, "session/cancel session/prompt") {
		t.Fatalf("kernel saw %s", got)
	}
}

func TestStopForwardsCancelAfterGrace(t *testing.T) {
	f := &fakeKernels{} // the tool never finishes
	c := runSteer(t, f, 5*time.Second)
	startTool(c)
	start := time.Now()
	c.send(cancelLine("s1"))
	r, _ := c.response(3)
	cancelled(t, r)
	waitFor(t, func() bool { return f.eventLog() == "[cancel]" })
	if took := time.Since(start); took < 200*time.Millisecond {
		t.Fatalf("cancel forwarded after %s, before the grace window ended", took)
	}
	c.send(prompt(4, "hello"))
	r, notes := c.response(4)
	if r["result"] == nil {
		t.Fatalf("next prompt: %v", r)
	}
	if out := joined(notes); strings.Contains(out, "late chunk") {
		t.Fatalf("the stopped turn's output reached the client: %s", out)
	}
}

func TestSteerWaitIsCapped(t *testing.T) {
	f := &fakeKernels{} // the tool never finishes
	c := runSteer(t, f, 300*time.Millisecond)
	startTool(c)
	c.send(cancelLine("s1"))
	c.response(3)
	start := time.Now()
	c.send(prompt(4, "hello"))
	if r, _ := c.response(4); r["result"] == nil {
		t.Fatalf("steering prompt: %v", r)
	}
	if took := time.Since(start); took < 300*time.Millisecond {
		t.Fatalf("turn cancelled after %s, before SteerWait", took)
	}
	if got := f.eventLog(); got != "[cancel]" {
		t.Fatalf("kernel events %s", got)
	}
}

func TestSteerTurnEndsByItself(t *testing.T) {
	f := &fakeKernels{toolDuration: 300 * time.Millisecond, toolEndsTurn: true}
	c := runSteer(t, f, 5*time.Second)
	startTool(c)
	c.send(cancelLine("s1"))
	c.response(3)
	c.send(prompt(4, "hello"))
	r, notes := c.response(4)
	if r["result"] == nil {
		t.Fatalf("steering prompt: %v", r)
	}
	if out := joined(notes); !strings.Contains(out, "turn done") {
		t.Fatalf("the old turn's end didn't reach the client: %s", out)
	}
	if got := f.eventLog(); got != "[tool-done]" {
		t.Fatalf("kernel events %s, want no cancel", got)
	}
	select {
	case line := <-c.out:
		t.Fatalf("unexpected output: %s", line)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestSecondCancelStopsSteering(t *testing.T) {
	f := &fakeKernels{} // the tool never finishes
	c := runSteer(t, f, 5*time.Second)
	startTool(c)
	c.send(cancelLine("s1"))
	c.response(3)
	c.send(prompt(4, "hello"))
	c.send(cancelLine("s1"))
	r, _ := c.response(4)
	cancelled(t, r)
	waitFor(t, func() bool { return f.eventLog() == "[cancel]" })
	time.Sleep(500 * time.Millisecond) // the fake ends the turn 300 ms after the cancel
	n := 0
	for _, m := range f.methods(0) {
		if m == "session/prompt" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("kernel got %d prompts; the cancelled steering prompt must not reach it", n)
	}
}
