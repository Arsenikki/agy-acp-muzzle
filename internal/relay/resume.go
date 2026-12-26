package relay

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Arsenikki/agy-acp-muzzle/internal/acp"
)

// Auto-resume. A kernel conversation can get stuck for good: measured on a
// conversation of ~500 steps with hundreds of viewed images (its model input
// near the 256k-token mark), turns first stopped ending after the answer, then
// every prompt ended at once with no output, on every model, while a fresh
// session on the same account answered normally. Loading the stuck
// conversation still works. With AutoResume, a turn that ends without any
// output (or goes silent from the start with no tool running), and no
// recorded quota error explains it, is resumed once in a fresh kernel
// session: the stuck conversation's history is replayed and condensed into a
// text transcript, the client's session id is pointed at the new session, and
// the client's prompt is sent again behind the transcript. The client's
// request stays open throughout and sees a notice.

// resumeBudget bounds the transcript (characters): the first user message and
// as many of the latest entries as fit.
const resumeBudget = 150_000

const resumePreamble = `[Context from agy-acp-muzzle] The earlier session of this conversation stopped responding ` +
	`(most likely it outgrew the model's context), so this is a fresh session. Below is a transcript of the earlier ` +
	`conversation: the user's messages, your replies, and the tools you ran (by title; their outputs, images and ` +
	`attachments are not included, so re-check files or state when it matters). Continue from where it left off and ` +
	`answer the user's latest message, which follows the transcript.`

const resumeNotice = "\n\n[agy-acp-muzzle: this conversation stopped responding, probably because it outgrew the " +
	"model's context. Continuing in a fresh session with a transcript of the earlier one (earlier tool outputs and " +
	"images are not carried over).]\n\n"

// canResume reports whether a stuck turn may be resumed in a fresh session.
func (s *Supervisor) canResume(t *turn) bool {
	return s.AutoResume && !t.resumed && len(t.prompt) > 0 && s.sessions[t.session] != nil
}

// queueResume hands a stuck turn to the main loop, which resumes it (it
// restarts the kernel and blocks, so not from inside relay or the watchdog).
func (s *Supervisor) queueResume(t *turn) {
	s.Log.Warn("conversation stuck; resuming it in a fresh session", "session", t.session)
	s.inflightClient[t.client] = "session/prompt"
	s.resumes = append(s.resumes, t)
}

// runResumes resumes the queued turns.
func (s *Supervisor) runResumes() {
	for len(s.resumes) > 0 {
		t := s.resumes[0]
		s.resumes = s.resumes[1:]
		if err := s.resume(t); err != nil {
			s.Log.Error("resuming in a fresh session failed", "session", t.session, "err", err)
			delete(s.inflightClient, t.client)
			_ = s.replyError(json.RawMessage(t.client), CodeTurnFailed,
				"agy-acp-muzzle: the conversation stopped responding, and resuming it in a fresh session failed: "+err.Error())
		}
	}
}

func (s *Supervisor) resume(t *turn) error {
	old := t.session
	rec := s.sessions[old]
	if rec == nil {
		return errors.New("unknown session")
	}
	clientSID := old
	if ph, ok := s.realToLazy[old]; ok {
		clientSID = ph
	}
	s.trigger = &trigger{id: json.RawMessage(t.client), method: "session/prompt", session: clientSID}
	defer func() { s.trigger = nil }()
	s.notify(clientSID, resumeNotice)

	// A fresh kernel without the stuck session: its turn may still hang there.
	// Other requests in flight on this connection can't survive the restart.
	for id, method := range s.inflightClient {
		if id != t.client {
			_ = s.replyError(json.RawMessage(id), acp.CodeInternalError, "agy-acp-muzzle: kernel restarted during "+method)
		}
	}
	delete(s.sessions, old)
	s.order = without(s.order, old)
	s.stopKernel("conversation stuck; resuming in a fresh session")
	if err := s.startKernel(true); err != nil {
		return fmt.Errorf("restarting the kernel: %w", err)
	}
	if s.trigger.isCancelled() {
		return nil // the client cancelled; it has its answer
	}

	// The stuck conversation still loads: capture its history replay.
	var history []*acp.Envelope
	load, err := s.sessionRequest("session/load", rec.params, old)
	if err != nil {
		return err
	}
	if _, err := s.callWith(load, false, func(env *acp.Envelope) {
		if env.Method == "session/update" && sessionIDOf(env.Params) == old {
			history = append(history, env)
		}
	}); err != nil {
		return fmt.Errorf("loading the stuck conversation: %w", err)
	}

	// A fresh session with the same parameters and settings.
	newReq, err := s.sessionRequest("session/new", rec.params, "")
	if err != nil {
		return err
	}
	res, err := s.call(newReq, false)
	if err != nil {
		return fmt.Errorf("creating a fresh session: %w", err)
	}
	var r struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(res, &r)
	if r.SessionID == "" {
		return errors.New("the kernel returned no session id")
	}
	fresh := &sessionRec{params: rec.params, configOptions: extractConfigOptions(res)}
	for _, setting := range rec.settings {
		mapped := withSessionID(setting, r.SessionID)
		if _, err := s.call(mapped, false); err != nil {
			s.Log.Warn("setting not applied to the fresh session", "err", err)
			continue
		}
		fresh.settings = append(fresh.settings, mapped)
	}
	fresh.configOptions = rec.configOptions
	s.sessions[r.SessionID] = fresh
	s.order = append(s.order, r.SessionID)

	// The client keeps its session id; it now names the fresh session.
	delete(s.realToLazy, old)
	if clientSID != r.SessionID {
		s.realToLazy[r.SessionID] = clientSID
		if ls := s.lazy[clientSID]; ls != nil {
			ls.real = r.SessionID
		} else {
			s.lazy[clientSID] = &lazySession{real: r.SessionID}
		}
		if s.Sessions != nil {
			s.Sessions.Store(clientSID, r.SessionID)
		}
	}
	s.syncLive()
	if s.trigger.isCancelled() {
		return nil
	}

	// The client's prompt again, behind the transcript, as a continuation of its request.
	var blocks []json.RawMessage
	_ = json.Unmarshal(t.prompt, &blocks)
	seed, _ := json.Marshal(map[string]string{"type": "text", "text": resumePreamble + "\n\n<transcript>\n" + transcript(history) + "\n</transcript>"})
	prompt := append([]json.RawMessage{seed}, blocks...)
	s.seq++
	id, _ := json.Marshal(fmt.Sprintf("%s%d", contIDPrefix, s.seq))
	req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "method": "session/prompt",
		"params": map[string]any{"sessionId": r.SessionID, "prompt": prompt}})
	s.turns[string(id)] = &turn{session: r.SessionID, client: t.client, prompt: t.prompt, resumed: true, openTools: map[string]string{}}
	s.inflightClient[t.client] = "session/prompt"
	s.lastKernelOutput = time.Now()
	s.Log.Info("resumed in a fresh session", "old", old, "session", r.SessionID, "historyUpdates", len(history))
	return s.toKernel(req)
}

// sessionRequest builds a session/new|load request from recorded params.
func (s *Supervisor) sessionRequest(method string, params json.RawMessage, sid string) ([]byte, error) {
	var p map[string]json.RawMessage
	if json.Unmarshal(params, &p) != nil || p == nil {
		p = map[string]json.RawMessage{}
	}
	delete(p, "sessionId")
	if sid != "" {
		p["sessionId"], _ = json.Marshal(sid)
	}
	return json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 0, "method": method, "params": p})
}

// notify sends an agent message chunk to the client.
func (s *Supervisor) notify(clientSID, text string) {
	line, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
		"sessionId": clientSID,
		"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]string{"type": "text", "text": text}},
	}})
	_ = s.toClient.WriteLine(line)
}

func without(list []string, v string) []string {
	out := list[:0:0]
	for _, x := range list {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}

// transcript condenses a history replay into "User:" / "Assistant:" / "Tool:"
// entries: the first user message, then the latest entries within resumeBudget.
func transcript(history []*acp.Envelope) string {
	type entry struct{ role, text string }
	var entries []entry
	add := func(role, text string) {
		if text == "" {
			return
		}
		if n := len(entries); n > 0 && entries[n-1].role == role && role != "Tool" {
			entries[n-1].text += text
			return
		}
		entries = append(entries, entry{role, text})
	}
	for _, env := range history {
		var p struct {
			Update struct {
				Kind    string `json:"sessionUpdate"`
				Title   string `json:"title"`
				Content struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"update"`
		}
		if json.Unmarshal(env.Params, &p) != nil {
			continue
		}
		u := p.Update
		switch u.Kind {
		case "user_message_chunk":
			if u.Content.Type != "" && u.Content.Type != "text" {
				add("User", "["+u.Content.Type+"]")
			} else {
				add("User", u.Content.Text)
			}
		case "agent_message_chunk":
			add("Assistant", u.Content.Text)
		case "tool_call":
			add("Tool", u.Title)
		}
	}
	clip := func(s string, n int) string {
		s = strings.TrimSpace(s)
		if len(s) > n {
			return s[:n] + " […]"
		}
		return s
	}
	format := func(e entry) string { return e.role + ": " + clip(e.text, 6000) }
	if len(entries) == 0 {
		return "(no earlier messages could be recovered)"
	}
	first := -1
	for i, e := range entries {
		if e.role == "User" {
			first = i
			break
		}
	}
	var tail []string
	used := 0
	start := len(entries)
	for i := len(entries) - 1; i > first; i-- {
		line := format(entries[i])
		if used+len(line) > resumeBudget {
			break
		}
		used += len(line) + 1
		tail = append(tail, line)
		start = i
	}
	var b strings.Builder
	if first >= 0 {
		b.WriteString(format(entries[first]) + "\n")
	}
	if start > first+1 {
		b.WriteString("[… earlier part of the conversation omitted …]\n")
	}
	for i := len(tail) - 1; i >= 0; i-- {
		b.WriteString(tail[i] + "\n")
	}
	return strings.TrimRight(b.String(), "\n")
}
