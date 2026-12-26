package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Arsenikki/agy-acp-muzzle/internal/acp"
)

// Auto-resume. A kernel conversation can get stuck for good: measured on a
// conversation of ~500 steps with hundreds of viewed images (its model input
// near the 256k-token mark), turns first stopped ending after the answer, then
// every prompt ended at once with no output, on every model, while a fresh
// session on the same account answered normally. Loading the stuck
// conversation still works.
//
// With AutoResume, a turn that ends without any output is first sent again in
// the same session (a one-off empty turn then just succeeds); if that is
// empty too, or a turn is silent from the start with no tool running (the
// watchdog already waited TurnTimeout), and no recorded quota error explains
// it, the turn is resumed once in a fresh kernel session: the kernel restarts
// without the stuck session, the stuck conversation's history replay is
// condensed into a text transcript, a fresh session gets the same parameters
// and settings, the client's session id is pointed at it, and the client's
// prompt is sent again behind the transcript. The client's request stays open
// throughout and sees a notice. Until the switch is complete the stuck
// session stays the client's: any failure or cancel puts it back.

// resumeRetryTimeout is how long an empty turn sent again may stay silent
// before the conversation counts as stuck (a healthy retry streams output,
// thoughts included, within seconds).
var resumeRetryTimeout = time.Minute

// resumeSilentTimeout is how long a turn may stay completely silent from the
// start (no text, no thoughts, no tool call) before it counts as stuck; a
// working kernel streams something, thoughts included, well before.
var resumeSilentTimeout = 3 * time.Minute

// resumeBudget bounds the transcript (bytes): the first user message and as
// many of the latest entries as fit.
const resumeBudget = 150_000

// resumeMarker starts the transcript block sent to the fresh session.
const resumeMarker = "[Context from agy-acp-muzzle]"

const resumePreamble = resumeMarker + ` The earlier session of this conversation stopped responding ` +
	`(most likely it outgrew the model's context), so this is a fresh session. Below is a transcript of the earlier ` +
	`conversation: the user's messages, your replies, and the tools you ran (by title; their outputs, images and ` +
	`attachments are not included, so re-check files or state when it matters). Continue from where it left off and ` +
	`answer the user's latest message, which follows the transcript.`

const resumeNotice = "\n\n[agy-acp-muzzle: this conversation stopped responding, probably because it outgrew the " +
	"model's context. Continuing in a fresh session with a transcript of the earlier one (earlier tool outputs and " +
	"images are not carried over).]\n\n"

// resumeHidden replaces the transcript when the fresh session's history is replayed.
const resumeHidden = "[agy-acp-muzzle: this session continues an earlier one that stopped responding; " +
	"the transcript of it that was sent here is hidden]"

// canResume reports whether a stuck turn may be resumed in a fresh session.
func (s *Supervisor) canResume(t *turn) bool {
	return s.AutoResume && !t.resumed && len(t.prompt) > 0 && s.sessions[t.session] != nil
}

// retryTurn sends an empty turn's prompt once more in the same session.
func (s *Supervisor) retryTurn(t *turn) {
	t.retried, t.content = true, false
	t.errText.Reset()
	s.seq++
	id, _ := json.Marshal(fmt.Sprintf("%s%d", contIDPrefix, s.seq))
	req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "method": "session/prompt",
		"params": map[string]any{"sessionId": t.session, "prompt": t.prompt}})
	s.turns[string(id)] = t
	s.lastKernelOutput = time.Now()
	s.Log.Warn("turn ended without any output; sending the prompt again", "session", t.session)
	_ = s.toKernel(req)
}

// queueResume hands a stuck turn to the main loop, which resumes it (that
// restarts the kernel and blocks, so not from inside relay or the watchdog).
func (s *Supervisor) queueResume(t *turn) {
	s.Log.Warn("conversation stuck; resuming it in a fresh session", "session", t.session)
	s.inflightClient[t.client] = "session/prompt"
	s.resumes = append(s.resumes, t)
}

// resumeHeld handles a cancel the kernel never acknowledged: its turn hangs,
// so the prompt held behind it is resumed in a fresh session instead of being
// sent to the hung one. It reports whether it did.
func (s *Supervisor) resumeHeld(session string) bool {
	held := s.held[session]
	if !s.AutoResume || len(held) != 1 || s.sessions[session] == nil {
		return false
	}
	env, err := acp.Parse(held[0])
	if err != nil {
		return false
	}
	s.startTurn(string(env.ID), session, env.Params)
	t := s.turns[string(env.ID)]
	delete(s.turns, string(env.ID))
	if !s.canResume(t) {
		return false
	}
	delete(s.held, session)
	delete(s.draining, session)
	delete(s.steers, session)
	s.Log.Warn("cancelled turn never ended: the kernel hangs", "session", session)
	s.queueResume(t)
	return true
}

// clientSID is the client's id for a kernel session.
func (s *Supervisor) clientSID(real string) string {
	if ph, ok := s.realToLazy[real]; ok {
		return ph
	}
	return real
}

// cancelQueued reports whether a client cancel for the session waits in the backlog.
func (s *Supervisor) cancelQueued(clientSID string) bool {
	for _, line := range s.backlog {
		if env, err := acp.Parse(line); err == nil && env.Method == "session/cancel" && sessionIDOf(env.Params) == clientSID {
			return true
		}
	}
	return false
}

// runResumes resumes all queued turns behind one kernel restart.
func (s *Supervisor) runResumes() {
	var todo []*turn
	for _, t := range s.resumes {
		if s.cancelQueued(s.clientSID(t.session)) {
			delete(s.inflightClient, t.client)
			_ = s.replyCancelled(json.RawMessage(t.client))
			continue
		}
		todo = append(todo, t)
	}
	s.resumes = nil
	if len(todo) == 0 {
		return
	}
	resuming := map[string]bool{}
	recs := map[*turn]*sessionRec{}
	for _, t := range todo {
		resuming[t.client] = true
		recs[t] = s.sessions[t.session]
		s.notify(s.clientSID(t.session), resumeNotice)
	}
	// Other requests in flight on this connection can't survive the restart.
	for id, method := range s.inflightClient {
		if !resuming[id] {
			_ = s.replyError(json.RawMessage(id), acp.CodeInternalError, "agy-acp-muzzle: kernel restarted during "+method)
		}
	}
	// A fresh kernel without the stuck sessions: their turns may still hang there.
	for _, t := range todo {
		delete(s.sessions, t.session)
		s.order = without(s.order, t.session)
	}
	s.stopKernel("conversation stuck; resuming in a fresh session")
	for _, t := range todo {
		s.inflightClient[t.client] = "session/prompt" // reset() forgot them; they are still open
	}
	startErr := s.startKernel(true)
	// The resumed prompts go out only after every switch: their answers would
	// otherwise arrive during a later history load, which drops other output.
	var prompts [][]byte
	for _, t := range todo {
		err := startErr
		if err == nil {
			var req []byte
			if req, err = s.resume(t, recs[t]); req != nil {
				prompts = append(prompts, req)
				continue
			}
		}
		// Not switched: the stuck session stays the client's.
		s.sessions[t.session] = recs[t]
		s.order = append(s.order, t.session)
		if s.k != nil {
			s.restoreSession(t.session, recs[t])
		}
		if _, open := s.inflightClient[t.client]; open && err != nil {
			s.Log.Error("resuming in a fresh session failed", "session", t.session, "err", err)
			delete(s.inflightClient, t.client)
			_ = s.replyError(json.RawMessage(t.client), CodeTurnFailed,
				"agy-acp-muzzle: the conversation stopped responding, and resuming it in a fresh session failed: "+err.Error())
		}
	}
	s.syncLive()
	s.lastKernelOutput = time.Now()
	for _, req := range prompts {
		_ = s.toKernel(req)
	}
}

// resume moves one stuck turn's conversation to a fresh session and returns
// the prompt to send there. A nil prompt means the client's session was not
// switched (a cancel, an error): the caller puts the old one back.
func (s *Supervisor) resume(t *turn, rec *sessionRec) (_ []byte, err error) {
	old := t.session
	clientSID := s.clientSID(old)
	s.trigger = &trigger{id: json.RawMessage(t.client), method: "session/prompt", session: clientSID}
	defer func() {
		// A cancel was answered already (readClient): a later failure is not news to the client.
		if err != nil && s.trigger.isCancelled() {
			delete(s.inflightClient, t.client)
			err = nil
		}
		s.trigger = nil
	}()
	if s.cancelQueued(clientSID) { // read while the kernel restarted
		s.trigger.cancelled = true
		_ = s.replyCancelled(json.RawMessage(t.client))
	}
	if s.trigger.isCancelled() {
		delete(s.inflightClient, t.client)
		return nil, nil // answered as cancelled
	}

	// The stuck conversation still loads: keep its history replay.
	var history []*acp.Envelope
	load, err := s.sessionRequest("session/load", rec.params, old)
	if err != nil {
		return nil, err
	}
	if _, err := s.callWith(load, false, func(env *acp.Envelope) {
		if env.Method == "session/update" && sessionIDOf(env.Params) == old {
			history = append(history, env)
		}
	}); err != nil {
		return nil, fmt.Errorf("loading the stuck conversation: %w", err)
	}

	// A fresh session with the same parameters and settings.
	newReq, err := s.sessionRequest("session/new", rec.params, "")
	if err != nil {
		return nil, err
	}
	res, err := s.call(newReq, false)
	if err != nil {
		return nil, fmt.Errorf("creating a fresh session: %w", err)
	}
	var r struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(res, &r)
	if r.SessionID == "" {
		return nil, errors.New("the kernel returned no session id")
	}
	fresh := &sessionRec{params: rec.params, configOptions: rec.configOptions}
	if opts := extractConfigOptions(res); len(opts) > 0 && len(fresh.configOptions) == 0 {
		fresh.configOptions = opts
	}
	for _, setting := range rec.settings {
		mapped := withSessionID(setting, r.SessionID)
		if _, err := s.call(mapped, false); err != nil {
			s.Log.Warn("setting not applied to the fresh session", "err", err)
			continue
		}
		fresh.settings = append(fresh.settings, mapped)
	}
	if s.trigger.isCancelled() {
		delete(s.inflightClient, t.client)
		return nil, nil
	}

	// Switch: the client keeps its session id; it now names the fresh session.
	s.sessions[r.SessionID] = fresh
	s.order = append(s.order, r.SessionID)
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

	// The client's prompt again, behind the transcript, as a continuation of its request.
	var blocks []json.RawMessage
	_ = json.Unmarshal(t.prompt, &blocks)
	seed, _ := json.Marshal(map[string]string{"type": "text",
		"text": resumePreamble + "\n\n<transcript>\n" + transcript(history, textOfBlocks(blocks)) + "\n</transcript>"})
	prompt := append([]json.RawMessage{seed}, blocks...)
	s.seq++
	id, _ := json.Marshal(fmt.Sprintf("%s%d", contIDPrefix, s.seq))
	req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "method": "session/prompt",
		"params": map[string]any{"sessionId": r.SessionID, "prompt": prompt}})
	s.turns[string(id)] = &turn{session: r.SessionID, client: t.client, prompt: t.prompt, resumed: true, retried: true,
		openTools: map[string]string{}}
	s.inflightClient[t.client] = "session/prompt"
	s.Log.Info("resumed in a fresh session", "old", old, "session", r.SessionID, "historyUpdates", len(history))
	return req, nil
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

// hideTranscript replaces the transcript sent to a fresh session when its
// history is replayed (session/load), so the client does not show it.
func hideTranscript(line []byte) []byte {
	if !bytes.Contains(line, []byte(resumeMarker)) {
		return line
	}
	var msg map[string]any
	if json.Unmarshal(line, &msg) != nil {
		return line
	}
	params, _ := msg["params"].(map[string]any)
	update, _ := params["update"].(map[string]any)
	content, _ := update["content"].(map[string]any)
	text, _ := content["text"].(string)
	if update["sessionUpdate"] != "user_message_chunk" || !strings.HasPrefix(text, resumeMarker) {
		return line
	}
	content["text"] = resumeHidden
	out, err := json.Marshal(msg)
	if err != nil {
		return line
	}
	return out
}

func textOfBlocks(blocks []json.RawMessage) string {
	var parts []string
	for _, b := range blocks {
		var c struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(b, &c) == nil && c.Type == "text" {
			parts = append(parts, c.Text)
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n"))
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

// clip shortens s to at most n bytes without splitting a character.
func clip(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + " […]"
}

// transcript condenses a history replay into "User:" / "Assistant:" / "Tool:"
// entries: the first user message, then the latest entries within
// resumeBudget. Trailing user messages equal to latest (the prompt being
// resumed, which is sent again after the transcript) are left out.
func transcript(history []*acp.Envelope, latest string) string {
	type entry struct{ role, text string }
	var entries []entry
	add := func(role, text string) {
		if text == "" {
			return
		}
		if n := len(entries); n > 0 && entries[n-1].role == role && role != "Tool" {
			sep := ""
			if role == "User" {
				sep = "\n"
			}
			entries[n-1].text += sep + text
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
	for latest != "" && len(entries) > 0 && entries[len(entries)-1].role == "User" &&
		strings.TrimSpace(entries[len(entries)-1].text) == latest {
		entries = entries[:len(entries)-1]
	}
	if len(entries) == 0 {
		return "(no earlier messages could be recovered)"
	}
	format := func(e entry) string { return e.role + ": " + clip(e.text, 6000) }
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
	if start > first+1 || first > 0 {
		b.WriteString("[… earlier part of the conversation omitted …]\n")
	}
	for i := len(tail) - 1; i >= 0; i-- {
		b.WriteString(tail[i] + "\n")
	}
	return strings.TrimRight(b.String(), "\n")
}
