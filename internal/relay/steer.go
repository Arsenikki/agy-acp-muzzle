package relay

import (
	"encoding/json"
	"time"

	"github.com/Arsenikki/agy-acp-muzzle/internal/acp"
)

// Safe-point steering. The kernel can't take a message mid-turn, so a client
// steering an ACP agent (Paseo's fallback for providers without native
// steering) cancels the turn and sends the new prompt right after. Forwarded
// at once, that cancel kills whatever runs, a shell command or a file edit
// halfway through. With SteerGrace set, a cancel that interrupts a running
// turn is answered at once (see cancel.go) but held back from the kernel:
//
//   - A prompt for the session within SteerGrace makes it a steer: the prompt
//     is held, the kernel's output of the old turn reaches the client again,
//     and the cancel goes to the kernel only once no tool call is running (or
//     after SteerWait). If the old turn ends by itself first, the prompt just
//     goes next.
//   - No prompt within SteerGrace makes it a stop: the cancel goes to the
//     kernel and what the kernel sent meanwhile is dropped, as for any
//     cancelled turn.
//   - Another cancel while steering stops: the held prompt is answered as
//     cancelled and the cancel goes to the kernel at once.

// steerTick is how often pending cancels are checked.
const steerTick = 50 * time.Millisecond

// steer is a cancel held back from the kernel for one kernel session.
type steer struct {
	since    time.Time // the client's cancel
	steerAt  time.Time // the steering prompt; zero while it may still be a stop
	buffered [][]byte  // kernel output held during the grace window
}

func (st *steer) steering() bool { return !st.steerAt.IsZero() }

// deferCancel starts holding a cancel for session.
func (s *Supervisor) deferCancel(session string) {
	s.steers[session] = &steer{since: time.Now()}
	s.Log.Debug("cancel held: a prompt now would steer", "session", session)
}

// steerLine holds kernel output of a session whose cancel may still turn out
// to be a stop. It reports whether it did.
func (s *Supervisor) steerLine(env *acp.Envelope, line []byte) bool {
	st, ok := s.steers[sessionIDOf(env.Params)]
	if !ok || st.steering() {
		return false
	}
	st.buffered = append(st.buffered, line)
	return true
}

// startSteer turns a held cancel into a steer: what the kernel sent meanwhile
// reaches the client now.
func (s *Supervisor) startSteer(session string, st *steer) {
	if st.steering() {
		return
	}
	st.steerAt = time.Now()
	s.Log.Info("steering: the turn goes on until no tool call runs", "session", session)
	buffered := st.buffered
	st.buffered = nil
	for _, line := range buffered {
		if err := s.relayKernel(line); err != nil {
			s.Log.Debug("relay held kernel output", "err", err)
		}
	}
}

// checkSteers forwards held cancels that are due: stops after SteerGrace,
// steers at the next safe point or after SteerWait. It reports whether it
// forwarded any.
func (s *Supervisor) checkSteers(now time.Time) bool {
	fired := false
	for session, st := range s.steers {
		switch {
		case !st.steering() && now.Sub(st.since) >= s.SteerGrace:
			s.Log.Debug("no prompt followed the cancel: stopping the turn", "session", session)
		case st.steering() && !s.toolRunning(session):
			s.Log.Info("steering: safe point reached, cancelling the turn", "session", session, "waited", now.Sub(st.steerAt).Round(time.Millisecond))
		case st.steering() && now.Sub(st.steerAt) >= s.SteerWait:
			s.Log.Warn("steering: a tool call still runs, cancelling the turn anyway", "session", session, "waited", s.SteerWait)
		default:
			continue
		}
		s.releaseCancel(session)
		fired = true
	}
	return fired
}

// releaseCancel forwards a held cancel to the kernel and drains the session
// like any cancelled turn: output held back meanwhile is dropped (requests
// declined), and held prompts go once the kernel has ended the turn.
func (s *Supervisor) releaseCancel(session string) {
	st, ok := s.steers[session]
	if !ok {
		return
	}
	delete(s.steers, session)
	s.draining[session] = time.Now()
	for _, line := range st.buffered {
		if env, err := acp.Parse(line); err == nil {
			s.drainingLine(env)
		}
	}
	cancel, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "session/cancel", "params": map[string]string{"sessionId": session}})
	_ = s.toKernel(cancel)
}

// toolRunning reports whether a tool call of the session's turn is still open.
func (s *Supervisor) toolRunning(session string) bool {
	for _, t := range s.turns {
		if t.session == session && len(t.openTools) > 0 {
			return true
		}
	}
	return false
}
