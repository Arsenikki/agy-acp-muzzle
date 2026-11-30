package policy

import (
	"os"
	"path/filepath"

	"github.com/Arsenikki/agy-acp-muzzle/internal/acp"
	"github.com/Arsenikki/agy-acp-muzzle/internal/relay"
)

// Open is the policy for trusted sessions: everything passes, except that
// DisabledTools are added to every session's built-in tool filter (on top of
// whatever the client asks for) and AdditionalDirs (that exist as directories)
// are added to additionalDirectories. Use DisabledTools to take tools away
// from a provider as a whole (e.g. run_workflow), and AdditionalDirs to grant
// file-tool access outside the session's cwd (e.g. sibling repositories).
type Open struct {
	DisabledTools  []string
	AdditionalDirs []string
}

// FromClient filters client -> kernel lines.
func (p *Open) FromClient(line []byte) relay.Decision {
	if len(p.DisabledTools) == 0 && len(p.AdditionalDirs) == 0 {
		return relay.Decision{Forward: line}
	}
	env, err := acp.Parse(line)
	if err != nil || env.Kind() != acp.KindRequest {
		return relay.Decision{Forward: line}
	}
	switch env.Method {
	case methodSessionNew, methodSessionLoad, methodSessionResume:
		return rewrite(line, env, p.rewriteSession)
	}
	return relay.Decision{Forward: line}
}

func (p *Open) rewriteSession(params map[string]any) {
	if len(p.DisabledTools) > 0 {
		p.disableTools(params)
	}
	if len(p.AdditionalDirs) > 0 {
		p.addDirectories(params)
	}
}

// disableTools merges DisabledTools into _meta.antigravity.disabledTools. The
// kernel subtracts disabledTools from a client's enabledTools allowlist, so a
// client cannot re-enable them.
func (p *Open) disableTools(params map[string]any) {
	meta, _ := params["_meta"].(map[string]any)
	if meta == nil {
		meta = map[string]any{}
	}
	ag, _ := meta["antigravity"].(map[string]any)
	if ag == nil {
		ag = map[string]any{}
	}
	seen := map[string]bool{}
	var out []any
	existing, _ := ag["disabledTools"].([]any)
	for _, v := range existing {
		if s, ok := v.(string); ok && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, s := range p.DisabledTools {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	ag["disabledTools"] = out
	meta["antigravity"] = ag
	params["_meta"] = meta
}

// addDirectories merges existing absolute directories from AdditionalDirs into
// params.additionalDirectories. Non-existent paths are skipped because the
// kernel fails session/new with -32603 when an additional directory does not
// exist on disk.
func (p *Open) addDirectories(params map[string]any) {
	var cwd string
	if s, ok := params["cwd"].(string); ok && s != "" {
		cwd = filepath.Clean(s)
	}
	seen := map[string]bool{}
	var out []any
	existing, _ := params["additionalDirectories"].([]any)
	for _, v := range existing {
		if s, ok := v.(string); ok && s != "" {
			c := filepath.Clean(s)
			if !seen[c] {
				seen[c] = true
				out = append(out, s)
			}
		}
	}
	added := false
	for _, dir := range p.AdditionalDirs {
		c := filepath.Clean(dir)
		if !filepath.IsAbs(c) || c == cwd || seen[c] {
			continue
		}
		fi, err := os.Stat(c)
		if err != nil || !fi.IsDir() {
			continue
		}
		seen[c] = true
		out = append(out, c)
		added = true
	}
	if added {
		params["additionalDirectories"] = out
	}
}
