package core

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// CLIAdapter defines a trusted, non-shell argv template for resuming or launching a CLI harness.
type CLIAdapter struct {
	Harness      string
	Binary       string
	DisplayName  string
	ScrubEnvVars []string

	interactiveResume func(sessionRef, prompt string) []string
	interactiveFresh  func(prompt string) []string
	headlessResume    func(sessionRef, prompt string) []string
}

// GlobalCustomAdapter represents a human-approved Tier 2 custom CLI adapter stored ONLY in SWARM_GLOBAL_HOME/recovery.json.
type GlobalCustomAdapter struct {
	Binary     string   `json:"binary"`
	ResumeArgs []string `json:"resume_args"`
	FreshArgs  []string `json:"fresh_args,omitempty"`
	Approved   bool     `json:"approved"`
}

// GlobalRecoveryConfig lives strictly in SWARM_GLOBAL_HOME/recovery.json (user-owned, outside git repos — B4).
type GlobalRecoveryConfig struct {
	AllowUnsafeEnv bool                           `json:"allow_unsafe_env,omitempty"`
	CustomAdapters map[string]GlobalCustomAdapter `json:"custom_adapters,omitempty"`
}

// LoadGlobalRecoveryConfig reads SWARM_GLOBAL_HOME/recovery.json if present (never reads repo-local .swarm/).
func LoadGlobalRecoveryConfig() GlobalRecoveryConfig {
	var cfg GlobalRecoveryConfig
	p := filepath.Join(GlobalHome(), "recovery.json")
	b, err := os.ReadFile(p)
	if err != nil {
		return cfg
	}
	_ = json.Unmarshal(b, &cfg)
	return cfg
}

var builtinAdapters = map[string]*CLIAdapter{
	"claude-code": {
		Harness:     "claude-code",
		Binary:      "claude",
		DisplayName: "Claude Code",
		interactiveResume: func(sessionRef, prompt string) []string {
			if prompt == "" {
				return []string{"claude", "--resume=" + sessionRef}
			}
			return []string{"claude", "--resume=" + sessionRef, prompt}
		},
		interactiveFresh: func(prompt string) []string {
			if prompt == "" {
				return []string{"claude"}
			}
			return []string{"claude", prompt}
		},
		headlessResume: func(sessionRef, prompt string) []string {
			return []string{"claude", "-p", "--resume=" + sessionRef, "--output-format", "json", "--", prompt}
		},
	},
	"antigravity-cli": {
		Harness:     "antigravity-cli",
		Binary:      "agy",
		DisplayName: "Antigravity CLI",
		interactiveResume: func(sessionRef, prompt string) []string {
			if prompt == "" {
				return []string{"agy", "--resume=" + sessionRef}
			}
			return []string{"agy", "--resume=" + sessionRef, "-i", prompt}
		},
		interactiveFresh: func(prompt string) []string {
			if prompt == "" {
				return []string{"agy"}
			}
			return []string{"agy", "-i", prompt}
		},
		headlessResume: func(sessionRef, prompt string) []string {
			return []string{"agy", "--resume=" + sessionRef, "--output-format", "json", "-p", prompt}
		},
	},
	"copilot-cli": {
		Harness:      "copilot-cli",
		Binary:       "copilot",
		DisplayName:  "GitHub Copilot CLI",
		ScrubEnvVars: []string{"COPILOT_ALLOW_ALL"},
		interactiveResume: func(sessionRef, prompt string) []string {
			if prompt == "" {
				return []string{"copilot", "--resume=" + sessionRef}
			}
			return []string{"copilot", "--resume=" + sessionRef, "-i", prompt}
		},
		interactiveFresh: func(prompt string) []string {
			if prompt == "" {
				return []string{"copilot"}
			}
			return []string{"copilot", "-i", prompt}
		},
		headlessResume: func(sessionRef, prompt string) []string {
			return []string{"copilot", "--resume=" + sessionRef, "-p", prompt}
		},
	},
	"codex-cli": {
		Harness:     "codex-cli",
		Binary:      "codex",
		DisplayName: "Codex CLI",
		interactiveResume: func(sessionRef, prompt string) []string {
			if prompt == "" {
				return []string{"codex", "resume", sessionRef}
			}
			return []string{"codex", "resume", sessionRef, prompt}
		},
		interactiveFresh: func(prompt string) []string {
			if prompt == "" {
				return []string{"codex"}
			}
			return []string{"codex", prompt}
		},
		headlessResume: func(sessionRef, prompt string) []string {
			return []string{"codex", "exec", "resume", sessionRef, prompt}
		},
	},
}

// ResolveAdapter resolves a compiled built-in 4-CLI adapter or an explicitly human-approved Tier 2 global adapter.
func ResolveAdapter(harness string) (*CLIAdapter, error) {
	key := normalizeHarnessKey(harness)
	if a, ok := builtinAdapters[key]; ok {
		return a, nil
	}
	gcfg := LoadGlobalRecoveryConfig()
	if custom, ok := gcfg.CustomAdapters[key]; ok && custom.Approved && strings.TrimSpace(custom.Binary) != "" {
		bin := strings.TrimSpace(custom.Binary)
		if strings.ContainsAny(bin, ";|&`$\n\r") {
			return nil, NewProtoErr(400, "INVALID_ADAPTER", fmt.Sprintf("custom adapter %q binary contains disallowed shell characters", key))
		}
		resTmpl := append([]string(nil), custom.ResumeArgs...)
		freshTmpl := append([]string(nil), custom.FreshArgs...)
		return &CLIAdapter{
			Harness:     key,
			Binary:      bin,
			DisplayName: key,
			interactiveResume: func(sessionRef, prompt string) []string {
				return expandAdapterTemplate(bin, resTmpl, sessionRef, prompt)
			},
			interactiveFresh: func(prompt string) []string {
				return expandAdapterTemplate(bin, freshTmpl, "", prompt)
			},
			headlessResume: func(sessionRef, prompt string) []string {
				return expandAdapterTemplate(bin, resTmpl, sessionRef, prompt)
			},
		}, nil
	}
	return nil, NewProtoErr(400, "UNSUPPORTED_HARNESS", fmt.Sprintf("no built-in or approved global recovery adapter for harness %q", harness))
}

func expandAdapterTemplate(bin string, tmpl []string, sessionRef, prompt string) []string {
	argv := []string{bin}
	for _, tok := range tmpl {
		r := strings.ReplaceAll(tok, "{{session_ref}}", sessionRef)
		r = strings.ReplaceAll(r, "{{prompt}}", prompt)
		argv = append(argv, r)
	}
	return argv
}

// BuildArgv constructs the exact, validated argv slice for the requested launch mode.
func (a *CLIAdapter) BuildArgv(mode, sessionRef, prompt string) ([]string, error) {
	switch mode {
	case "interactive", "":
		if !ValidResumeRefRe.MatchString(sessionRef) {
			return nil, NewProtoErr(400, "INVALID_RESUME_HANDLE", fmt.Sprintf("invalid session_ref %q", sessionRef))
		}
		return a.interactiveResume(sessionRef, prompt), nil
	case "headless":
		if !ValidResumeRefRe.MatchString(sessionRef) {
			return nil, NewProtoErr(400, "INVALID_RESUME_HANDLE", fmt.Sprintf("invalid session_ref %q", sessionRef))
		}
		return a.headlessResume(sessionRef, prompt), nil
	case "fresh":
		return a.interactiveFresh(prompt), nil
	default:
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", fmt.Sprintf("unknown launch mode %q", mode))
	}
}

// ScrubEnv removes verified permission-bypass environment variables unless explicitly opted in globally (B4).
func (a *CLIAdapter) ScrubEnv(env []string, allowUnsafe bool) []string {
	if allowUnsafe || len(a.ScrubEnvVars) == 0 {
		return env
	}
	drop := make(map[string]bool, len(a.ScrubEnvVars))
	for _, k := range a.ScrubEnvVars {
		drop[strings.ToUpper(k)] = true
	}
	out := make([]string, 0, len(env))
	for _, kv := range env {
		eq := strings.IndexByte(kv, '=')
		if eq > 0 && drop[strings.ToUpper(kv[:eq])] {
			continue
		}
		out = append(out, kv)
	}
	return out
}

// BuildRecoveryPrompt returns a 100% static recovery bootstrap prompt (X2).
// No database-supplied agent_id, profile, or cwd text is ever interpolated into CLI argv or the first model turn;
// identity is passed strictly via SWARM_RECOVER_AGENT_ID and SWARM_RECOVER_PROFILE environment variables.
func BuildRecoveryPrompt(fresh bool) string {
	if fresh {
		return "[SwarmFeed Recovery] Rejoined in a fresh session under the same profile after crash/restart. " +
			"Your sentinel is already running via swarmctl _launch (do NOT run swarmctl session start). " +
			"Read SWARM_RECOVER_AGENT_ID and SWARM_RECOVER_PROFILE from your environment, call agent_register to inspect owned_jobs and replayed_origin_relays, " +
			"call feed_pull to read SESSION_RECOVERED (owned jobs, open questions, lock notes) and missed urgent/relay items, " +
			"arm background swarmctl wait, and safely continue active jobs (check git status first before modifying dirty shared edits; otherwise stay IDLE listening on wait)."
	}
	return "[SwarmFeed Recovery] Resumed after crash/restart. " +
		"Your sentinel is already running via swarmctl _launch (do NOT run swarmctl session start). " +
		"Read SWARM_RECOVER_AGENT_ID and SWARM_RECOVER_PROFILE from your environment, call agent_register to inspect owned_jobs and replayed_origin_relays, " +
		"call feed_pull to read SESSION_RECOVERED (owned jobs, open questions, lock notes) and missed urgent/relay items, " +
		"arm background swarmctl wait, and safely continue active jobs (check git status first before modifying dirty shared edits; otherwise stay IDLE listening on wait)."
}
