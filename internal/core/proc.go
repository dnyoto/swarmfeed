package core

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// ProcInfo describes an OS process discovered during ancestor walks.
type ProcInfo struct {
	PID         int
	PPID        int
	StartedAtNS int64
	Name        string
	CmdLine     string
}

const procStartToleranceNS = int64(2 * time.Second)

// ProcessAlive reports whether pid exists and matches its recorded creation time.
// A zero/missing startedAtNS is treated as unverified (returns false) so PID reuse cannot slip through.
func ProcessAlive(pid int, startedAtNS int64) bool {
	if pid <= 0 || startedAtNS <= 0 {
		return false
	}
	cur, err := ProcessStartTimeNS(pid)
	if err != nil || cur <= 0 {
		return false
	}
	diff := cur - startedAtNS
	if diff < 0 {
		diff = -diff
	}
	return diff <= procStartToleranceNS
}

// DetectCallerCLI finds the enclosing CLI orchestrator process (pid, started_at_ns) for the given harness.
func DetectCallerCLI(harness string) (int, int64) {
	h := normalizeHarnessKey(harness)
	// Fast direct path for Claude Code (empirically verified: CLAUDE_PID points to claude.exe).
	if h == "claude-code" || h == "" {
		if raw := strings.TrimSpace(os.Getenv("CLAUDE_PID")); raw != "" {
			if pid, err := strconv.Atoi(raw); err == nil && pid > 0 {
				if st, err := ProcessStartTimeNS(pid); err == nil && st > 0 {
					return pid, st
				}
			}
		}
	}

	ancestors := walkAncestors(os.Getpid(), 8)
	for _, p := range ancestors {
		if matchHarnessProcess(h, p.Name, p.CmdLine) {
			st := p.StartedAtNS
			if st <= 0 {
				st, _ = ProcessStartTimeNS(p.PID)
			}
			if st > 0 {
				return p.PID, st
			}
		}
	}
	return 0, 0
}

// DetectEnvResumeHandle discovers a verified resumable session ID from the CLI subprocess environment.
func DetectEnvResumeHandle(harness, sessionID string) (*ResumeHandle, string) {
	h := normalizeHarnessKey(harness)
	switch h {
	case "claude-code":
		if v := strings.TrimSpace(os.Getenv("CLAUDE_CODE_SESSION_ID")); ValidResumeRefRe.MatchString(v) {
			return &ResumeHandle{Harness: "claude-code", SessionRef: v}, "env"
		}
	case "antigravity-cli":
		if v := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")); ValidResumeRefRe.MatchString(v) {
			return &ResumeHandle{Harness: "antigravity-cli", SessionRef: v}, "env"
		}
		if v := strings.TrimSpace(sessionID); ValidResumeRefRe.MatchString(v) && !strings.HasPrefix(v, "sess-") {
			return &ResumeHandle{Harness: "antigravity-cli", SessionRef: v}, "explicit"
		}
	case "codex-cli":
		if v := strings.TrimSpace(os.Getenv("CODEX_THREAD_ID")); ValidResumeRefRe.MatchString(v) {
			return &ResumeHandle{Harness: "codex-cli", SessionRef: v}, "env"
		}
	}
	return nil, ""
}

func normalizeHarnessKey(h string) string {
	switch strings.ToLower(strings.TrimSpace(h)) {
	case "claude", "claude-code":
		return "claude-code"
	case "agy", "antigravity", "antigravity-cli":
		return "antigravity-cli"
	case "copilot", "copilot-cli", "github-copilot":
		return "copilot-cli"
	case "codex", "codex-cli":
		return "codex-cli"
	default:
		return strings.ToLower(strings.TrimSpace(h))
	}
}

func matchHarnessProcess(harness, procName, cmdLine string) bool {
	base := strings.ToLower(strings.TrimSuffix(filepath.Base(strings.TrimSpace(procName)), ".exe"))
	cmdLower := strings.ToLower(cmdLine)
	isNodeHost := base == "node" || base == "bun" || base == "deno"

	targets := harnessTokens(harness)
	for _, tok := range targets {
		if base == tok {
			return true
		}
		if isNodeHost && cmdLower != "" && containsPathToken(cmdLower, tok) {
			return true
		}
	}
	return false
}

func harnessTokens(harness string) []string {
	switch normalizeHarnessKey(harness) {
	case "claude-code":
		return []string{"claude"}
	case "antigravity-cli":
		return []string{"agy", "antigravity"}
	case "copilot-cli":
		return []string{"copilot"}
	case "codex-cli":
		return []string{"codex"}
	default:
		if harness != "" && harness != "custom" {
			return []string{strings.ToLower(harness)}
		}
		return nil
	}
}

func containsPathToken(cmdLine, tok string) bool {
	for _, field := range strings.Fields(cmdLine) {
		clean := strings.Trim(field, `"'`)
		b := strings.ToLower(strings.TrimSuffix(filepath.Base(strings.ReplaceAll(clean, `\`, `/`)), ".exe"))
		b = strings.TrimSuffix(b, ".js")
		b = strings.TrimSuffix(b, ".mjs")
		b = strings.TrimSuffix(b, ".cjs")
		if b == tok || strings.Contains(clean, "/"+tok+"/") || strings.Contains(clean, `\`+tok+`\`) {
			return true
		}
	}
	return false
}
