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
	_, pid, st := DetectCallerHarnessAndCLI(harness)
	return pid, st
}

// DetectCallerHarnessAndCLI auto-detects both the enclosing CLI harness name and its (pid, started_at_ns).
// Nearest known-harness ancestor in the process tree always wins so a CLI launched inside another CLI
// (e.g. claude.exe -> agy.exe -> swarmctl up with inherited CLAUDE_*) never hijacks the outer CLI's identity.
// Env vars (CLAUDE_PID, session IDs) are used only as fallback when no matching ancestor is found.
func DetectCallerHarnessAndCLI(hintHarness string) (string, int, int64) {
	return detectCallerHarnessFromAncestors(hintHarness, walkAncestors(os.Getpid(), 12))
}

func detectCallerHarnessFromAncestors(hintHarness string, ancestors []ProcInfo) (string, int, int64) {
	h := normalizeHarnessKey(hintHarness)

	// 1. Explicit harness hint: match nearest ancestor for that harness first.
	if h != "" && h != "custom" {
		for _, p := range ancestors {
			if matchHarnessProcess(h, p.Name, p.CmdLine) {
				st := p.StartedAtNS
				if st <= 0 {
					st, _ = ProcessStartTimeNS(p.PID)
				}
				if st > 0 {
					return h, p.PID, st
				}
			}
		}
		if h == "claude-code" {
			if pid, st := liveClaudePIDFromEnv(); pid > 0 {
				return "claude-code", pid, st
			}
		}
		return h, 0, 0
	}

	// 2. Auto-detect (no hint): nearest known-harness ancestor wins!
	for _, p := range ancestors {
		for _, cand := range []string{"claude-code", "antigravity-cli", "codex-cli", "copilot-cli"} {
			if matchHarnessProcess(cand, p.Name, p.CmdLine) {
				st := p.StartedAtNS
				if st <= 0 {
					st, _ = ProcessStartTimeNS(p.PID)
				}
				if st > 0 {
					return cand, p.PID, st
				}
			}
		}
	}

	// 3. Fallback when process tree didn't reveal a known CLI (e.g. detached/reparented runner): check env vars.
	if h == "" {
		if pid, st := liveClaudePIDFromEnv(); pid > 0 {
			return "claude-code", pid, st
		}
		switch {
		case strings.TrimSpace(os.Getenv("CLAUDE_CODE_SESSION_ID")) != "":
			return "claude-code", 0, 0
		case strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")) != "":
			return "antigravity-cli", 0, 0
		case strings.TrimSpace(os.Getenv("CODEX_THREAD_ID")) != "":
			return "codex-cli", 0, 0
		}
	}
	if h != "" {
		return h, 0, 0
	}
	return "custom", 0, 0
}

func liveClaudePIDFromEnv() (int, int64) {
	if raw := strings.TrimSpace(os.Getenv("CLAUDE_PID")); raw != "" {
		if pid, err := strconv.Atoi(raw); err == nil && pid > 0 {
			if st, err := ProcessStartTimeNS(pid); err == nil && st > 0 {
				return pid, st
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
	script := firstRuntimeScriptArg(cmdLine)
	if script == "" {
		return false
	}
	clean := strings.ToLower(strings.ReplaceAll(script, `\`, `/`))
	b := strings.TrimSuffix(filepath.Base(clean), ".exe")
	b = strings.TrimSuffix(b, ".js")
	b = strings.TrimSuffix(b, ".mjs")
	b = strings.TrimSuffix(b, ".cjs")
	if b == tok {
		return true
	}
	// Match only the package segment immediately after the LAST `/node_modules/` (handles `@scope/<pkg>/...` and `<pkg>/...`),
	// never unrelated parent directories such as `.../Temp/claude/...`.
	if idx := strings.LastIndex(clean, "/node_modules/"); idx >= 0 {
		rest := clean[idx+len("/node_modules/"):]
		parts := strings.Split(rest, "/")
		if len(parts) > 0 {
			pkg := parts[0]
			if strings.HasPrefix(pkg, "@") && len(parts) > 1 {
				pkg = parts[1]
			}
			if pkg == tok {
				return true
			}
		}
	}
	return false
}

// firstRuntimeScriptArg extracts the script path passed to a node/bun/deno host process
// (skipping argv[0] and leading runtime flags like `--max-old-space-size=4096` or `--loader foo`),
// so unrelated paths later in argv (such as `--cwd C:\Temp\claude\...`) never misclassify the CLI.
func firstRuntimeScriptArg(cmdLine string) string {
	args := splitCmdLineArgs(cmdLine)
	if len(args) < 2 {
		return ""
	}
	takesNext := map[string]bool{
		"-r": true, "--require": true, "--import": true, "--loader": true,
		"--experimental-loader": true, "-e": true, "--eval": true, "-p": true, "--print": true,
		"--conditions": true, "-C": true, "--env-file": true, "--config": true,
	}
	for i := 1; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			if i+1 < len(args) {
				return args[i+1]
			}
			return ""
		}
		if strings.HasPrefix(a, "-") {
			if !strings.Contains(a, "=") && takesNext[a] {
				i++ // skip flag value
			}
			continue
		}
		return a
	}
	return ""
}

func splitCmdLineArgs(s string) []string {
	var args []string
	var cur strings.Builder
	var quote rune
	inTok := false
	for _, r := range s {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '"' || r == '\'':
			quote = r
			inTok = true
		case r == ' ' || r == '\t' || r == '\r' || r == '\n':
			if inTok {
				args = append(args, cur.String())
				cur.Reset()
				inTok = false
			}
		default:
			cur.WriteRune(r)
			inTok = true
		}
	}
	if inTok {
		args = append(args, cur.String())
	}
	return args
}
