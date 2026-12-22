package install

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/dnyoto/swarmfeed/internal/core"
)

const QuickCardSkillMD = `---
name: swarmfeed
description: Multi-CLI SwarmFeed (SFP/0.3) coordination protocol for cross-model specialist routing, child pipelines, and adaptive "For You" feeds.
---

# SwarmFeed Bootstrap Quick-Card (SFP/0.3)

0. **Dormant by Default:** Stay completely dormant in normal solo repos where ` + "`.swarm/swarm.db`" + ` does **not** exist (never call ` + "`agent_register`" + ` or create ` + "`.swarm/`" + ` unprompted). Only initialize when the human explicitly asks to start or join a swarm — run ` + "`swarmctl up [--agent <id>] --wait`" + ` (or ` + "`swarmctl up`" + ` then ` + "`swarmctl wait`" + `); any running ` + "`swarmctl mcp`" + ` server and dormant hooks attach automatically with no restart.
1. **On Swarm Start (1-Command Fast Bootstrap):** For first start, run ` + "`swarmctl up [--agent <id>] [--role \"...\"] [--tags ...] [--wait]`" + ` (idempotently initializes ` + "`.swarm/`" + `, auto-detects CLI harness & PID, registers/reuses your agent — pass ` + "`--agent <id>`" + ` to rejoin an existing named identity, starts a detached heartbeat sentinel when a parent CLI is detected, and with ` + "`--wait`" + ` prints a compact ready JSON line on stderr and listens indefinitely on stdout; exit codes ` + "`0=woken`" + `, ` + "`2=timeout`" + `, ` + "`3=stopped`" + `). If using MCP instead, call ` + "`agent_register`" + ` → read ` + "`catchup_pack`" + ` → arm background ` + "`swarmctl wait --agent <agent_id> --after-seq <current_inbox_seq>`" + `. **Keep listening continuously:** ` + "`up --wait`" + ` is for first start only; after handling any wake event (or if the host CLI terminates the background task), **always** re-arm with ` + "`swarmctl wait --agent <agent_id> --after-seq <latest_inbox_seq>`" + ` (never re-run ` + "`up --wait`" + ` after a wake, or you will skip events that arrived in between) until the human explicitly instructs you to stop listening or exit the swarm. On ` + "`status: stopped`" + ` (exit code ` + "`3`" + `), do **not** re-arm for ` + "`session_stop`" + ` (re-register first if asked to rejoin); if ` + "`stop_reason`" + ` is ` + "`cli_exited`" + ` and you are still running, your CLI was restarted — run ` + "`swarmctl up --agent <agent_id>`" + `, then re-arm ` + "`swarmctl wait --agent <agent_id> --after-seq <last_seq>`" + ` unless you were told to leave.
2. **On Human Prompt:** Handle ` + "`/swarm`" + ` commands locally; capture option / ` + "`>`" + ` / ` + "`/answer`" + ` replies for pending questions via ` + "`job_answer_question`" + `; for tasks, call ` + "`job_submit`" + ` (` + "`request_id`" + `, ` + "`origin_profile`" + `, ` + "`origin_session_id`" + `, ` + "`origin_agent_id`" + `, ` + "`intent_tags`" + `, ` + "`required_capabilities`" + `). If you win solo, execute directly with zero board overhead and finish with ` + "`job_update(COMPLETED)`" + `.
3. **On Job Offer / Cross-CLI Award:** Submit one honest ` + "`job_bid`" + ` before the deadline (never loop politely). Confirm remote ` + "`PROVISIONAL`" + ` awards immediately with ` + "`job_update(CLAIMED)`" + ` within 30 s. Chain 2–3 model workflows with ` + "`parent_job_id`" + ` + ` + "`depends_on_job_ids[]`" + `.
4. **During Multi-Agent Execution:** Pass ` + "`agent_id`" + ` explicitly from subagents; use repo-relative paths; keep ` + "`fingerprint`" + ` current; acquire ` + "`lock_acquire`" + ` before editing shared files (use git worktrees + ` + "`job_verify_merge`" + ` for >=2 parallel writers); post concise updates (` + "`CONTRACT_CHANGE`" + `, ` + "`DECISION`" + `, ` + "`FINDING`" + `).
5. **Consuming Your "For You" Feed:** Ignore routine chatter mid-thought unless a verified ` + "`URGENT`" + ` interrupt arrives. At turn boundaries, when nudged, call ` + "`feed_pull(ack_ids=[...], feedback=[...])`" + `. Use ` + "`board_search(agent_id, ...)`" + ` anytime you suspect missing context.
6. **Clean Exit & Crash Recovery:** When explicitly instructed to leave a swarm, run ` + "`swarmctl session stop --agent <agent_id>`" + ` so locks release and any armed ` + "`swarmctl wait`" + ` exits cleanly (` + "`status: stopped`" + `, exit code ` + "`3`" + `). After a terminal or machine crash, run ` + "`swarmctl recover`" + ` (` + "`--dry-run`" + ` to preview) to reopen all crashed CLI sessions in terminal tabs and automatically resume operations.
`

type InstallResult struct {
	GlobalHome string   `json:"global_home"`
	Installed  []string `json:"installed"`
}

// InstallGlobal configures SWARM_GLOBAL_HOME plus global MCP, SKILL.md, and dormant hooks for target CLIs.
func InstallGlobal(clis []string, binaryPath string) (*InstallResult, error) {
	if binaryPath == "" {
		if exe, err := os.Executable(); err == nil {
			binaryPath = exe
		} else {
			binaryPath = "swarmctl"
		}
	}
	binaryPath = filepath.ToSlash(binaryPath)

	gHome := core.GlobalHome()
	for _, d := range []string{gHome, filepath.Join(gHome, "profiles")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return nil, err
		}
	}
	cfgPath := filepath.Join(gHome, "config.json")
	if _, err := os.Stat(cfgPath); os.IsNotExist(err) {
		b, _ := json.MarshalIndent(core.DefaultConfig(), "", "  ")
		_ = os.WriteFile(cfgPath, b, 0o600)
	}
	tagsPath := filepath.Join(gHome, "tags.json")
	if _, err := os.Stat(tagsPath); os.IsNotExist(err) {
		b, _ := json.MarshalIndent(core.DefaultTags(), "", "  ")
		_ = os.WriteFile(tagsPath, b, 0o600)
	}

	userHome, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	res := &InstallResult{GlobalHome: gHome}

	for _, raw := range clis {
		cli := strings.ToLower(strings.TrimSpace(raw))
		switch cli {
		case "claude", "claude-code":
			if err := installClaudeGlobal(userHome, binaryPath); err != nil {
				return nil, fmt.Errorf("install claude: %w", err)
			}
			res.Installed = append(res.Installed, "claude-code")
		case "antigravity", "agy", "gemini", "antigravity-cli":
			if err := installAntigravityGlobal(userHome, binaryPath); err != nil {
				return nil, fmt.Errorf("install antigravity: %w", err)
			}
			res.Installed = append(res.Installed, "antigravity-cli")
		case "codex", "codex-cli":
			if err := installSkillOnly(filepath.Join(userHome, ".codex", "skills", "swarmfeed", "SKILL.md")); err != nil {
				return nil, fmt.Errorf("install codex: %w", err)
			}
			res.Installed = append(res.Installed, "codex-cli")
		}
	}
	return res, nil
}

func installSkillOnly(skillPath string) error {
	if err := os.MkdirAll(filepath.Dir(skillPath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(skillPath, []byte(QuickCardSkillMD), 0o644)
}

func installClaudeGlobal(userHome, binaryPath string) error {
	// 1. Install global SKILL.md.
	if err := installSkillOnly(filepath.Join(userHome, ".claude", "skills", "swarmfeed", "SKILL.md")); err != nil {
		return err
	}
	// 2. Merge MCP server entry into ~/.claude.json without clobbering existing keys.
	claudeJSON := filepath.Join(userHome, ".claude.json")
	root := readJSONMapOrEmpty(claudeJSON)
	mcpServers, _ := root["mcpServers"].(map[string]any)
	if mcpServers == nil {
		mcpServers = make(map[string]any)
	}
	mcpServers["swarmfeed"] = map[string]any{
		"command": binaryPath,
		"args":    []string{"mcp"},
	}
	root["mcpServers"] = mcpServers
	return writeJSONMap(claudeJSON, root)
}

func installAntigravityGlobal(userHome, binaryPath string) error {
	// 1. Global SKILL.md under ~/.gemini/config/skills/swarmfeed/SKILL.md.
	cfgRoot := filepath.Join(userHome, ".gemini", "config")
	if err := installSkillOnly(filepath.Join(cfgRoot, "skills", "swarmfeed", "SKILL.md")); err != nil {
		return err
	}
	// 2. Merge MCP config into ~/.gemini/config/mcp_config.json.
	mcpPath := filepath.Join(cfgRoot, "mcp_config.json")
	mcpRoot := readJSONMapOrEmpty(mcpPath)
	servers, _ := mcpRoot["mcpServers"].(map[string]any)
	if servers == nil {
		servers = make(map[string]any)
	}
	servers["swarmfeed"] = map[string]any{
		"command": binaryPath,
		"args":    []string{"mcp"},
	}
	mcpRoot["mcpServers"] = servers
	if err := writeJSONMap(mcpPath, mcpRoot); err != nil {
		return err
	}
	// 3. Merge dormant global hooks into ~/.gemini/config/hooks.json.
	hooksPath := filepath.Join(cfgRoot, "hooks.json")
	hooksRoot := readJSONMapOrEmpty(hooksPath)
	hooksRoot["swarmfeed"] = map[string]any{
		"enabled": true,
		"PreInvocation": []map[string]any{
			{"type": "command", "command": fmt.Sprintf("%q hook agy PreInvocation", binaryPath), "timeout": 5},
		},
		"PreToolUse": []map[string]any{
			{
				"matcher": "edit_file|write_file",
				"hooks":   []map[string]any{{"type": "command", "command": fmt.Sprintf("%q hook agy PreToolUse", binaryPath), "timeout": 5}},
			},
		},
		"PostToolUse": []map[string]any{
			{
				"matcher": "*",
				"hooks":   []map[string]any{{"type": "command", "command": fmt.Sprintf("%q hook agy PostToolUse", binaryPath), "timeout": 5}},
			},
		},
	}
	return writeJSONMap(hooksPath, hooksRoot)
}

// HandleHook implements dormant (<5ms no-op when .swarm/ absent) hook handlers for Claude Code & Antigravity CLI.
func HandleHook(ctx context.Context, harness, event string, stdin io.Reader, stdout io.Writer) error {
	raw, _ := io.ReadAll(stdin)
	var payload map[string]any
	_ = json.Unmarshal(raw, &payload)

	cwd, _ := payload["cwd"].(string)
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	swarmHome, _, err := core.ResolveSwarmHome(cwd)
	if err != nil {
		_, _ = fmt.Fprintln(stdout, "{}")
		return nil
	}
	// Dormant fast-exit (<5 ms) when current repo does NOT have .swarm/swarm.db initialized!
	if _, err := os.Stat(filepath.Join(swarmHome, "swarm.db")); os.IsNotExist(err) {
		_, _ = fmt.Fprintln(stdout, "{}")
		return nil
	}

	store, err := core.Open(core.OpenOptions{SwarmHome: swarmHome})
	if err != nil {
		_, _ = fmt.Fprintln(stdout, "{}")
		return nil
	}
	defer store.Close()

	switch strings.ToLower(harness) {
	case "claude", "claude-code":
		return handleClaudeHook(ctx, store, event, cwd, payload, stdout)
	case "agy", "antigravity":
		return handleAgyHook(ctx, store, event, cwd, payload, stdout)
	default:
		_, _ = fmt.Fprintln(stdout, "{}")
		return nil
	}
}

func handleClaudeHook(ctx context.Context, store *core.Store, event, cwd string, payload map[string]any, stdout io.Writer) error {
	agentID, _ := payload["agent_id"].(string)
	if agentID == "" {
		agentID, _ = payload["session_id"].(string)
	}
	toolName, _ := payload["tool_name"].(string)
	toolInput, _ := payload["tool_input"].(map[string]any)

	switch event {
	case "PreToolUse":
		if toolName == "Edit" || toolName == "Write" || toolName == "MultiEdit" {
			if fp, _ := toolInput["file_path"].(string); fp != "" && agentID != "" {
				rel, _ := filepath.Rel(cwd, fp)
				_, _ = store.LockAcquire(ctx, agentID, cwd, []string{rel}, 0)
			}
		}
	case "PostToolUse":
		// Gate 0 verified: Agent PostToolUse returns tool_response.agentId -> auto-mark worker DONE!
		// Strictly zero ROUTINE content injected mid-thought (§7.4 / §11.4).
		if toolName == "Agent" {
			if tr, ok := payload["tool_response"].(map[string]any); ok {
				if subID, _ := tr["agentId"].(string); subID != "" {
					_, _ = store.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: subID, Status: core.StatusDone})
				}
			}
		}
	case "Stop", "UserPromptSubmit":
		// Turn-boundary routine nudge (never emitted in PreToolUse/PostToolUse!).
		if agentID != "" {
			if hb, err := store.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: agentID}); err == nil && hb.RoutineNudge != "" {
				b, _ := json.Marshal(map[string]any{"systemMessage": hb.RoutineNudge})
				_, _ = fmt.Fprintln(stdout, string(b))
				return nil
			}
		}
	}
	_, _ = fmt.Fprintln(stdout, "{}")
	return nil
}

func handleAgyHook(ctx context.Context, store *core.Store, event, cwd string, payload map[string]any, stdout io.Writer) error {
	agentID, _ := payload["conversationId"].(string)
	if agentID == "" {
		_, _ = fmt.Fprintln(stdout, "{}")
		return nil
	}

	switch event {
	case "PreInvocation":
		invNum, _ := payload["invocationNum"].(float64)
		var steps []map[string]any

		// 1. Passive 0-token ORIGIN_RELAY display via metadata.user_markdown (Gate 0 verified!).
		if relays, err := store.FeedPull(ctx, core.FeedPullRequest{
			AgentID: agentID, Lane: core.LaneOriginRelay, AutoAck: true,
		}); err == nil && len(relays.Items) > 0 {
			var lines []string
			for _, it := range relays.Items {
				lines = append(lines, fmt.Sprintf("- **[Swarm %s]** %s", it.JobID, it.Summary))
			}
			steps = append(steps, map[string]any{
				"systemMessage": map[string]any{
					"systemMessage": "",
					"metadata":      map[string]any{"user_markdown": strings.Join(lines, "\n")},
				},
			})
		}

		// 2. Turn-boundary routine nudge strictly when invocationNum == 0 (never mid-thought!).
		if int(invNum) == 0 {
			if hb, err := store.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: agentID}); err == nil && hb.RoutineNudge != "" {
				steps = append(steps, map[string]any{
					"systemMessage": map[string]any{"systemMessage": hb.RoutineNudge},
				})
			}
		}
		if len(steps) > 0 {
			b, _ := json.Marshal(map[string]any{"injectSteps": steps})
			_, _ = fmt.Fprintln(stdout, string(b))
			return nil
		}

	case "PreToolUse":
		if tc, ok := payload["toolCall"].(map[string]any); ok {
			if args, ok := tc["args"].(map[string]any); ok {
				if fp, _ := args["Path"].(string); fp != "" {
					rel, _ := filepath.Rel(cwd, fp)
					_, _ = store.LockAcquire(ctx, agentID, cwd, []string{rel}, 0)
				}
			}
		}
	}
	_, _ = fmt.Fprintln(stdout, "{}")
	return nil
}

func readJSONMapOrEmpty(path string) map[string]any {
	data, err := os.ReadFile(path)
	if err != nil {
		return make(map[string]any)
	}
	var m map[string]any
	if json.Unmarshal(data, &m) != nil || m == nil {
		return make(map[string]any)
	}
	return m
}

func writeJSONMap(path string, m map[string]any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}
