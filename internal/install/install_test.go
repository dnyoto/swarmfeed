package install

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dnyoto/swarmfeed/internal/core"
)

func TestDormantHookFastExitAndClaudeAgyHooks(t *testing.T) {
	ctx := context.Background()
	t.Setenv("SWARM_HOME", "")
	t.Setenv("SWARM_GLOBAL_HOME", filepath.Join(t.TempDir(), "global"))

	// 1. Non-swarm directory -> dormant no-op returns "{}" immediately.
	emptyDir := t.TempDir()
	inPayload, _ := json.Marshal(map[string]any{"cwd": emptyDir, "conversationId": "c1", "invocationNum": 0})
	var out bytes.Buffer
	if err := HandleHook(ctx, "agy", "PreInvocation", bytes.NewReader(inPayload), &out); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(out.String()) != "{}" {
		t.Fatalf("expected dormant {} output, got %q", out.String())
	}

	// 2. Initialized swarm repo: test Antigravity PreInvocation 0-token user_markdown ORIGIN_RELAY + Claude Agent PostToolUse auto-DONE!
	repoDir := t.TempDir()
	swarmHome := filepath.Join(repoDir, ".swarm")
	store, err := core.Open(core.OpenOptions{SwarmHome: swarmHome, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	agyOrch, err := store.AgentRegister(ctx, core.AgentRegisterRequest{
		AgentID: "conv-agy-1", Profile: "agy", SessionID: "conv-agy-1", CLIHarness: "antigravity-cli",
		Model: core.ModelInfo{Provider: "google", Name: "gemini-4", Capabilities: []string{"code_edit", "shell"}},
		Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Frontend", Tags: []string{"frontend"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	claudeOrch, err := store.AgentRegister(ctx, core.AgentRegisterRequest{
		AgentID: "sess-claude-1", Profile: "claude", SessionID: "sess-claude-1", CLIHarness: "claude-code",
		Model: core.ModelInfo{Provider: "anthropic", Name: "claude-opus", Capabilities: []string{"code_edit", "shell"}},
		Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Spawn parent-hosted Claude subagent.
	_, err = store.AgentRegister(ctx, core.AgentRegisterRequest{
		AgentID: "a52b681e092b1e1ad", Profile: "sub1", SessionID: "sess-claude-1",
		AgentTier: core.TierWorker, ParentAgentID: claudeOrch.Agent.AgentID, CLIHarness: "claude-code",
		Model: core.ModelInfo{Provider: "anthropic", Name: "claude-opus"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Submit backend job from agy -> routes to claude and writes ORIGIN_RELAY to agy!
	_, err = store.JobSubmit(ctx, core.JobSubmitRequest{
		RequestID: "hk-1", OriginProfile: agyOrch.Agent.Profile, OriginSessionID: agyOrch.Agent.SessionID,
		OriginAgentID: agyOrch.Agent.AgentID, Prompt: "Fix DB", IntentTags: []string{"backend"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = store.Close()

	// Fire Antigravity PreInvocation hook -> MUST return injectSteps with systemMessage="" + metadata.user_markdown!
	out.Reset()
	agyIn, _ := json.Marshal(map[string]any{"cwd": repoDir, "conversationId": "conv-agy-1", "invocationNum": 1})
	if err := HandleHook(ctx, "agy", "PreInvocation", bytes.NewReader(agyIn), &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `"user_markdown"`) || !strings.Contains(out.String(), `"systemMessage":""`) {
		t.Fatalf("expected 0-token user_markdown injectStep, got: %s", out.String())
	}

	// Fire Claude Code PostToolUse on Agent tool completion -> MUST auto-mark subagent a52b681e092b1e1ad DONE!
	out.Reset()
	claudeIn, _ := json.Marshal(map[string]any{
		"cwd": repoDir, "session_id": "sess-claude-1", "tool_name": "Agent",
		"tool_response": map[string]any{"agentId": "a52b681e092b1e1ad", "status": "completed"},
	})
	if err := HandleHook(ctx, "claude", "PostToolUse", bytes.NewReader(claudeIn), &out); err != nil {
		t.Fatal(err)
	}

	store2, err := core.Open(core.OpenOptions{SwarmHome: swarmHome})
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	agents, _ := store2.AgentList(ctx, core.AgentListFilter{AgentTier: core.TierWorker})
	if len(agents) != 1 || agents[0].Status != core.StatusDone {
		t.Fatalf("expected subagent auto-marked DONE by Claude Agent PostToolUse hook, got %+v", agents)
	}
}
