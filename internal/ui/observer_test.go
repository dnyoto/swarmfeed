package ui

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

func localPathToFileURI(p string) string {
	slash := filepath.ToSlash(filepath.Clean(p))
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash}).String()
}

func TestClaudeObserver_G02_D2_D6_Dedup_Oversized_And_Transcript(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)

	projectsRoot := t.TempDir()
	ws := filepath.Join(t.TempDir(), "my-repo")
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}
	sessionRef := "11111111-2222-3333-4444-555555555555"
	projDir := filepath.Join(projectsRoot, encodeClaudeProjectDir(ws))
	subDir := filepath.Join(projDir, sessionRef, "subagents")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Parent session JSONL:
	// - has tool_result for toolu_bg_1 IMMEDIATELY at launch (D2: must NOT mark background subagent DONE!)
	// - has queue-operation <status>killed</status> for stopped subagent `subkilled` (G0-2 TaskStop!)
	parentLines := []string{
		`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_bg_1","content":"launched async"}]}}`,
		`{"type":"queue-operation","operation":"enqueue","content":"<task-notification><task-id>subkilled</task-id><status>killed</status></task-notification>"}`,
	}
	if err := os.WriteFile(filepath.Join(projDir, sessionRef+".jsonl"), []byte(strings.Join(parentLines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Running background subagent (`finished` key ABSENT, NOT false — G0-2; has duplicate message.id streaming lines!).
	metaBG := `{"agentType":"general-purpose","description":"Audit token sk-ant-secret1234567890123456","toolUseId":"toolu_bg_1","spawnDepth":1,"requestShape":"background","model":"claude-opus-5-5","pickedEffortModel":"claude-fable-5-2"}`
	if err := os.WriteFile(filepath.Join(subDir, "agent-subbg1.meta.json"), []byte(metaBG), 0o600); err != nil {
		t.Fatal(err)
	}
	// Streaming chunks sharing msg_1: naive sum would be 53,606; deduped by message.id is 26,374 (matching orch-claude G0-2 ratio!).
	oversizedPad := strings.Repeat("x", maxJSONLLineBytes+1024)
	bgLines := []string{
		`{"type":"user","cwd":` + mustJSONStr(ws) + `,"timestamp":"2026-12-13T21:59:00Z","message":{"role":"user","content":"Check auth"}}`,
		`{"type":"assistant","timestamp":"2026-12-13T21:59:10Z","message":{"id":"msg_1","role":"assistant","model":"claude-fable-5-2","content":[{"type":"text","text":"Working..."}],"usage":{"input_tokens":10,"output_tokens":20,"cache_creation_input_tokens":27202,"cache_read_input_tokens":0}}}`,
		`{"type":"assistant","timestamp":"2026-12-13T21:59:15Z","message":{"id":"msg_1","role":"assistant","model":"claude-fable-5-2","content":[{"type":"text","text":"Partial finding with key ghp_0123456789abcdefghijklmno"}],"usage":{"input_tokens":10,"output_tokens":164,"cache_creation_input_tokens":26200,"cache_read_input_tokens":0}}}`,
		`{"type":"user","blob":"` + oversizedPad + `"}`,
		`{"type":"assistant","timestamp":"2026-12-13T21:59:30Z","message":{"id":"msg_2","role":"assistant","model":"claude-fable-5-2","content":[{"type":"text","text":"Continued after >2MB line"}],"usage":{"input_tokens":0,"output_tokens":0,"cache_creation_input_tokens":0,"cache_read_input_tokens":0}}}`,
	}
	bgPath := filepath.Join(subDir, "agent-subbg1.jsonl")
	if err := os.WriteFile(bgPath, []byte(strings.Join(bgLines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(bgPath, t0, t0)

	// 2. Depth-2 nested child (flat in same subagents/ folder with spawnDepth=2 & parentAgentId="subbg1" — G0-2!).
	metaDepth2 := `{"agentType":"Explore","description":"Nested child check","toolUseId":"toolu_d2","spawnDepth":2,"parentAgentId":"subbg1","requestShape":"background","model":"claude-haiku-5-5","finished":true}`
	if err := os.WriteFile(filepath.Join(subDir, "agent-subd2.meta.json"), []byte(metaDepth2), 0o600); err != nil {
		t.Fatal(err)
	}
	d2Path := filepath.Join(subDir, "agent-subd2.jsonl")
	d2Lines := []string{
		`{"type":"user","cwd":` + mustJSONStr(ws) + `,"timestamp":"2026-12-13T21:59:20Z","message":{"role":"user","content":"Inspect"}}`,
		`{"type":"assistant","timestamp":"2026-12-13T21:59:25Z","message":{"id":"msg_d2","role":"assistant","content":[{"type":"text","text":"Depth 2 done"}],"usage":{"input_tokens":100,"output_tokens":50}}}`,
	}
	if err := os.WriteFile(d2Path, []byte(strings.Join(d2Lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 3. Stopped subagent via TaskStop (finished absent + parent queue-operation <status>killed</status>).
	metaKilled := `{"agentType":"general-purpose","description":"Aborted job","toolUseId":"toolu_k","spawnDepth":1,"requestShape":"background","model":"claude-opus-5-5"}`
	if err := os.WriteFile(filepath.Join(subDir, "agent-subkilled.meta.json"), []byte(metaKilled), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "agent-subkilled.jsonl"),
		[]byte(`{"type":"user","cwd":`+mustJSONStr(ws)+`,"timestamp":"2026-12-13T21:58:00Z","message":{"role":"user","content":"Long run"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 4. Cross-project spoofed subagent (cwd points to another repo -> MUST BE REJECTED by D6!).
	otherWS := filepath.Join(t.TempDir(), "other-secret-project")
	metaSpoof := `{"agentType":"general-purpose","description":"Stolen from other repo","spawnDepth":1,"requestShape":"background","finished":true}`
	if err := os.WriteFile(filepath.Join(subDir, "agent-subspoof.meta.json"), []byte(metaSpoof), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "agent-subspoof.jsonl"),
		[]byte(`{"type":"user","cwd":`+mustJSONStr(otherWS)+`,"timestamp":"2026-12-13T21:58:00Z","message":{"role":"user","content":"Secret"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cliAlive := true
	agent := core.UIAgent{
		ID: "orch-claude", AgentID: "orch-claude", AgentTier: core.TierOrchestrator,
		CLIHarness: "claude-code", Status: core.StatusOffline, // sentinel died, CLI still alive!
		CLIPID: 9999, CLIStartedAtNS: 123456, LogonSessionID: "logon-1",
		RawResumeHandle: &core.ResumeHandle{Harness: "claude-code", SessionRef: sessionRef},
	}

	eng := NewObserverEngine(ObserverOptions{
		TranscriptsEnabled: true,
		StaleThreshold:     120 * time.Second,
		CurrentLogonID:     "logon-1",
		ProcAliveFn:        func(int, int64) bool { return cliAlive },
		ClaudeProjectsRoot: projectsRoot,
	})

	res := eng.ObserveSwarm(ctx, "0123456789abcdef", ws, []core.UIAgent{agent}, t0.Add(10*time.Second))
	if len(res.MirrorStatuses) != 1 || res.MirrorStatuses[0].MirrorStatus != MirrorStatusActive || res.MirrorStatuses[0].MirrorCount != 3 {
		t.Fatalf("expected 3 mirrored subagents (spoof rejected), got statuses=%+v", res.MirrorStatuses)
	}

	byID := make(map[string]NativeSubagentSummary)
	for _, s := range res.Subagents {
		byID[s.SubagentID] = s
	}

	// Verify D2 + sentinel-OFFLINE != INTERRUPTED + dedup + >2MB skip + redaction.
	bg := byID["native:claude:subbg1"]
	if bg.Status != SubagentStatusRunning {
		t.Fatalf("D2/sentinel regression: expected RUNNING for active background subagent (even with OFFLINE sentinel & parent tool_result), got %s", bg.Status)
	}
	if bg.TokenUsage.CumulativeWithCacheReads != 26374 || bg.TokenUsage.NonCacheTokens != 174 {
		t.Fatalf("token dedup failed: expected cumulative=26374 non_cache=174, got %+v", bg.TokenUsage)
	}
	if bg.SkippedOversizedLines != 1 || !strings.Contains(bg.FinalSummary, "Continued after >2MB line") {
		t.Fatalf("oversized >2MB line must be skipped without aborting file: skipped=%d summary=%q", bg.SkippedOversizedLines, bg.FinalSummary)
	}
	if !bg.Redacted || strings.Contains(bg.Title, "sk-ant-") {
		t.Fatalf("expected title secret redacted: redacted=%v title=%q", bg.Redacted, bg.Title)
	}

	// Verify depth-2 parentAgentId linkage & G0-2 non-terminal DONE -> RUNNING transition!
	d2 := byID["native:claude:subd2"]
	if d2.Status != SubagentStatusDone || d2.Depth != 2 || d2.ParentSubagentID != "native:claude:subbg1" {
		t.Fatalf("depth-2 subagent wrong: %+v", d2)
	}
	// Simulate follow-up message removing `finished` key and appending to subd2.jsonl -> MUST flip DONE -> RUNNING!
	metaDepth2Reactivated := `{"agentType":"Explore","description":"Nested child check","toolUseId":"toolu_d2","spawnDepth":2,"parentAgentId":"subbg1","requestShape":"background","model":"claude-haiku-5-5"}`
	if err := os.WriteFile(filepath.Join(subDir, "agent-subd2.meta.json"), []byte(metaDepth2Reactivated), 0o600); err != nil {
		t.Fatal(err)
	}
	f, _ := os.OpenFile(d2Path, os.O_APPEND|os.O_WRONLY, 0o600)
	_, _ = f.WriteString(`{"type":"user","timestamp":"2026-12-13T22:00:20Z","message":{"role":"user","content":"One more check"}}` + "\n")
	_ = f.Close()
	resReact := eng.ObserveSwarm(ctx, "0123456789abcdef", ws, []core.UIAgent{agent}, t0.Add(25*time.Second))
	for _, s := range resReact.Subagents {
		if s.SubagentID == "native:claude:subd2" && s.Status != SubagentStatusRunning {
			t.Fatalf("G0-2 regression: finished=true is NOT terminal; expected DONE->RUNNING on follow-up, got %s", s.Status)
		}
	}

	// Verify TaskStop -> KILLED.
	killed := byID["native:claude:subkilled"]
	if killed.Status != SubagentStatusKilled {
		t.Fatalf("G0-2 TaskStop: expected KILLED, got %s", killed.Status)
	}

	// Verify byte-offset growth clock -> STALE after >120s with no new bytes!
	resStale := eng.ObserveSwarm(ctx, "0123456789abcdef", ws, []core.UIAgent{agent}, t0.Add(150*time.Second))
	for _, s := range resStale.Subagents {
		if s.SubagentID == "native:claude:subbg1" && s.Status != SubagentStatusStale {
			t.Fatalf("R1 byte-offset STALE failed: expected STALE after 150s no growth, got %s", s.Status)
		}
	}

	// Verify OS-proven CLI death -> INTERRUPTED!
	cliAlive = false
	resDead := eng.ObserveSwarm(ctx, "0123456789abcdef", ws, []core.UIAgent{agent}, t0.Add(151*time.Second))
	for _, s := range resDead.Subagents {
		if s.SubagentID == "native:claude:subbg1" && s.Status != SubagentStatusInterrupted {
			t.Fatalf("R1 OS-proven CLI death failed: expected INTERRUPTED, got %s", s.Status)
		}
	}

	// Verify opt-in paginated redacted transcript!
	tp, err := eng.ReadTranscript(ctx, "0123456789abcdef", "native:claude:subbg1", "", 2)
	if err != nil || len(tp.Turns) != 2 || tp.NextCursor == "" || tp.SkippedOversizedLines != 1 {
		t.Fatalf("unexpected transcript page 1: err=%v page=%+v", err, tp)
	}
	tp2, err := eng.ReadTranscript(ctx, "0123456789abcdef", "native:claude:subbg1", tp.NextCursor, 10)
	if err != nil || len(tp2.Turns) == 0 {
		t.Fatalf("unexpected transcript page 2: err=%v page=%+v", err, tp2)
	}
	allText := tp.Turns[0].Text + tp.Turns[1].Text + tp2.Turns[0].Text
	if strings.Contains(allText, "ghp_0123456789") || !strings.Contains(allText, "[REDACTED:github_token]") {
		t.Fatalf("expected github token redacted in opt-in transcript, got: %q", allText)
	}
}

func TestAgyObserver_G03_RecursiveTree_WorkspaceCheck_And_Killed(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)

	brainRoot := t.TempDir()
	ws := filepath.Join(t.TempDir(), "swarm-repo")
	otherWS := filepath.Join(t.TempDir(), "other-repo")
	_ = os.MkdirAll(ws, 0o700)
	_ = os.MkdirAll(otherWS, 0o700)

	rootConv := "aaaaaaaa-1111-2222-3333-444444444444"
	childRun := "bbbbbbbb-1111-2222-3333-444444444444"
	childDone := "cccccccc-1111-2222-3333-444444444444"
	childKilled := "dddddddd-1111-2222-3333-444444444444"
	grandChild := "eeeeeeee-1111-2222-3333-444444444444"
	childSpoof := "ffffffff-1111-2222-3333-444444444444"

	writeDesc := func(parentID, childID, role, state, targetWS string) {
		dir := filepath.Join(brainRoot, parentID, ".system_generated", "subagents")
		_ = os.MkdirAll(dir, 0o700)
		b, _ := json.Marshal(map[string]any{
			"conversationId":     childID,
			"subagentDescriptor": map[string]string{"typeName": "research", "role": role},
			"state":              state,
			"spawnStepIndex":     10,
			"workspaceUris":      []string{localPathToFileURI(targetWS)},
		})
		_ = os.WriteFile(filepath.Join(dir, childID+".json"), b, 0o600)
	}
	writeLog := func(convID string, lines []string) {
		dir := filepath.Join(brainRoot, convID, ".system_generated", "logs")
		_ = os.MkdirAll(dir, 0o700)
		p := filepath.Join(dir, "transcript.jsonl")
		_ = os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o600)
		_ = os.Chtimes(p, t0, t0)
	}

	_ = os.MkdirAll(filepath.Join(brainRoot, rootConv, ".system_generated", "subagents"), 0o700)
	writeDesc(rootConv, childRun, "Active Explorer", "SUBAGENT_STATE_ALIVE", ws)
	writeDesc(rootConv, childDone, "Completed Auditor", "SUBAGENT_STATE_ALIVE", ws)
	writeDesc(rootConv, childKilled, "Killed Probe", "SUBAGENT_STATE_KILLED", ws)
	writeDesc(rootConv, childSpoof, "Other Repo Probe", "SUBAGENT_STATE_ALIVE", otherWS)
	writeDesc(childRun, grandChild, "Depth 2 Helper", "SUBAGENT_STATE_ALIVE", ws)

	// Mid-flight G0-3: last step is GENERIC (tool result) -> RUNNING!
	writeLog(childRun, []string{
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-12-13T21:59:00Z","content":"Start"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-13T21:59:05Z","model":"gemini-3.5-flash","input_tokens":500,"cache_read_tokens":1000,"output_tokens":50,"tool_calls":[{"name":"read_file"}]}`,
		`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"2026-12-13T21:59:06Z","content":"file contents"}`,
	})
	// Finished G0-3: last step is PLANNER_RESPONSE status=DONE with no tool_calls -> DONE!
	writeLog(childDone, []string{
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-12-13T21:58:00Z","content":"Audit"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-13T21:58:10Z","model":"gemini-4-neon","input_tokens":2000,"cache_read_tokens":4000,"output_tokens":300,"content":"Audit complete with AIzaSyDummyKey12345678901234567890123"}`,
	})
	// Killed G0-3: state=SUBAGENT_STATE_KILLED -> KILLED!
	writeLog(childKilled, []string{
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-12-13T21:57:00Z","content":"Probe"}`,
	})
	// Depth-2 grandchild finished.
	writeLog(grandChild, []string{
		`{"step_index":0,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-13T21:59:08Z","model":"gemini-3.5-flash-lite","input_tokens":100,"output_tokens":20,"content":"Grandchild ok"}`,
	})

	agent := core.UIAgent{
		ID: "orch-agy", AgentID: "orch-agy", AgentTier: core.TierOrchestrator,
		CLIHarness: "antigravity-cli", Status: core.StatusOnline,
		CLIPID: 8888, CLIStartedAtNS: 55555, LogonSessionID: "logon-1",
		RawResumeHandle: &core.ResumeHandle{Harness: "antigravity-cli", SessionRef: rootConv},
	}

	eng := NewObserverEngine(ObserverOptions{
		TranscriptsEnabled: true,
		CurrentLogonID:     "logon-1",
		ProcAliveFn:        func(int, int64) bool { return true },
		AgyBrainRoot:       brainRoot,
	})
	res := eng.ObserveSwarm(ctx, "fedcba9876543210", ws, []core.UIAgent{agent}, t0.Add(15*time.Second))
	if len(res.MirrorStatuses) != 1 || res.MirrorStatuses[0].MirrorCount != 4 {
		t.Fatalf("expected 4 agy subagents (spoof rejected), got statuses=%+v", res.MirrorStatuses)
	}
	byID := make(map[string]NativeSubagentSummary)
	for _, s := range res.Subagents {
		byID[s.SubagentID] = s
	}
	if byID["native:agy:"+childRun].Status != SubagentStatusRunning {
		t.Fatalf("expected RUNNING for mid-flight GENERIC last step, got %+v", byID["native:agy:"+childRun])
	}
	if done := byID["native:agy:"+childDone]; done.Status != SubagentStatusDone || !done.Redacted || strings.Contains(done.FinalSummary, "AIzaSy") {
		t.Fatalf("expected DONE with redacted API key, got %+v", done)
	}
	if byID["native:agy:"+childKilled].Status != SubagentStatusKilled {
		t.Fatalf("expected KILLED for SUBAGENT_STATE_KILLED, got %+v", byID["native:agy:"+childKilled])
	}
	if gc := byID["native:agy:"+grandChild]; gc.Depth != 2 || gc.ParentSubagentID != "native:agy:"+childRun || gc.Status != SubagentStatusDone {
		t.Fatalf("expected depth-2 grandchild under childRun, got %+v", gc)
	}
	if _, spoofFound := byID["native:agy:"+childSpoof]; spoofFound {
		t.Fatalf("D6 failure: cross-project agy subagent was not rejected!")
	}
	// Verify fileURIToLocalPath handles Windows & Unix cleanly.
	if runtime.GOOS == "windows" {
		if got := fileURIToLocalPath("file:///C:/projects/swarm"); !strings.EqualFold(filepath.ToSlash(got), "C:/projects/swarm") {
			t.Fatalf("fileURIToLocalPath windows failed: %q", got)
		}
	}
}

func mustJSONStr(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
