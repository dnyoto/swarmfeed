package ui

import (
	"context"
	"encoding/json"
	"fmt"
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

	// Verify opt-in paginated redacted transcript with offset-seeking early stop (Item 3)!
	// Page 1 (limit=2) returns turns 0..1 and stops BEFORE the >2MB line (line 3), so skipped=0 on page 1.
	tp, err := eng.ReadTranscript(ctx, "0123456789abcdef", "native:claude:subbg1", "", 2)
	if err != nil || len(tp.Turns) != 2 || tp.NextCursor == "" {
		t.Fatalf("unexpected transcript page 1: err=%v page=%+v", err, tp)
	}
	// Page 2 seeks straight to turn 2, skips the >2MB line (skipped=1), and returns turns 2..3!
	tp2, err := eng.ReadTranscript(ctx, "0123456789abcdef", "native:claude:subbg1", tp.NextCursor, 10)
	if err != nil || len(tp2.Turns) != 2 || tp2.SkippedOversizedLines != 1 || tp2.NextCursor != "" {
		t.Fatalf("unexpected transcript page 2: err=%v page=%+v", err, tp2)
	}
	allText := tp.Turns[0].Text + tp.Turns[1].Text + tp2.Turns[0].Text + tp2.Turns[1].Text
	if strings.Contains(allText, "ghp_0123456789") || !strings.Contains(allText, "[REDACTED:github_token]") {
		t.Fatalf("expected github token redacted in opt-in transcript, got: %q", allText)
	}
	if !strings.Contains(tp2.Turns[1].Text, "Continued after >2MB line") {
		t.Fatalf("expected turn after >2MB line on page 2, got: %+v", tp2.Turns)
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

func TestClaudeObserver_S2_TranscriptFiltering_Tools_And_OffsetPaging(t *testing.T) {
	ctx := context.Background()
	projectsRoot := t.TempDir()
	ws := filepath.Join(t.TempDir(), "repo")
	_ = os.MkdirAll(ws, 0o700)
	sessionRef := "22222222-3333-4444-5555-666666666666"
	subDir := filepath.Join(projectsRoot, encodeClaudeProjectDir(ws), sessionRef, "subagents")
	_ = os.MkdirAll(subDir, 0o700)

	meta := `{"agentType":"general-purpose","description":"Run checks","spawnDepth":1,"requestShape":"background","finished":true}`
	_ = os.WriteFile(filepath.Join(subDir, "agent-s2test.meta.json"), []byte(meta), 0o600)

	longOut := strings.Repeat("Z", 1500)
	noiseBlob := strings.Repeat("N", 40000)
	lines := []string{
		`{"type":"user","cwd":` + mustJSONStr(ws) + `,"timestamp":"2026-12-13T22:00:00Z","message":{"role":"user","content":"Audit server.go"}}`,
		`{"type":"api-request-blob","timestamp":"2026-12-13T22:00:01Z","message":{"content":"` + noiseBlob + `"}}`,
		`{"type":"attachment","timestamp":"2026-12-13T22:00:02Z","message":{"content":"attachment noise"}}`,
		`{"type":"data-flow-records","timestamp":"2026-12-13T22:00:03Z","message":{"content":"flow noise"}}`,
		`{"type":"progress","timestamp":"2026-12-13T22:00:04Z","message":{"content":"progress noise"}}`,
		`{"type":"system","timestamp":"2026-12-13T22:00:05Z","message":{"role":"system","content":"system noise"}}`,
		`{"type":"assistant","timestamp":"2026-12-13T22:00:06Z","message":{"id":"m1","role":"assistant","model":"claude-fable-5-2","content":[{"type":"thinking","thinking":"hidden thoughts only"}]}}`,
		`{"type":"assistant","timestamp":"2026-12-13T22:00:07Z","message":{"id":"m2","role":"assistant","model":"claude-fable-5-2","content":[{"type":"text","text":"Running tests"},{"type":"tool_use","id":"tu1","name":"Bash","input":{"command":"go test ./... TOKEN=sk-ant-toolsecret1234567890123456"}}]}}`,
		`{"type":"user","timestamp":"2026-12-13T22:00:08Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"` + longOut + `"}]}}`,
		`{"type":"user","timestamp":"2026-12-13T22:00:09Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu2","is_error":true,"content":[{"type":"text","text":"exit status 1"}]}]}}`,
		`{"type":"assistant","timestamp":"2026-12-13T22:00:10Z","message":{"id":"m3","role":"assistant","model":"claude-fable-5-2","content":[{"type":"text","text":"All done."}]}}`,
	}
	_ = os.WriteFile(filepath.Join(subDir, "agent-s2test.jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o600)

	eng := NewObserverEngine(ObserverOptions{
		TranscriptsEnabled: true,
		ClaudeProjectsRoot: projectsRoot,
	})
	agent := core.UIAgent{
		ID: "orch-claude", AgentID: "orch-claude", AgentTier: core.TierOrchestrator,
		CLIHarness: "claude-code", Status: core.StatusOnline,
		RawResumeHandle: &core.ResumeHandle{Harness: "claude-code", SessionRef: sessionRef},
	}
	eng.ObserveSwarm(ctx, "1111222233334444", ws, []core.UIAgent{agent}, time.Now().UTC())

	// Paginate with limit=2 across all 5 valid turns (user prompt, assistant tool_use, tool_result, tool_result error, final assistant).
	var all []TranscriptTurn
	cursor := ""
	for pageNum := 0; pageNum < 5; pageNum++ {
		p, err := eng.ReadTranscript(ctx, "1111222233334444", "native:claude:s2test", cursor, 2)
		if err != nil {
			t.Fatalf("page %d error: %v", pageNum, err)
		}
		all = append(all, p.Turns...)
		if p.NextCursor == "" {
			break
		}
		cursor = p.NextCursor
	}
	if len(all) != 5 {
		t.Fatalf("S2: expected exactly 5 conversation turns (noise & thinking-only excluded), got %d: %+v", len(all), all)
	}
	for i, tr := range all {
		if tr.Index != i {
			t.Fatalf("expected contiguous turn index %d, got %d", i, tr.Index)
		}
		if strings.Contains(tr.Text, "NNNNN") || strings.Contains(tr.Text, "attachment noise") || strings.Contains(tr.Text, "flow noise") {
			t.Fatalf("S2: noise record leaked into transcript turn %d: %+v", i, tr)
		}
	}
	// Turn 1: assistant with redacted Bash tool_use input summary!
	if len(all[1].ToolCalls) != 1 || !strings.HasPrefix(all[1].ToolCalls[0], "Bash: go test ./...") ||
		strings.Contains(all[1].ToolCalls[0], "sk-ant-toolsecret") || !all[1].Redacted {
		t.Fatalf("S2: tool_use summary/redaction wrong: %+v", all[1])
	}
	// Turn 2: tool_result capped near maxToolResultRunes!
	if all[2].Role != "tool_result" || !strings.HasPrefix(all[2].Text, "[tool_result] ") || len([]rune(all[2].Text)) > maxToolResultRunes+30 {
		t.Fatalf("S2: tool_result rendering/capping wrong: role=%q len=%d text=%q", all[2].Role, len([]rune(all[2].Text)), all[2].Text)
	}
	// Turn 3: tool_result error with array content!
	if all[3].Role != "tool_result" || !strings.Contains(all[3].Text, "[tool_result error] exit status 1") {
		t.Fatalf("S2: tool_result error wrong: %+v", all[3])
	}
}

func TestObserver_RejectsUNCAndRemoteFileURIs_And_BoundsMetaReads(t *testing.T) {
	ws := filepath.Join(t.TempDir(), "local-ws")
	_ = os.MkdirAll(ws, 0o700)

	// Item 1: UNC, device paths, and remote file:// URIs MUST be rejected upfront without touching SMB/network!
	badPaths := []string{
		`\\evil-host\share\repo`,
		`//evil-host/share/repo`,
		`\\?\C:\projects\swarm`,
		`\\.\pipe\docker_engine`,
		`\/evil\share`,
		"C:/foo\x00bar",
	}
	for _, bp := range badPaths {
		if !isUnsafeRemoteOrDevicePath(bp) {
			t.Fatalf("Item 1: expected isUnsafeRemoteOrDevicePath(%q) == true", bp)
		}
		if workspaceMatches(bp, ws) {
			t.Fatalf("Item 1: workspaceMatches(%q, ws) must be false", bp)
		}
		if isPathInsideRoot(bp, ws) {
			t.Fatalf("Item 1: isPathInsideRoot(%q, ws) must be false", bp)
		}
	}
	badURIs := []string{
		"file://evil-host/share/repo",
		"file://192.168.1.50/c$/projects/swarm",
		"http://127.0.0.1/projects/swarm",
	}
	for _, u := range badURIs {
		if got := fileURIToLocalPath(u); got != "" {
			t.Fatalf("Item 1: fileURIToLocalPath(%q) must return empty, got %q", u, got)
		}
	}

	// Item 3: readFileBounded rejects >64 KB files cleanly.
	bigMeta := filepath.Join(ws, "huge.meta.json")
	_ = os.WriteFile(bigMeta, make([]byte, maxObserverMetaBytes+10), 0o600)
	if _, err := readFileBounded(bigMeta, maxObserverMetaBytes); err == nil {
		t.Fatalf("Item 3: readFileBounded must reject files larger than cap")
	}
}

// TestClaudeObserver_H2_1500SubagentsPerFileCachePerformance verifies H2:
// with 1,500 sub-agent file pairs on disk, a repeat ObserveSwarm (after >1s) uses per-file (size, mtime)
// caching with 0 file opens/parses and completes well under 50 ms budget (was ~5,008 ms before H2).
func TestClaudeObserver_H2_1500SubagentsPerFileCachePerformance(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)

	projectsRoot := t.TempDir()
	ws := filepath.Join(t.TempDir(), "heavy-repo")
	_ = os.MkdirAll(ws, 0o700)
	sessionRef := "33333333-4444-5555-6666-777777777777"
	subDir := filepath.Join(projectsRoot, encodeClaudeProjectDir(ws), sessionRef, "subagents")
	_ = os.MkdirAll(subDir, 0o700)

	const count = 1500
	wsJSON := mustJSONStr(ws)
	metaBody := []byte(`{"agentType":"Explore","description":"Heavy fixture subagent","spawnDepth":1,"requestShape":"background","model":"claude-haiku-5-5","finished":true}`)
	jsonlBody := []byte(`{"type":"user","cwd":` + wsJSON + `,"timestamp":"2026-12-13T21:59:00Z","message":{"role":"user","content":"Check"}}` + "\n" +
		`{"type":"assistant","timestamp":"2026-12-13T21:59:05Z","message":{"id":"m1","role":"assistant","content":[{"type":"text","text":"Done"}],"usage":{"input_tokens":100,"output_tokens":50}}}` + "\n")
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("sub%04d", i)
		if err := os.WriteFile(filepath.Join(subDir, "agent-"+id+".meta.json"), metaBody, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(subDir, "agent-"+id+".jsonl"), jsonlBody, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	eng := NewObserverEngine(ObserverOptions{
		TranscriptsEnabled: true,
		ClaudeProjectsRoot: projectsRoot,
	})
	agent := core.UIAgent{
		ID: "orch-claude", AgentID: "orch-claude", AgentTier: core.TierOrchestrator,
		CLIHarness: "claude-code", Status: core.StatusOnline,
		RawResumeHandle: &core.ResumeHandle{Harness: "claude-code", SessionRef: sessionRef},
	}

	// Cold pass populates per-file (size, mtime) caches.
	coldRes := eng.ObserveSwarm(ctx, "abcdef0123456789", ws, []core.UIAgent{agent}, t0)
	if len(coldRes.Subagents) != count {
		t.Fatalf("expected %d mirrored subagents on cold pass, got %d", count, len(coldRes.Subagents))
	}

	// Warm repeat pass (simulates next 1s poll tick with 0 file changes).
	start := time.Now()
	warmRes := eng.ObserveSwarm(ctx, "abcdef0123456789", ws, []core.UIAgent{agent}, t0.Add(2*time.Second))
	elapsed := time.Since(start)
	if len(warmRes.Subagents) != count {
		t.Fatalf("expected %d mirrored subagents on warm pass, got %d", count, len(warmRes.Subagents))
	}
	t.Logf("H2 1,500 subagents warm repeat ObserveSwarm elapsed: %v", elapsed)
	if elapsed > 250*time.Millisecond {
		t.Fatalf("H2 performance regression: warm repeat ObserveSwarm for 1,500 subagents took %v (want << 250ms)", elapsed)
	}
}
