package core

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPhase1_AdaptersFourCLIsAndTrustBoundary(t *testing.T) {
	// Isolate SWARM_GLOBAL_HOME so test never reads host user config.
	gHome := t.TempDir()
	t.Setenv("SWARM_GLOBAL_HOME", gHome)

	// 1. All 4 required built-in adapters must resolve and produce exact argv slices (reflect.DeepEqual, not substring).
	cases := []struct {
		harness    string
		mode       string
		sessionRef string
		wantArgv   []string
	}{
		{"claude-code", "interactive", "550e8400-e29b-41d4-a716-446655440000", []string{"claude", "--resume=550e8400-e29b-41d4-a716-446655440000", "hello"}},
		{"claude-code", "headless", "550e8400-e29b-41d4-a716-446655440000", []string{"claude", "-p", "--resume=550e8400-e29b-41d4-a716-446655440000", "--output-format", "json", "--", "hello"}},
		{"claude-code", "fresh", "", []string{"claude", "hello"}},
		{"antigravity-cli", "interactive", "01234567-89ab-4cde-8f01-23456789abcd", []string{"agy", "--resume=01234567-89ab-4cde-8f01-23456789abcd", "-i", "hello"}},
		{"antigravity-cli", "headless", "01234567-89ab-4cde-8f01-23456789abcd", []string{"agy", "--resume=01234567-89ab-4cde-8f01-23456789abcd", "--output-format", "json", "-p", "hello"}},
		{"antigravity-cli", "fresh", "", []string{"agy", "-i", "hello"}},
		{"copilot-cli", "interactive", "cop-sess-12345678", []string{"copilot", "--resume=cop-sess-12345678", "-i", "hello"}},
		{"copilot-cli", "headless", "cop-sess-12345678", []string{"copilot", "--resume=cop-sess-12345678", "-p", "hello"}},
		{"copilot-cli", "fresh", "", []string{"copilot", "-i", "hello"}},
		{"codex-cli", "interactive", "codex-thread-87654321", []string{"codex", "resume", "codex-thread-87654321", "hello"}},
		{"codex-cli", "headless", "codex-thread-87654321", []string{"codex", "exec", "resume", "codex-thread-87654321", "hello"}},
		{"codex-cli", "fresh", "", []string{"codex", "hello"}},
	}
	for _, tc := range cases {
		a, err := ResolveAdapter(tc.harness)
		if err != nil {
			t.Fatalf("ResolveAdapter(%q) failed: %v", tc.harness, err)
		}
		argv, err := a.BuildArgv(tc.mode, tc.sessionRef, "hello")
		if err != nil {
			t.Fatalf("%s/%s BuildArgv failed: %v", tc.harness, tc.mode, err)
		}
		if !reflect.DeepEqual(argv, tc.wantArgv) {
			t.Fatalf("%s/%s exact argv mismatch:\n  want: %#v\n   got: %#v", tc.harness, tc.mode, tc.wantArgv, argv)
		}
	}

	// 2. X1: Flag-injection session_ref (leading '-') and shell-injection refs MUST be rejected across all adapters!
	claudeA, _ := ResolveAdapter("claude-code")
	codexA, _ := ResolveAdapter("codex-cli")
	for _, badRef := range []string{
		"--dangerously-skip-permissions",
		"--dangerously-bypass-approvals-and-sandbox",
		"-r12345678",
		"_leading_underscore",
		"abc; rm -rf /",
	} {
		if _, err := claudeA.BuildArgv("interactive", badRef, "hello"); !IsReason(err, "INVALID_RESUME_HANDLE") {
			t.Fatalf("X1: claude BuildArgv must reject %q, got: %v", badRef, err)
		}
		if _, err := codexA.BuildArgv("interactive", badRef, "hello"); !IsReason(err, "INVALID_RESUME_HANDLE") {
			t.Fatalf("X1: codex BuildArgv must reject %q, got: %v", badRef, err)
		}
	}

	// X2: BuildRecoveryPrompt must be 100% static (no agent_id/profile interpolation).
	p1 := BuildRecoveryPrompt(false)
	p2 := BuildRecoveryPrompt(true)
	if !strings.Contains(p1, "SWARM_RECOVER_AGENT_ID") || !strings.Contains(p2, "SWARM_RECOVER_PROFILE") {
		t.Fatalf("X2: static recovery prompt must reference env vars, got:\n%s\n%s", p1, p2)
	}

	// 3. Verified bypass env scrubbing (COPILOT_ALLOW_ALL scrubbed unless global allow_unsafe_env=true).
	copA, _ := ResolveAdapter("copilot-cli")
	env := []string{"PATH=/usr/bin", "COPILOT_ALLOW_ALL=1", "HOME=/tmp"}
	scrubbed := copA.ScrubEnv(env, false)
	for _, kv := range scrubbed {
		if strings.HasPrefix(kv, "COPILOT_ALLOW_ALL=") {
			t.Fatalf("COPILOT_ALLOW_ALL must be scrubbed by default")
		}
	}
	kept := copA.ScrubEnv(env, true)
	if len(kept) != len(env) {
		t.Fatalf("expected env preserved when allowUnsafe=true")
	}

	// 4. B4 Tier 2 trust boundary: unknown harness rejected unless approved:true in SWARM_GLOBAL_HOME/recovery.json!
	if _, err := ResolveAdapter("my-custom-cli"); !IsReason(err, "UNSUPPORTED_HARNESS") {
		t.Fatalf("expected UNSUPPORTED_HARNESS for unapproved custom CLI, got: %v", err)
	}
	// Unapproved entry must still be rejected.
	cfgUnapproved := GlobalRecoveryConfig{
		CustomAdapters: map[string]GlobalCustomAdapter{
			"my-custom-cli": {Binary: "mycli", ResumeArgs: []string{"--resume", "{{session_ref}}"}, Approved: false},
			"bad-shell-cli": {Binary: "mycli; calc.exe", ResumeArgs: []string{"{{session_ref}}"}, Approved: true},
			"good-custom":   {Binary: "goodcli", ResumeArgs: []string{"--id", "{{session_ref}}", "{{prompt}}"}, FreshArgs: []string{"--new", "{{prompt}}"}, Approved: true},
		},
	}
	b, _ := json.Marshal(cfgUnapproved)
	if err := os.WriteFile(filepath.Join(gHome, "recovery.json"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveAdapter("my-custom-cli"); !IsReason(err, "UNSUPPORTED_HARNESS") {
		t.Fatalf("unapproved custom adapter must be rejected, got: %v", err)
	}
	if _, err := ResolveAdapter("bad-shell-cli"); !IsReason(err, "INVALID_ADAPTER") {
		t.Fatalf("custom adapter with shell metacharacters in binary must be rejected, got: %v", err)
	}
	goodA, err := ResolveAdapter("good-custom")
	if err != nil {
		t.Fatalf("approved custom adapter failed: %v", err)
	}
	argv, err := goodA.BuildArgv("interactive", "sess-12345678", "go")
	if err != nil || strings.Join(argv, "|") != "goodcli|--id|sess-12345678|go" {
		t.Fatalf("unexpected custom argv: %v err=%v", argv, err)
	}
}

func TestPhase1_ClassificationAllSixStatesAndOptInFlags(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := openTestStore(t, clk, nil)
	t.Setenv("SWARM_GLOBAL_HOME", t.TempDir())

	// Register 7 orchestrators representing every R1/R2 classification state:
	// 1. a-alive: CLI alive + sentinel alive
	// 2. a-sentonly: CLI alive + sentinel dead + stale heartbeat
	// 3. a-crashed-hard: CLI dead + shutdown_reason="" + valid session_ref
	// 4. a-crashed-reboot: CLI dead + shutdown_reason="signal" + DIFFERENT logon_session_id
	// 5. a-closed: CLI dead + shutdown_reason="signal" + SAME logon_session_id
	// 6. a-stopped: DONE + shutdown_reason="intentional"
	// 7. a-dormant: DORMANT
	// 8. a-unknown: cli_pid==0 (migrated legacy row) + stale heartbeat
	// 9. a-missingref: crashed hard, NO resume_handle -> unresolved (or launch-fresh with --allow-fresh)
	reg := func(id, profile, harness, sessRef string, cliPID int, cliStart int64, logon string) {
		var rh *ResumeHandle
		if sessRef != "" {
			rh = &ResumeHandle{Harness: harness, SessionRef: sessRef}
		}
		_, err := s.AgentRegister(ctx, AgentRegisterRequest{
			AgentID: id, Profile: profile, SessionID: "s-" + id, CLIHarness: harness,
			ResumeHandle: rh, CLIPID: cliPID, CLIStartedAtNS: cliStart, LogonSessionID: logon,
			Model: ModelInfo{Provider: "test", Name: "m", Capabilities: []string{"code_edit"}},
		})
		if err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}

	reg("a-alive", "p1", "claude-code", "11111111-1111-1111-1111-111111111111", 1001, 5000, "logon-cur")
	reg("a-sentonly", "p2", "antigravity-cli", "22222222-2222-2222-2222-222222222222", 1002, 5000, "logon-cur")
	reg("a-crashed-hard", "p3", "claude-code", "33333333-3333-3333-3333-333333333333", 1003, 5000, "logon-cur")
	reg("a-crashed-reboot", "p4", "copilot-cli", "44444444-4444-4444-4444-444444444444", 1004, 5000, "logon-old")
	reg("a-closed", "p5", "codex-cli", "55555555-5555-5555-5555-555555555555", 1005, 5000, "logon-cur")
	reg("a-stopped", "p6", "claude-code", "66666666-6666-6666-6666-666666666666", 1006, 5000, "logon-cur")
	reg("a-dormant", "p7", "claude-code", "77777777-7777-7777-7777-777777777777", 1007, 5000, "logon-cur")
	reg("a-unknown", "p8", "claude-code", "88888888-8888-8888-8888-888888888888", 0, 0, "logon-cur")
	reg("a-missingref", "p9", "copilot-cli", "", 1009, 5000, "logon-cur")

	// Set sentinel PIDs and terminal states.
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "a-alive", SentinelPID: 2001, SentinelStartedAtNS: 5000})
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "a-crashed-reboot", Status: StatusOffline, ShutdownReason: ShutdownReasonSignal})
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "a-closed", Status: StatusOffline, ShutdownReason: ShutdownReasonSignal})
	_, _ = s.AgentStop(ctx, "a-stopped")
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "a-dormant", Status: StatusDormant})

	// Advance 60s so heartbeats go stale (except a-alive which keeps heartbeating).
	clk.Advance(60 * time.Second)
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "a-alive", SentinelPID: 2001, SentinelStartedAtNS: 5000})

	alivePIDs := map[int]bool{1001: true, 2001: true, 1002: true}
	procFn := func(pid int, st int64) bool { return alivePIDs[pid] && st == 5000 }

	plan, err := s.PlanRecovery(ctx, RecoverOptions{
		CurrentLogonID: "logon-cur",
		ProcAliveFn:    procFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	byID := make(map[string]RecoverAgentPlan)
	for _, ap := range plan.Agents {
		byID[ap.AgentID] = ap
	}

	assertStateAction := func(id, wantState, wantAction string) {
		t.Helper()
		ap, ok := byID[id]
		if !ok {
			t.Fatalf("missing agent %s in plan", id)
		}
		if ap.State != wantState || ap.Action != wantAction {
			t.Fatalf("agent %s: want state=%s action=%s, got state=%s action=%s (reason=%q)",
				id, wantState, wantAction, ap.State, ap.Action, ap.Reason)
		}
	}

	assertStateAction("a-alive", RecoverStateAlive, RecoverActionSkip)
	assertStateAction("a-sentonly", RecoverStateSentinelOnly, RecoverActionRestartSentinel)
	assertStateAction("a-crashed-hard", RecoverStateCrashed, RecoverActionLaunch)
	assertStateAction("a-crashed-reboot", RecoverStateCrashed, RecoverActionLaunch)
	assertStateAction("a-closed", RecoverStateClosed, RecoverActionSkip)
	assertStateAction("a-stopped", RecoverStateStopped, RecoverActionSkip)
	assertStateAction("a-dormant", RecoverStateDormant, RecoverActionSkip)
	assertStateAction("a-unknown", RecoverStateUnknown, RecoverActionSkip)
	assertStateAction("a-missingref", RecoverStateCrashed, RecoverActionUnresolved)

	if plan.ToLaunch != 2 || plan.SentinelOnly != 1 || plan.Unresolved != 1 || plan.Skipped != 5 {
		t.Fatalf("unexpected plan totals: %+v", plan)
	}

	// Verify opt-in flags (--include-closed, --include-unknown, --include-done, --allow-fresh).
	planAll, err := s.PlanRecovery(ctx, RecoverOptions{
		IncludeClosed:  true,
		IncludeUnknown: true,
		IncludeDone:    true,
		AllowFresh:     true,
		CurrentLogonID: "logon-cur",
		ProcAliveFn:    procFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	byIDAll := make(map[string]RecoverAgentPlan)
	for _, ap := range planAll.Agents {
		byIDAll[ap.AgentID] = ap
	}
	if byIDAll["a-closed"].Action != RecoverActionLaunch ||
		byIDAll["a-unknown"].Action != RecoverActionLaunch ||
		byIDAll["a-stopped"].Action != RecoverActionLaunch ||
		byIDAll["a-missingref"].Action != RecoverActionLaunchFresh ||
		byIDAll["a-dormant"].Action != RecoverActionSkip {
		t.Fatalf("unexpected opt-in plan actions: closed=%s unknown=%s stopped=%s missingref=%s dormant=%s",
			byIDAll["a-closed"].Action, byIDAll["a-unknown"].Action, byIDAll["a-stopped"].Action,
			byIDAll["a-missingref"].Action, byIDAll["a-dormant"].Action)
	}
}

func TestPhase1_PrepareRecoveryLocksQuestionsAndTokenSecurity(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := openTestStore(t, clk, nil)
	t.Setenv("SWARM_GLOBAL_HOME", t.TempDir())

	// Register crashed owner (holding active_write_files) and surviving peer (holding a conflicting lock on file B).
	owner, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "owner-1", Profile: "claude-1", SessionID: "s-o", CLIHarness: "claude-code",
		ResumeHandle: &ResumeHandle{Harness: "claude-code", SessionRef: "aaaa1111-2222-3333-4444-555566667777"},
		CLIPID: 9001, CLIStartedAtNS: 7777, LogonSessionID: "logon-1",
		Model:       ModelInfo{Provider: "anthropic", Name: "m", Capabilities: []string{"code_edit"}},
		Role:        &RoleSpec{Source: RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
		Fingerprint: &ContextFingerprint{WorkState: WorkStateWorking, ActiveWriteFiles: []string{"fileA.go", "fileB.go"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "peer-1", Profile: "agy-1", SessionID: "s-p", CLIHarness: "antigravity-cli",
		ResumeHandle: &ResumeHandle{Harness: "antigravity-cli", SessionRef: "bbbb1111-2222-3333-4444-555566667777"},
		CLIPID: 9002, CLIStartedAtNS: 7777, LogonSessionID: "logon-1",
		Model: ModelInfo{Provider: "google", Name: "m", Capabilities: []string{"code_edit"}},
		Role:  &RoleSpec{Source: RoleHumanDefined, Title: "Frontend", Tags: []string{"frontend"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Owner owns a CONFIRMED shared job with an OPEN question (from owner needing human input).
	sub, err := s.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "rec-j1", OriginProfile: peer.Agent.Profile, OriginSessionID: peer.Agent.SessionID,
		OriginAgentID: peer.Agent.AgentID, Prompt: "Refactor DB", IntentTags: []string{"backend"}, WorkspaceMode: WorkspaceShared,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "rec-j1-c", JobID: sub.Job.JobID, AgentID: owner.Agent.AgentID,
		FencingToken: sub.Job.FencingToken, EventType: EventClaimed,
	}); err != nil {
		t.Fatal(err)
	}
	qUpd, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "rec-j1-q", JobID: sub.Job.JobID, AgentID: owner.Agent.AgentID,
		FencingToken: sub.Job.FencingToken, EventType: EventNeedsHumanInput,
		Summary: "Should we add an index?", Options: []string{"Yes", "No"},
	})
	if err != nil || qUpd.QuestionID == "" {
		t.Fatalf("question update failed: %v", err)
	}

	// Peer locks fileB.go while owner is crashed; advance 60s.
	wtRoot := filepath.Dir(s.SwarmHome)
	clk.Advance(60 * time.Second)
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: peer.Agent.AgentID})
	if _, err := s.LockAcquire(ctx, peer.Agent.AgentID, wtRoot, []string{"fileB.go"}, 60000); err != nil {
		t.Fatal(err)
	}

	// PrepareRecovery: owner-1 is dead, peer-1 is alive.
	procFn := func(pid int, st int64) bool { return pid == 9002 && st == 7777 }
	plan, err := s.PrepareRecovery(ctx, RecoverOptions{
		WorkspaceRoot:  wtRoot,
		CurrentLogonID: "logon-1",
		ProcAliveFn:    procFn,
		GraceDuration:  90 * time.Second,
	})
	if err != nil {
		t.Fatalf("PrepareRecovery failed: %v", err)
	}
	if plan.ToLaunch != 1 || plan.RecoveryGraceUntil == "" {
		t.Fatalf("expected 1 to launch and grace window set, got %+v", plan)
	}

	var ownerPlan RecoverAgentPlan
	for _, ap := range plan.Agents {
		if ap.AgentID == "owner-1" {
			ownerPlan = ap
		}
	}
	if ownerPlan.Token == "" {
		t.Fatalf("expected minted single-use launch token for owner-1")
	}
	if len(ownerPlan.LockConflicts) != 1 || ownerPlan.LockConflicts[0].Path != "fileB.go" || ownerPlan.LockConflicts[0].HolderAgentID != "peer-1" {
		t.Fatalf("expected quiet peer lock conflict on fileB.go, got %+v", ownerPlan.LockConflicts)
	}

	// Verify fileA.go WAS re-acquired by owner-1 (peer cannot lock it!).
	peerTryA, err := s.LockAcquire(ctx, peer.Agent.AgentID, wtRoot, []string{"fileA.go"}, 60000)
	if err != nil || len(peerTryA.ConflictHolders) != 1 || peerTryA.ConflictHolders[0].HolderAgentID != "owner-1" {
		t.Fatalf("expected fileA.go re-acquired by owner-1 during recovery, got %+v err=%v", peerTryA, err)
	}
	// Verify NO CONFLICT_ALERT board post was spammed for fileB.go!
	var conflictPosts int
	_ = s.DB.QueryRow("SELECT COUNT(*) FROM posts WHERE kind = ?", KindConflictAlert).Scan(&conflictPosts)
	if conflictPosts != 0 {
		t.Fatalf("recovery lock re-acquire must NOT spam CONFLICT_ALERT posts, got %d", conflictPosts)
	}

	// Verify SESSION_RECOVERED urgent inbox item carries full open question details and owned jobs!
	pull, err := s.FeedPull(ctx, FeedPullRequest{AgentID: "owner-1", Lane: LaneUrgent})
	if err != nil {
		t.Fatal(err)
	}
	foundRec := false
	for _, it := range pull.Items {
		if it.EventType == "SESSION_RECOVERED" {
			foundRec = true
			if !strings.Contains(it.Body, qUpd.QuestionID) || !strings.Contains(it.Body, "Should we add an index?") || !strings.Contains(it.Body, sub.Job.JobID) || !strings.Contains(it.Body, "fileB.go") {
				t.Fatalf("SESSION_RECOVERED missing full question/job/conflict payload:\n%s", it.Body)
			}
		}
	}
	if !foundRec {
		t.Fatalf("expected SESSION_RECOVERED urgent inbox item for owner-1")
	}

	// Verify sweeper respects recovery_grace_until set by PrepareRecovery (owner's CONFIRMED job NOT expired!).
	stSw, err := s.SweepOnce(ctx, "peer-sw", nil)
	if err != nil {
		t.Fatal(err)
	}
	if stSw.CrashRecoveries != 0 {
		t.Fatalf("expected 0 crash recoveries during PrepareRecovery grace window, got %d", stSw.CrashRecoveries)
	}

	// Token security checks:
	// 1. Cross-workspace CWD mismatch MUST be rejected (403) without consuming the token!
	if _, err := s.ConsumeRecoveryLaunch(ctx, ownerPlan.Token, filepath.Join(t.TempDir(), "other-repo")); !IsReason(err, "LAUNCH_CWD_MISMATCH") {
		t.Fatalf("expected 403 LAUNCH_CWD_MISMATCH, got: %v", err)
	}
	// 2. Valid consumption succeeds once!
	launch, err := s.ConsumeRecoveryLaunch(ctx, ownerPlan.Token, wtRoot)
	if err != nil {
		t.Fatalf("valid ConsumeRecoveryLaunch failed: %v", err)
	}
	if launch.AgentID != "owner-1" || launch.Harness != "claude-code" || launch.SessionRef != "aaaa1111-2222-3333-4444-555566667777" {
		t.Fatalf("unexpected launch payload: %+v", launch)
	}
	// 3. Second consumption MUST fail with 409 LAUNCH_TOKEN_ALREADY_USED!
	if _, err := s.ConsumeRecoveryLaunch(ctx, ownerPlan.Token, wtRoot); !IsReason(err, "LAUNCH_TOKEN_ALREADY_USED") {
		t.Fatalf("expected 409 LAUNCH_TOKEN_ALREADY_USED on replay, got: %v", err)
	}
	// 4. Unknown token -> 404.
	if _, err := s.ConsumeRecoveryLaunch(ctx, "rec-nonexistent", wtRoot); !IsReason(err, "LAUNCH_TOKEN_NOT_FOUND") {
		t.Fatalf("expected 404 LAUNCH_TOKEN_NOT_FOUND, got: %v", err)
	}
	// 5. Expired token -> 410.
	plan2, err := s.PrepareRecovery(ctx, RecoverOptions{
		WorkspaceRoot:  wtRoot,
		CurrentLogonID: "logon-1",
		ProcAliveFn:    procFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	var tok2 string
	for _, ap := range plan2.Agents {
		if ap.AgentID == "owner-1" {
			tok2 = ap.Token
		}
	}
	clk.Advance(DefaultLaunchTokenTTL + time.Second)
	if _, err := s.ConsumeRecoveryLaunch(ctx, tok2, wtRoot); !IsReason(err, "LAUNCH_TOKEN_EXPIRED") {
		t.Fatalf("expected 410 LAUNCH_TOKEN_EXPIRED, got: %v", err)
	}

	// 6. Concurrent ConsumeRecoveryLaunch race: 8 goroutines racing for ONE token -> EXACTLY 1 succeeds, 7 get 409!
	plan3, err := s.PrepareRecovery(ctx, RecoverOptions{
		WorkspaceRoot:  wtRoot,
		CurrentLogonID: "logon-1",
		ProcAliveFn:    procFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	var raceTok string
	for _, ap := range plan3.Agents {
		if ap.AgentID == "owner-1" {
			raceTok = ap.Token
		}
	}
	const racers = 8
	errs := make(chan error, racers)
	for i := 0; i < racers; i++ {
		go func() {
			_, err := s.ConsumeRecoveryLaunch(ctx, raceTok, wtRoot)
			errs <- err
		}()
	}
	wins, replays := 0, 0
	for i := 0; i < racers; i++ {
		e := <-errs
		if e == nil {
			wins++
		} else if IsReason(e, "LAUNCH_TOKEN_ALREADY_USED") {
			replays++
		} else {
			t.Fatalf("unexpected concurrent consume error: %v", e)
		}
	}
	if wins != 1 || replays != racers-1 {
		t.Fatalf("concurrent single-use token race violated: want 1 win / %d replays, got %d wins / %d replays",
			racers-1, wins, replays)
	}
}

func TestPhase1_X1ToX5_SecurityDoubleRecoverCleanExitAndReadOnlyV2(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := openTestStore(t, clk, nil)
	t.Setenv("SWARM_GLOBAL_HOME", t.TempDir())
	wtRoot := filepath.Dir(s.SwarmHome)

	// X1: Leading-hyphen session_ref MUST be rejected at AgentRegister!
	if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "x1-a", Profile: "claude-1", SessionID: "s1", CLIHarness: "claude-code",
		ResumeHandle: &ResumeHandle{Harness: "claude-code", SessionRef: "--dangerously-skip-permissions"},
		Model:        ModelInfo{Provider: "anthropic", Name: "m"},
	}); !IsReason(err, "INVALID_RESUME_HANDLE") {
		t.Fatalf("X1: AgentRegister must reject --dangerously-skip-permissions session_ref, got: %v", err)
	}

	// X2: Shell metacharacters in profile or agent_id MUST be rejected at AgentRegister!
	if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "x2-ok", Profile: "x&echo PWNED>pwned.txt&", SessionID: "s1", CLIHarness: "codex-cli",
		Model: ModelInfo{Provider: "openai", Name: "m"},
	}); !IsReason(err, "INVALID_ARGUMENT") {
		t.Fatalf("X2: AgentRegister must reject malicious profile, got: %v", err)
	}
	if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "-evil-agent", Profile: "ok-1", SessionID: "s1", CLIHarness: "claude-code",
		Model: ModelInfo{Provider: "anthropic", Name: "m"},
	}); !IsReason(err, "INVALID_ARGUMENT") {
		t.Fatalf("X2: AgentRegister must reject leading-hyphen agent_id, got: %v", err)
	}

	// Register a valid crashed agent + a cleanly-exited agent (X4).
	if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "x3-crashed", Profile: "claude-1", SessionID: "s1", CLIHarness: "claude-code",
		ResumeHandle: &ResumeHandle{Harness: "claude-code", SessionRef: "11112222-3333-4444-5555-666677778888"},
		CLIPID: 4001, CLIStartedAtNS: 9999, LogonSessionID: "logon-A",
		Model: ModelInfo{Provider: "anthropic", Name: "m"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "x4-clean", Profile: "agy-1", SessionID: "s2", CLIHarness: "antigravity-cli",
		ResumeHandle: &ResumeHandle{Harness: "antigravity-cli", SessionRef: "22223333-4444-5555-6666-777788889999"},
		CLIPID: 4002, CLIStartedAtNS: 9999, LogonSessionID: "logon-A",
		Model: ModelInfo{Provider: "google", Name: "m"},
	}); err != nil {
		t.Fatal(err)
	}
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "x4-clean", Status: StatusOffline, ShutdownReason: ShutdownReasonCleanExit})

	clk.Advance(60 * time.Second)
	deadFn := func(int, int64) bool { return false }

	// X4: Clean exit is classified as stopped (skipped by default).
	// X3: First PrepareRecovery mints 1 token for x3-crashed; second back-to-back PrepareRecovery sees 'recovering' and mints 0!
	p1, err := s.PrepareRecovery(ctx, RecoverOptions{WorkspaceRoot: wtRoot, CurrentLogonID: "logon-A", ProcAliveFn: deadFn})
	if err != nil {
		t.Fatal(err)
	}
	if p1.ToLaunch != 1 {
		t.Fatalf("expected 1 to launch (x3-crashed only; x4-clean stopped), got %+v", p1)
	}
	var tok1 string
	for _, ap := range p1.Agents {
		if ap.AgentID == "x3-crashed" {
			tok1 = ap.Token
		}
		if ap.AgentID == "x4-clean" && (ap.State != RecoverStateStopped || ap.Action != RecoverActionSkip) {
			t.Fatalf("X4: expected clean exit classified as stopped/skip, got %+v", ap)
		}
	}

	p2, err := s.PrepareRecovery(ctx, RecoverOptions{WorkspaceRoot: wtRoot, CurrentLogonID: "logon-A", ProcAliveFn: deadFn})
	if err != nil {
		t.Fatal(err)
	}
	if p2.ToLaunch != 0 {
		t.Fatalf("X3: back-to-back PrepareRecovery must NOT mint a second token, got ToLaunch=%d (%+v)", p2.ToLaunch, p2.Agents)
	}
	for _, ap := range p2.Agents {
		if ap.AgentID == "x3-crashed" && ap.State != RecoverStateRecovering {
			t.Fatalf("X3: expected state=recovering on back-to-back recover, got %+v", ap)
		}
	}

	// X3 consume-time liveness guard: if x3-crashed is now alive, consume MUST reject with 409 AGENT_ALREADY_ALIVE!
	aliveFn := func(pid int, st int64) bool { return pid == 4001 && st == 9999 }
	if _, err := s.consumeRecoveryLaunchWithAlive(ctx, tok1, wtRoot, aliveFn, "logon-A"); !IsReason(err, "AGENT_ALREADY_ALIVE") {
		t.Fatalf("X3: consume must reject when agent CLI is already alive, got: %v", err)
	}

	// Section D: Cross-boot/logon session prevents PID-tick reuse false alive (even if aliveFn returns true!).
	pReboot, err := s.PlanRecovery(ctx, RecoverOptions{WorkspaceRoot: wtRoot, CurrentLogonID: "logon-NEW-BOOT", ProcAliveFn: aliveFn})
	if err != nil {
		t.Fatal(err)
	}
	// Roll back tok1 first so x3-crashed is no longer in 'recovering' state, then verify cross-logon classifies crashed!
	if err := s.RollbackRecoveryTokens(ctx, []string{tok1}); err != nil {
		t.Fatal(err)
	}
	pReboot, err = s.PlanRecovery(ctx, RecoverOptions{WorkspaceRoot: wtRoot, CurrentLogonID: "logon-NEW-BOOT", ProcAliveFn: aliveFn})
	if err != nil {
		t.Fatal(err)
	}
	for _, ap := range pReboot.Agents {
		if ap.AgentID == "x3-crashed" && ap.State != RecoverStateCrashed {
			t.Fatalf("Section D: different logon/boot must NOT trust old PID+ticks as alive; got %+v", ap)
		}
	}

	// Round 5 smaller catch: directly tampered profile in SQLite MUST classify as unresolved at plan time!
	if _, err := s.DB.Exec("UPDATE agents SET profile = 'x&echo PWNED>' WHERE agent_id = 'x3-crashed'"); err != nil {
		t.Fatal(err)
	}
	pTampered, err := s.PlanRecovery(ctx, RecoverOptions{WorkspaceRoot: wtRoot, CurrentLogonID: "logon-NEW-BOOT", ProcAliveFn: deadFn})
	if err != nil {
		t.Fatal(err)
	}
	for _, ap := range pTampered.Agents {
		if ap.AgentID == "x3-crashed" && ap.Action != RecoverActionUnresolved {
			t.Fatalf("tampered profile must classify as unresolved at plan time, got %+v", ap)
		}
	}

	// X5: Read-only PlanRecovery against a schema v2 DB MUST NOT migrate it or create swarm.db.bak.v2!
	v2Dir := t.TempDir()
	sv2, err := Open(OpenOptions{SwarmHome: v2Dir, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = sv2.DB.Exec(`
		DROP TABLE IF EXISTS recovery_launches;
		DROP TABLE IF EXISTS agents;
		CREATE TABLE agents (
			agent_id TEXT PRIMARY KEY, profile TEXT NOT NULL, session_id TEXT NOT NULL, agent_tier TEXT NOT NULL,
			parent_agent_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, trust_tier TEXT NOT NULL DEFAULT 'standard',
			workspace_root TEXT NOT NULL DEFAULT '', model_json TEXT NOT NULL, cli_harness TEXT NOT NULL,
			wake_mode TEXT NOT NULL, resume_handle_json TEXT NOT NULL DEFAULT '', role_json TEXT NOT NULL,
			role_updated_ns INTEGER NOT NULL DEFAULT 0, fingerprint_json TEXT NOT NULL,
			active_job_count INTEGER NOT NULL DEFAULT 0, max_concurrent_jobs INTEGER NOT NULL DEFAULT 2,
			delta_tau REAL NOT NULL DEFAULT 0.0, verdict_batch_count INTEGER NOT NULL DEFAULT 0,
			verdict_total_count INTEGER NOT NULL DEFAULT 0, verdict_pos_weight REAL NOT NULL DEFAULT 0.0,
			verdict_neg_weight REAL NOT NULL DEFAULT 0.0, registered_at TEXT NOT NULL,
			last_heartbeat TEXT NOT NULL, last_activity TEXT NOT NULL DEFAULT ''
		);
		INSERT INTO agents (agent_id, profile, session_id, agent_tier, status, model_json, cli_harness, wake_mode, role_json, fingerprint_json, registered_at, last_heartbeat)
		VALUES ('v2-orch', 'claude-1', 's1', 'orchestrator', 'OFFLINE', '{}', 'claude-code', 'wait_loop', '{}', '{}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
		PRAGMA user_version = 2;
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = sv2.Close()

	roStore, err := Open(OpenOptions{SwarmHome: v2Dir, ReadOnly: true})
	if err != nil {
		t.Fatalf("X5: ReadOnly open on v2 DB failed: %v", err)
	}
	defer roStore.Close()
	roPlan, err := roStore.PlanRecovery(ctx, RecoverOptions{WorkspaceRoot: filepath.Dir(v2Dir)})
	if err != nil {
		t.Fatalf("X5: PlanRecovery on read-only v2 DB failed: %v", err)
	}
	if !roPlan.MigrationNeeded || roPlan.CurrentSchemaVersion != 2 || roPlan.TargetSchemaVersion != SchemaVersion {
		t.Fatalf("X5: expected MigrationNeeded=true (v2->v%d), got %+v", SchemaVersion, roPlan)
	}
	if len(roPlan.Agents) != 1 || roPlan.Agents[0].State != RecoverStateUnknown {
		t.Fatalf("X5: expected v2 agent classified safely as unknown, got %+v", roPlan.Agents)
	}
	if _, err := os.Stat(filepath.Join(v2Dir, "swarm.db.bak.v2")); !os.IsNotExist(err) {
		t.Fatalf("X5: read-only dry-run MUST NOT create swarm.db.bak.v2")
	}
	var verAfter int
	_ = roStore.DB.QueryRow("PRAGMA user_version;").Scan(&verAfter)
	if verAfter != 2 {
		t.Fatalf("X5: read-only dry-run MUST leave user_version=2, got %d", verAfter)
	}
}
