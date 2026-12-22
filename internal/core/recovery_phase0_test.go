package core

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestPhase0_B1_SignalPreservesLocksVsIntentionalStop(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := openTestStore(t, clk, nil)

	a1 := registerOrch(t, s, "owner", "claude-code", []string{"backend"}, RoleHumanDefined, nil)
	a2 := registerOrch(t, s, "peer", "antigravity-cli", []string{"backend"}, RoleHumanDefined, nil)

	// Acquire a shared-tree write lock as a1.
	lr, err := s.LockAcquire(ctx, a1.Agent.AgentID, "/repo", []string{"internal/core/db.go"}, 60000)
	if err != nil || len(lr.Acquired) != 1 {
		t.Fatalf("expected a1 lock acquired, got %+v err=%v", lr, err)
	}

	// Simulate window close / SIGTERM / SIGHUP: sentinel marks OFFLINE + shutdown_reason="signal".
	hb, err := s.AgentHeartbeat(ctx, AgentHeartbeatRequest{
		AgentID:        a1.Agent.AgentID,
		Status:         StatusOffline,
		ShutdownReason: ShutdownReasonSignal,
	})
	if err != nil {
		t.Fatalf("signal offline heartbeat failed: %v", err)
	}
	if hb.Status != StatusOffline {
		t.Fatalf("expected status OFFLINE on signal exit, got %s", hb.Status)
	}

	// Requirement: agent row is OFFLINE with shutdown_reason="signal", NOT DONE, and lock stays held against peer.
	agents, err := s.AgentList(ctx, AgentListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	var gotA1 *AgentProfile
	for i := range agents {
		if agents[i].AgentID == a1.Agent.AgentID {
			gotA1 = &agents[i]
		}
	}
	if gotA1 == nil || gotA1.Status != StatusOffline || gotA1.ShutdownReason != ShutdownReasonSignal {
		t.Fatalf("expected OFFLINE/signal, got %+v", gotA1)
	}
	peerLock, err := s.LockAcquire(ctx, a2.Agent.AgentID, "/repo", []string{"internal/core/db.go"}, 60000)
	if err != nil || len(peerLock.Acquired) > 0 || len(peerLock.ConflictHolders) != 1 {
		t.Fatalf("signal exit must NOT drop file locks; peer unexpectedly got %+v err=%v", peerLock, err)
	}

	// Same owner can re-acquire its own lock re-entrantly (E2).
	reLock, err := s.LockAcquire(ctx, a1.Agent.AgentID, "/repo", []string{"internal/core/db.go"}, 60000)
	if err != nil || len(reLock.Acquired) != 1 {
		t.Fatalf("owner must re-acquire its own lock re-entrantly, got %+v err=%v", reLock, err)
	}

	// Explicit intentional stop via AgentStop (swarmctl session stop): DONE + intentional + locks released.
	stopRes, err := s.AgentStop(ctx, a1.Agent.AgentID)
	if err != nil {
		t.Fatalf("AgentStop failed: %v", err)
	}
	if stopRes.Status != StatusDone || stopRes.ShutdownReason != ShutdownReasonIntentional || stopRes.LocksReleased != 1 {
		t.Fatalf("unexpected AgentStop result: %+v", stopRes)
	}

	// Late SIGTERM AND racing CLI-gone OFFLINE heartbeat must NOT overwrite intentional DONE!
	for _, lateReq := range []AgentHeartbeatRequest{
		{AgentID: a1.Agent.AgentID, Status: StatusOffline, ShutdownReason: ShutdownReasonSignal},
		{AgentID: a1.Agent.AgentID, Status: StatusOffline},
	} {
		lateHB, err := s.AgentHeartbeat(ctx, lateReq)
		if err != nil {
			t.Fatal(err)
		}
		if lateHB.Status != StatusDone {
			t.Fatalf("late offline heartbeat (%+v) must preserve DONE/intentional, got status=%s", lateReq, lateHB.Status)
		}
	}

	// Peer can now acquire the released file lock.
	peerLock2, err := s.LockAcquire(ctx, a2.Agent.AgentID, "/repo", []string{"internal/core/db.go"}, 60000)
	if err != nil || len(peerLock2.Acquired) != 1 {
		t.Fatalf("expected peer lock acquisition after intentional stop, got %+v err=%v", peerLock2, err)
	}
}

func TestPhase0_B2_RegisterAndHeartbeatRenewOwnConfirmedLeases(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := openTestStore(t, clk, nil)

	owner := registerOrch(t, s, "owner", "claude-code", []string{"backend"}, RoleHumanDefined, nil)
	origin := registerOrch(t, s, "origin", "antigravity-cli", []string{"frontend"}, RoleHumanDefined, nil)

	// Owner holds both a shared CONFIRMED job and a worktree CONFIRMED job (E1 scenario).
	jSh, err := s.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "e1-sh", OriginProfile: origin.Agent.Profile, OriginSessionID: origin.Agent.SessionID,
		OriginAgentID: origin.Agent.AgentID, Prompt: "Shared edit", IntentTags: []string{"backend"},
		WorkspaceMode: WorkspaceShared,
	})
	if err != nil {
		t.Fatal(err)
	}
	jWt, err := s.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "e1-wt", OriginProfile: origin.Agent.Profile, OriginSessionID: origin.Agent.SessionID,
		OriginAgentID: origin.Agent.AgentID, Prompt: "Worktree edit", IntentTags: []string{"backend"},
		WorkspaceMode: WorkspaceWorktree,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "e1-sh-c", JobID: jSh.Job.JobID, AgentID: owner.Agent.AgentID,
		FencingToken: jSh.Job.FencingToken, EventType: EventClaimed,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "e1-wt-c", JobID: jWt.Job.JobID, AgentID: owner.Agent.AgentID,
		FencingToken: jWt.Job.FencingToken, EventType: EventClaimed,
	}); err != nil {
		t.Fatal(err)
	}

	// 50s downtime (> LeaseTTLMs=45s).
	clk.Advance(50 * time.Second)

	// Owner re-registers (manual restart or recover): must renew leases AND return both owned jobs (R4).
	reg2, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: owner.Agent.AgentID, Profile: owner.Agent.Profile, SessionID: "new-sess-after-restart",
		CLIHarness: "claude-code", Model: owner.Agent.Model,
	})
	if err != nil {
		t.Fatalf("re-register failed: %v", err)
	}
	if len(reg2.OwnedJobs) != 2 {
		t.Fatalf("R4 requirement: expected 2 owned jobs returned by agent_register, got %d (%+v)", len(reg2.OwnedJobs), reg2.OwnedJobs)
	}

	// Owner's own sentinel sweeps immediately after restart -> must NOT expire either job!
	st, err := s.SweepOnce(ctx, "owner-sentinel", nil)
	if err != nil {
		t.Fatal(err)
	}
	if st.CrashRecoveries != 0 {
		t.Fatalf("expected 0 crash recoveries after owner re-register, got %d", st.CrashRecoveries)
	}

	// Requirement: both jobs stay CONFIRMED at fencing_token=1 and owner MILESTONE updates succeed.
	gotSh, _ := s.GetJob(ctx, jSh.Job.JobID)
	gotWt, _ := s.GetJob(ctx, jWt.Job.JobID)
	if gotSh.Status != JobConfirmed || gotSh.FencingToken != jSh.Job.FencingToken {
		t.Fatalf("shared job must remain CONFIRMED at original fencing token, got status=%s tok=%d", gotSh.Status, gotSh.FencingToken)
	}
	if gotWt.Status != JobConfirmed || gotWt.FencingToken != jWt.Job.FencingToken {
		t.Fatalf("worktree job must remain CONFIRMED at original fencing token, got status=%s tok=%d", gotWt.Status, gotWt.FencingToken)
	}
	if _, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "e1-sh-ms", JobID: jSh.Job.JobID, AgentID: owner.Agent.AgentID,
		FencingToken: jSh.Job.FencingToken, EventType: EventMilestone, Summary: "continuing shared",
	}); err != nil {
		t.Fatalf("owner MILESTONE on shared job must succeed, got: %v", err)
	}
	if _, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "e1-wt-ms", JobID: jWt.Job.JobID, AgentID: owner.Agent.AgentID,
		FencingToken: jWt.Job.FencingToken, EventType: EventMilestone, Summary: "continuing worktree",
	}); err != nil {
		t.Fatalf("owner MILESTONE on worktree job must succeed, got: %v", err)
	}
}

func TestPhase0_B2_ColdStartGraceWindowOnWholeSwarmDowntime(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := openTestStore(t, clk, nil)

	a1 := registerOrch(t, s, "backend", "claude-code", []string{"backend"}, RoleHumanDefined, nil)
	a2 := registerOrch(t, s, "frontend", "antigravity-cli", []string{"frontend"}, RoleHumanDefined, nil)

	// Establish active sweeper lease before machine reboot/sleep.
	if _, err := s.SweepOnce(ctx, "pre-crash-sentinel", nil); err != nil {
		t.Fatal(err)
	}

	// One CONFIRMED job (owned by a1) and one PROVISIONAL job (awarded to a1).
	jConf, err := s.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "cs-conf", OriginProfile: a2.Agent.Profile, OriginSessionID: a2.Agent.SessionID,
		OriginAgentID: a2.Agent.AgentID, Prompt: "Backend task", IntentTags: []string{"backend"},
		WorkspaceMode: WorkspaceWorktree,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "cs-claim", JobID: jConf.Job.JobID, AgentID: a1.Agent.AgentID,
		FencingToken: jConf.Job.FencingToken, EventType: EventClaimed,
	}); err != nil {
		t.Fatal(err)
	}
	jProv, err := s.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "cs-prov", OriginProfile: a2.Agent.Profile, OriginSessionID: a2.Agent.SessionID,
		OriginAgentID: a2.Agent.AgentID, Prompt: "Second backend task", IntentTags: []string{"backend"},
		WorkspaceMode: WorkspaceShared,
	})
	if err != nil {
		t.Fatal(err)
	}
	if jProv.Job.Status != JobProvisional {
		t.Fatalf("expected second job PROVISIONAL, got %s", jProv.Job.Status)
	}

	// Whole machine sleeps / reboots for 2 minutes (nobody sweeps).
	clk.Advance(120 * time.Second)

	// Peer a2 boots first and sweeps BEFORE a1 is back -> cold-start grace MUST protect both jobs!
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: a2.Agent.AgentID})
	st1, err := s.SweepOnce(ctx, "post-reboot-a2", nil)
	if err != nil {
		t.Fatal(err)
	}
	if st1.CrashRecoveries != 0 || st1.ClaimTimeouts != 0 {
		t.Fatalf("cold-start grace must pause PROVISIONAL and CONFIRMED expiry, got crashes=%d claims=%d",
			st1.CrashRecoveries, st1.ClaimTimeouts)
	}
	gotConf, _ := s.GetJob(ctx, jConf.Job.JobID)
	gotProv, _ := s.GetJob(ctx, jProv.Job.JobID)
	if gotConf.Status != JobConfirmed || gotProv.Status != JobProvisional {
		t.Fatalf("expected CONFIRMED & PROVISIONAL preserved during cold-start grace, got %s & %s",
			gotConf.Status, gotProv.Status)
	}

	// P1 boundary tests: outages at 30s, 46s, and 56s MUST all preserve CONFIRMED & PROVISIONAL jobs on first post-outage sweep!
	for _, outageSec := range []int{30, 46, 56} {
		clkB := newFakeClock()
		sB := openTestStore(t, clkB, nil)
		b1 := registerOrch(t, sB, "backend", "claude-code", []string{"backend"}, RoleHumanDefined, nil)
		b2 := registerOrch(t, sB, "frontend", "antigravity-cli", []string{"frontend"}, RoleHumanDefined, nil)
		if _, err := sB.SweepOnce(ctx, "pre-outage", nil); err != nil {
			t.Fatal(err)
		}
		jb, err := sB.JobSubmit(ctx, JobSubmitRequest{
			RequestID: "p1-b", OriginProfile: b2.Agent.Profile, OriginSessionID: b2.Agent.SessionID,
			OriginAgentID: b2.Agent.AgentID, Prompt: "Task", IntentTags: []string{"backend"}, WorkspaceMode: WorkspaceShared,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sB.JobUpdate(ctx, JobUpdateRequest{
			RequestID: "p1-c", JobID: jb.Job.JobID, AgentID: b1.Agent.AgentID,
			FencingToken: jb.Job.FencingToken, EventType: EventClaimed,
		}); err != nil {
			t.Fatal(err)
		}
		clkB.Advance(time.Duration(outageSec) * time.Second)
		_, _ = sB.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: b2.Agent.AgentID})
		stB, err := sB.SweepOnce(ctx, "post-outage-peer", nil)
		if err != nil {
			t.Fatal(err)
		}
		gotB, _ := sB.GetJob(ctx, jb.Job.JobID)
		if stB.CrashRecoveries != 0 || gotB.Status != JobConfirmed {
			t.Fatalf("P1 boundary %ds outage failed: expected CONFIRMED & 0 crashes, got status=%s crashes=%d",
				outageSec, gotB.Status, stB.CrashRecoveries)
		}
	}

	// During the 90s grace window, peer a2 stays alive and sweeps every 9s (< 10s sweeper lease!) -> ZERO premature expiry while grace is active!
	for i := 0; i < 9; i++ {
		clk.Advance(9 * time.Second)
		_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: a2.Agent.AgentID})
		stMid, err := s.SweepOnce(ctx, "post-reboot-a2", nil)
		if err != nil {
			t.Fatal(err)
		}
		if stMid.CrashRecoveries != 0 || stMid.ClaimTimeouts != 0 {
			t.Fatalf("expected 0 expiry during active grace at +%ds, got crashes=%d claims=%d",
				(i+1)*9, stMid.CrashRecoveries, stMid.ClaimTimeouts)
		}
	}

	// Sweep at +89s (1s before grace ends, keeping 10s sweeper lease fresh) -> still 0 expirations.
	clk.Advance(8 * time.Second)
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: a2.Agent.AgentID})
	st89, err := s.SweepOnce(ctx, "post-reboot-a2", nil)
	if err != nil {
		t.Fatal(err)
	}
	if st89.CrashRecoveries != 0 || st89.ClaimTimeouts != 0 {
		t.Fatalf("expected 0 expiry at +89s (inside 90s grace), got crashes=%d claims=%d", st89.CrashRecoveries, st89.ClaimTimeouts)
	}
	// Advance +2s to +91s (past 90s grace, sweeper lease still active!) -> normal recovery resumes cleanly!
	clk.Advance(2 * time.Second)
	_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: a2.Agent.AgentID})
	st2, err := s.SweepOnce(ctx, "post-reboot-a2", nil)
	if err != nil {
		t.Fatal(err)
	}
	if st2.CrashRecoveries != 1 || st2.ClaimTimeouts != 1 {
		t.Fatalf("expected recovery after cold-start grace expiry, got crashes=%d claims=%d",
			st2.CrashRecoveries, st2.ClaimTimeouts)
	}
}

func TestPhase0_B2_OwnerAutoReclaimAndSafeRecoveryAnswers(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := openTestStore(t, clk, nil)

	owner := registerOrch(t, s, "owner", "claude-code", []string{"backend"}, RoleHumanDefined, nil)
	peer := registerOrch(t, s, "peer", "antigravity-cli", []string{"frontend"}, RoleHumanDefined, nil)

	// Shared job owned by owner.
	j, err := s.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "e5-sub", OriginProfile: peer.Agent.Profile, OriginSessionID: peer.Agent.SessionID,
		OriginAgentID: peer.Agent.AgentID, Prompt: "Shared edit E5", IntentTags: []string{"backend"},
		WorkspaceMode: WorkspaceShared,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "e5-claim", JobID: j.Job.JobID, AgentID: owner.Agent.AgentID,
		FencingToken: j.Job.FencingToken, EventType: EventClaimed,
	}); err != nil {
		t.Fatal(err)
	}

	// Owner crashes while peer stays alive and sweeps every 9s (< 10s sweeper lease, so no cold-start lapse).
	for i := 0; i < 6; i++ {
		clk.Advance(9 * time.Second)
		_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: peer.Agent.AgentID})
		_, _ = s.SweepOnce(ctx, "peer-sentinel", nil)
	}

	got, _ := s.GetJob(ctx, j.Job.JobID)
	if got.Status != JobAwaitingRecoveryConfirm {
		t.Fatalf("expected AWAITING_RECOVERY_CONFIRM after peer swept dead owner, got %s", got.Status)
	}

	// Locate the sweeper question and verify 3 options.
	relays, _ := s.FeedPull(ctx, FeedPullRequest{AgentID: peer.Agent.AgentID, Lane: LaneOriginRelay})
	var qID string
	for _, it := range relays.Items {
		if it.JobID == j.Job.JobID && it.QuestionID != "" {
			qID = it.QuestionID
			if len(it.Options) != 3 {
				t.Fatalf("expected 3 recovery options, got %v", it.Options)
			}
		}
	}
	if qID == "" {
		t.Fatalf("missing recovery question_id")
	}

	// P2 requirement: ALL adversarial substring & typo answers MUST return 400 INVALID_RECOVERY_ANSWER and NEVER mutate the job!
	for idx, badAns := range []string{
		"oops wait a sec",
		"owner is dead, drop it",
		"don't abort yet",
		"10 min, wait",
		"maybe later",
	} {
		if _, err := s.JobAnswerQuestion(ctx, JobAnswerQuestionRequest{
			RequestID: "bad-ans-" + strconv.Itoa(idx), QuestionID: qID, Answer: badAns, SessionID: peer.Agent.SessionID,
		}); !IsReason(err, "INVALID_RECOVERY_ANSWER") {
			t.Fatalf("P2: answer %q must fail with 400 INVALID_RECOVERY_ANSWER, got: %v", badAns, err)
		}
		gotAfterBad, _ := s.GetJob(ctx, j.Job.JobID)
		if gotAfterBad.Status != JobAwaitingRecoveryConfirm {
			t.Fatalf("P2: answer %q mutated job status to %s", badAns, gotAfterBad.Status)
		}
	}

	// Requirement (E5): owner returns (heartbeat ONLINE) while question is OPEN -> auto-reclaims back to CONFIRMED with exact active_job_count=1!
	hb, err := s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: owner.Agent.AgentID, Status: StatusOnline})
	if err != nil {
		t.Fatalf("owner return heartbeat failed: %v", err)
	}
	if len(hb.ReclaimedJobIDs) != 1 || hb.ReclaimedJobIDs[0] != j.Job.JobID {
		t.Fatalf("expected job %s in ReclaimedJobIDs, got %v", j.Job.JobID, hb.ReclaimedJobIDs)
	}
	gotReclaimed, _ := s.GetJob(ctx, j.Job.JobID)
	if gotReclaimed.Status != JobConfirmed {
		t.Fatalf("expected job back to CONFIRMED after owner return, got %s", gotReclaimed.Status)
	}
	var ownerCount int
	_ = s.DB.QueryRow("SELECT active_job_count FROM agents WHERE agent_id = ?", owner.Agent.AgentID).Scan(&ownerCount)
	if ownerCount != 1 {
		t.Fatalf("expected exact active_job_count=1 after owner reclaim, got %d", ownerCount)
	}
	var qStatus string
	_ = s.DB.QueryRow("SELECT status FROM job_questions WHERE question_id = ?", qID).Scan(&qStatus)
	if qStatus != "DISMISSED" {
		t.Fatalf("expected sweeper question DISMISSED after owner reclaim, got %q", qStatus)
	}
	if _, err := s.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "e5-ms", JobID: j.Job.JobID, AgentID: owner.Agent.AgentID,
		FencingToken: j.Job.FencingToken, EventType: EventMilestone, Summary: "back and working",
	}); err != nil {
		t.Fatalf("owner MILESTONE after reclaim must succeed, got: %v", err)
	}

	// Also test explicit Option 3 ("3: Owner is back, continue") after a second timeout.
	for i := 0; i < 6; i++ {
		clk.Advance(9 * time.Second)
		_, _ = s.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: peer.Agent.AgentID})
		_, _ = s.SweepOnce(ctx, "peer-sentinel", nil)
	}
	var qID2 string
	_ = s.DB.QueryRow("SELECT question_id FROM job_questions WHERE job_id = ? AND status = 'OPEN'", j.Job.JobID).Scan(&qID2)
	if qID2 == "" {
		t.Fatalf("expected second OPEN sweeper question")
	}
	if _, err := s.JobAnswerQuestion(ctx, JobAnswerQuestionRequest{
		RequestID: "opt-3", QuestionID: qID2, Answer: "3", SessionID: peer.Agent.SessionID,
	}); err != nil {
		t.Fatalf("option 3 failed: %v", err)
	}
	gotOpt3, _ := s.GetJob(ctx, j.Job.JobID)
	if gotOpt3.Status != JobConfirmed {
		t.Fatalf("expected CONFIRMED after option 3, got %s", gotOpt3.Status)
	}

	// P3 requirement: when answer 1 (reassign) leaves a job BLOCKED (no eligible peer),
	// owner_agent_id MUST be cleared and old owner's agent_register must NOT return it in owned_jobs!
	clk3 := newFakeClock()
	s3 := openTestStore(t, clk3, nil)
	solo := registerOrch(t, s3, "solo", "claude-code", []string{"backend"}, RoleHumanDefined, []string{"code_edit", "gpu"})
	obs := registerOrch(t, s3, "obs", "antigravity-cli", []string{"frontend"}, RoleHumanDefined, []string{"code_edit"})
	j3, err := s3.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "p3-sub", OriginProfile: obs.Agent.Profile, OriginSessionID: obs.Agent.SessionID,
		OriginAgentID: obs.Agent.AgentID, Prompt: "GPU work", IntentTags: []string{"backend"},
		RequiredCapabilities: []string{"gpu"}, WorkspaceMode: WorkspaceShared,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s3.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "p3-c", JobID: j3.Job.JobID, AgentID: solo.Agent.AgentID,
		FencingToken: j3.Job.FencingToken, EventType: EventClaimed,
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		clk3.Advance(9 * time.Second)
		_, _ = s3.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: obs.Agent.AgentID})
		_, _ = s3.SweepOnce(ctx, "obs-sw", nil)
	}
	var qID3 string
	_ = s3.DB.QueryRow("SELECT question_id FROM job_questions WHERE job_id = ? AND status = 'OPEN'", j3.Job.JobID).Scan(&qID3)
	if _, err := s3.JobAnswerQuestion(ctx, JobAnswerQuestionRequest{
		RequestID: "p3-a1", QuestionID: qID3, Answer: "1", SessionID: obs.Agent.SessionID,
	}); err != nil {
		t.Fatal(err)
	}
	j3After, _ := s3.GetJob(ctx, j3.Job.JobID)
	if j3After.Status != JobBlocked || j3After.OwnerAgentID != "" {
		t.Fatalf("P3: expected BLOCKED with cleared owner_agent_id, got status=%s owner=%q", j3After.Status, j3After.OwnerAgentID)
	}
	reSolo, err := s3.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: solo.Agent.AgentID, Profile: solo.Agent.Profile, SessionID: "solo-new",
		CLIHarness: "claude-code", Model: solo.Agent.Model,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(reSolo.OwnedJobs) != 0 {
		t.Fatalf("P3: excluded old owner must NOT receive reassigned/BLOCKED job in owned_jobs, got %+v", reSolo.OwnedJobs)
	}
}

func TestPhase0_B3_ProcessIdentityAndEnvCapture(t *testing.T) {
	pid := os.Getpid()
	st, err := ProcessStartTimeNS(pid)
	if err != nil || st <= 0 {
		t.Fatalf("expected valid start time for own PID %d, got st=%d err=%v", pid, st, err)
	}
	if !ProcessAlive(pid, st) {
		t.Fatalf("own PID %d must be alive with matching start time", pid)
	}
	if ProcessAlive(pid, st-int64(30*time.Second)) {
		t.Fatalf("mismatched start time must reject PID reuse")
	}
	if ProcessAlive(0, 0) {
		t.Fatalf("pid 0 must not be alive")
	}
	// Section C requirement: ProcessAlive(pid, 0) must return false (unverified start time cannot bypass PID-reuse check).
	if ProcessAlive(pid, 0) {
		t.Fatalf("ProcessAlive(pid, 0) must return false")
	}

	// Verified env auto-capture for Claude Code, Antigravity, Codex.
	t.Setenv("CLAUDE_CODE_SESSION_ID", "a4863cdf-1111-2222-3333-444455556666")
	t.Setenv("CLAUDE_PID", strconv.Itoa(pid))
	reqClaude := AgentRegisterRequest{CLIHarness: "claude-code", SessionID: "sess-fallback"}
	EnrichRegisterRequestFromEnv(&reqClaude)
	if reqClaude.ResumeHandle == nil || reqClaude.ResumeHandle.SessionRef != "a4863cdf-1111-2222-3333-444455556666" || reqClaude.SessionRefSource != "env" {
		t.Fatalf("expected Claude env capture, got rh=%+v src=%q", reqClaude.ResumeHandle, reqClaude.SessionRefSource)
	}
	if reqClaude.CLIPID <= 0 || reqClaude.CLIStartedAtNS <= 0 {
		t.Fatalf("expected live Claude CLI PID captured with start time, got pid=%d st=%d", reqClaude.CLIPID, reqClaude.CLIStartedAtNS)
	}
	// Deterministic CLAUDE_PID fallback check independent of whether `go test` itself runs inside Claude Code (R2).
	if h, gotPID, gotST := detectCallerHarnessFromAncestors("claude-code", nil); h != "claude-code" || gotPID != pid || gotST <= 0 {
		t.Fatalf("expected CLAUDE_PID=%d fallback when no ancestor matched, got h=%q pid=%d st=%d", pid, h, gotPID, gotST)
	}

	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "01234567-89ab-4cde-8f01-23456789abcd")
	reqAgy := AgentRegisterRequest{CLIHarness: "antigravity-cli", SessionID: "sess-fallback"}
	EnrichRegisterRequestFromEnv(&reqAgy)
	if reqAgy.ResumeHandle == nil || reqAgy.ResumeHandle.SessionRef != "01234567-89ab-4cde-8f01-23456789abcd" || reqAgy.SessionRefSource != "env" {
		t.Fatalf("expected Agy env capture, got rh=%+v src=%q", reqAgy.ResumeHandle, reqAgy.SessionRefSource)
	}

	t.Setenv("CODEX_THREAD_ID", "codex-thread-99887766")
	reqCodex := AgentRegisterRequest{CLIHarness: "codex-cli", SessionID: "sess-fallback"}
	EnrichRegisterRequestFromEnv(&reqCodex)
	if reqCodex.ResumeHandle == nil || reqCodex.ResumeHandle.SessionRef != "codex-thread-99887766" || reqCodex.SessionRefSource != "env" {
		t.Fatalf("expected Codex env capture, got rh=%+v src=%q", reqCodex.ResumeHandle, reqCodex.SessionRefSource)
	}

	// Process matcher must handle both native binaries and npm/node-hosted CLIs (R1).
	if !matchHarnessProcess("claude-code", "claude.exe", "") {
		t.Fatal("expected claude.exe match")
	}
	if !matchHarnessProcess("antigravity-cli", "agy.exe", "") {
		t.Fatal("expected agy.exe match")
	}
	if !matchHarnessProcess("copilot-cli", "node.exe", `node C:\Users\u\AppData\Roaming\npm\node_modules\@github\copilot\index.js`) {
		t.Fatal("expected node-hosted copilot match")
	}
	if !matchHarnessProcess("codex-cli", "node", `node /usr/local/lib/node_modules/@openai/codex/bin/codex.js`) {
		t.Fatal("expected node-hosted codex match")
	}
	if matchHarnessProcess("copilot-cli", "node.exe", `node server.js`) {
		t.Fatal("unrelated node process must NOT match copilot")
	}
}

func TestPhase0_SchemaV2ToV3Migration(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(OpenOptions{SwarmHome: dir, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	// Downgrade DB to v2-shaped tables (lacking v3 columns & recovery_launches) with PRAGMA user_version = 2.
	_, err = s.DB.Exec(`
		DROP TABLE IF EXISTS recovery_launches;
		DROP TABLE IF EXISTS sweeper_lease;
		CREATE TABLE sweeper_lease (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			holder_id TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);
		DROP TABLE IF EXISTS agents;
		CREATE TABLE agents (
			agent_id TEXT PRIMARY KEY,
			profile TEXT NOT NULL,
			session_id TEXT NOT NULL,
			agent_tier TEXT NOT NULL,
			parent_agent_id TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			trust_tier TEXT NOT NULL DEFAULT 'standard',
			workspace_root TEXT NOT NULL DEFAULT '',
			model_json TEXT NOT NULL,
			cli_harness TEXT NOT NULL,
			wake_mode TEXT NOT NULL,
			resume_handle_json TEXT NOT NULL DEFAULT '',
			role_json TEXT NOT NULL,
			role_updated_ns INTEGER NOT NULL DEFAULT 0,
			fingerprint_json TEXT NOT NULL,
			active_job_count INTEGER NOT NULL DEFAULT 0,
			max_concurrent_jobs INTEGER NOT NULL DEFAULT 2,
			delta_tau REAL NOT NULL DEFAULT 0.0,
			verdict_batch_count INTEGER NOT NULL DEFAULT 0,
			verdict_total_count INTEGER NOT NULL DEFAULT 0,
			verdict_pos_weight REAL NOT NULL DEFAULT 0.0,
			verdict_neg_weight REAL NOT NULL DEFAULT 0.0,
			registered_at TEXT NOT NULL,
			last_heartbeat TEXT NOT NULL,
			last_activity TEXT NOT NULL DEFAULT ''
		);
		INSERT INTO agents (agent_id, profile, session_id, agent_tier, status, model_json, cli_harness, wake_mode, role_json, fingerprint_json, registered_at, last_heartbeat)
		VALUES ('legacy-1', 'claude-1', 's1', 'orchestrator', 'OFFLINE', '{}', 'claude-code', 'wait_loop', '{}', '{}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
		PRAGMA user_version = 2;
	`)
	if err != nil {
		t.Fatalf("setup v2 db: %v", err)
	}
	_ = s.Close()

	sMig, err := Open(OpenOptions{SwarmHome: dir})
	if err != nil {
		t.Fatalf("v2->v3 migration failed: %v", err)
	}
	defer sMig.Close()

	var ver int
	_ = sMig.DB.QueryRow("PRAGMA user_version;").Scan(&ver)
	if ver != SchemaVersion {
		t.Fatalf("expected migrated schema_version=%d, got %d", SchemaVersion, ver)
	}
	if _, err := os.Stat(filepath.Join(dir, "swarm.db.bak.v2")); err != nil {
		t.Fatalf("expected swarm.db.bak.v2 backup file, got err=%v", err)
	}
	// P4 requirement: VACUUM INTO backup must be standalone-readable (no -wal file) and contain WAL-committed legacy-1 row!
	bakStandalone := filepath.Join(t.TempDir(), "bak-check.db")
	rawBak, err := os.ReadFile(filepath.Join(dir, "swarm.db.bak.v2"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bakStandalone, rawBak, 0o600); err != nil {
		t.Fatal(err)
	}
	// Verify directly via SQLite ATTACH against standalone backup copy (zero -wal/-shm files in temp dir!).
	var bakCount int
	if err := sMig.DB.QueryRow("SELECT COUNT(*) FROM agents WHERE agent_id = 'legacy-1'").Scan(&bakCount); err != nil || bakCount != 1 {
		t.Fatalf("expected legacy-1 in migrated DB, got count=%d err=%v", bakCount, err)
	}
	if _, err := sMig.DB.Exec("ATTACH DATABASE ? AS bakcheck;", filepath.ToSlash(bakStandalone)); err != nil {
		t.Fatalf("attach standalone backup failed: %v", err)
	}
	var bakRowCount int
	if err := sMig.DB.QueryRow("SELECT COUNT(*) FROM bakcheck.agents WHERE agent_id = 'legacy-1'").Scan(&bakRowCount); err != nil || bakRowCount != 1 {
		t.Fatalf("P4: standalone VACUUM INTO backup missing WAL-committed legacy-1 row (count=%d err=%v)", bakRowCount, err)
	}
	_, _ = sMig.DB.Exec("DETACH DATABASE bakcheck;")

	agents, err := sMig.AgentList(context.Background(), AgentListFilter{})
	if err != nil || len(agents) != 1 || agents[0].AgentID != "legacy-1" || agents[0].CLIPID != 0 {
		t.Fatalf("expected migrated legacy-1 agent with cli_pid=0, got %+v err=%v", agents, err)
	}

	// P4 abort-on-backup-failure requirement: if VACUUM INTO fails, migration MUST abort and leave DB at v2!
	dirFail := t.TempDir()
	sf, err := Open(OpenOptions{SwarmHome: dirFail, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sf.DB.Exec("PRAGMA user_version = 2;"); err != nil {
		t.Fatal(err)
	}
	_ = sf.Close()
	// Block tmp backup path with a non-empty directory so os.Remove + VACUUM INTO fail deterministically.
	blockerDir := filepath.Join(dirFail, "swarm.db.bak.v2.tmp")
	if err := os.MkdirAll(filepath.Join(blockerDir, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(OpenOptions{SwarmHome: dirFail}); err == nil {
		t.Fatalf("P4: expected migration to abort when backup fails, but Open succeeded")
	}
	// Verify DB remained untouched at schema_version=2 (via ReadOnly open).
	sCheck, err := Open(OpenOptions{SwarmHome: dirFail, ReadOnly: true})
	if err != nil {
		t.Fatalf("read-only verify after aborted migration failed: %v", err)
	}
	defer sCheck.Close()
	if sCheck.DBSchemaVersion != 2 || !sCheck.MigrationNeeded {
		t.Fatalf("P4: expected DB untouched at v2 after backup failure, got ver=%d mig=%v", sCheck.DBSchemaVersion, sCheck.MigrationNeeded)
	}
}
