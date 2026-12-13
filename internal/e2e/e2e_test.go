package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

var allBackends = []string{"per_agent_doorbell", "sqlite_poll"}

func registerOrchCLI(sb *sandbox, agentID, profile, sessionID, harness string, role *core.RoleSpec) core.AgentRegisterResult {
	sb.t.Helper()
	var res core.AgentRegisterResult
	sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID:       agentID,
		Profile:       profile,
		SessionID:     sessionID,
		AgentTier:     core.TierOrchestrator,
		CLIHarness:    harness,
		WakeMode:      core.WakeModeWaitLoop,
		WorkspaceRoot: sb.workDir,
		Model:         core.ModelInfo{Provider: "e2e", Name: harness + "-model", Capabilities: []string{"code_edit", "shell"}},
		Role:          role,
	}, &res)
	return res
}

func recordOutcome(t *testing.T, id, col string, evPtr *string) {
	t.Cleanup(func() {
		st := "PASS"
		if t.Skipped() {
			st = "SKIP"
		} else if t.Failed() {
			st = "FAIL"
		}
		ev := ""
		if evPtr != nil {
			ev = *evPtr
		}
		recordResult(id, col, st, ev)
		if ev != "" {
			t.Logf("EVIDENCE: %s", ev)
		}
	})
}

// E2E-1: Onboarding, zero-diff bootstrap, lowest-n allocation, PROFILE_IN_USE, --force-takeover, worktree exclude, catchup_pack.
func TestE2E_1_OnboardingAndBootstrap(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "0 git diff"
			recordOutcome(t, "E2E-1", col, &ev)

			sb := newSandbox(t, bk)
			// 1. Real git repo with initial commit + secondary worktree!
			sb.runGit(sb.workDir, "init")
			if err := os.WriteFile(filepath.Join(sb.workDir, "README.md"), []byte("# demo\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			sb.runGit(sb.workDir, "add", "README.md")
			sb.runGit(sb.workDir, "commit", "-m", "init")
			wtDir := filepath.Join(sb.rootDir, "wt-secondary")
			sb.runGit(sb.workDir, "worktree", "add", "-b", "feat/e2e1", wtDir)

			// 2. Run `swarmctl install` INSIDE G1 sandbox -> must write ONLY into sandboxed homeDir/globalHome!
			stdout, stderr, code := sb.runCLIInDir(sb.workDir, false, []string{"install", "--clis", "claude,antigravity,codex"}, "")
			if code != 0 {
				t.Fatalf("install failed (code=%d): %s %s", code, stdout, stderr)
			}
			for _, p := range []string{
				filepath.Join(sb.globalHome, "config.json"),
				filepath.Join(sb.homeDir, ".claude", "skills", "swarmfeed", "SKILL.md"),
				filepath.Join(sb.homeDir, ".gemini", "config", "mcp_config.json"),
				filepath.Join(sb.homeDir, ".codex", "skills", "swarmfeed", "SKILL.md"),
			} {
				if _, err := os.Stat(p); err != nil {
					t.Fatalf("expected sandboxed install artifact %s: %v", p, err)
				}
			}

			// 3. Run `swarmctl init` from inside secondary worktree -> resolves main worktree .swarm & updates <git-common-dir>/info/exclude!
			sb.writeConfig(nil)
			_, stderr, code = sb.runCLIInDir(wtDir, false, []string{"init", "--dir", wtDir}, "")
			if code != 0 {
				t.Fatalf("init from worktree failed (code=%d): %s", code, stderr)
			}
			if st := sb.runGit(sb.workDir, "status", "--porcelain"); st != "" {
				t.Fatalf("expected 0 git diff after swarmctl init, got:\n%s", st)
			}
			if st := sb.runGit(wtDir, "status", "--porcelain"); st != "" {
				t.Fatalf("expected 0 git diff in secondary worktree, got:\n%s", st)
			}
			exclBytes, err := os.ReadFile(filepath.Join(sb.workDir, ".git", "info", "exclude"))
			if err != nil || !strings.Contains(string(exclBytes), ".swarm/") {
				t.Fatalf("expected .swarm/ in .git/info/exclude, got err=%v content=%q", err, string(exclBytes))
			}

			// 4. First register (no profile specified) -> lowest-n claude-code-1 + role_prompt_recommended=true!
			var r1 core.AgentRegisterResult
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				SessionID: "sess-1", CLIHarness: "claude-code",
				Model: core.ModelInfo{Provider: "anthropic", Name: "opus"},
			}, &r1)
			if r1.Agent.Profile != "claude-code-1" || !r1.RolePromptRecommended {
				t.Fatalf("expected profile=claude-code-1 role_prompt_recommended=true, got profile=%q rec=%v", r1.Agent.Profile, r1.RolePromptRecommended)
			}

			// 5. Second register while claude-code-1 ONLINE -> allocates claude-code-2!
			var r2 core.AgentRegisterResult
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				SessionID: "sess-2", CLIHarness: "claude-code",
				Model: core.ModelInfo{Provider: "anthropic", Name: "opus"},
			}, &r2)
			if r2.Agent.Profile != "claude-code-2" {
				t.Fatalf("expected lowest-n profile=claude-code-2, got %q", r2.Agent.Profile)
			}

			// 6. Explicit profile claude-code-1 while ONLINE -> 409 PROFILE_IN_USE; with force_takeover=true -> succeeds!
			_, errOut, code := sb.runCLI([]string{"agent", "register", "-"}, `{"agent_id":"e2e-hijack","profile":"claude-code-1","session_id":"sess-3","cli_harness":"claude-code","model":{"provider":"a","name":"m"}}`)
			if code == 0 || !strings.Contains(errOut, "PROFILE_IN_USE") {
				t.Fatalf("expected 409 PROFILE_IN_USE, got code=%d stderr=%q", code, errOut)
			}
			var rTakeover core.AgentRegisterResult
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				AgentID: "e2e-takeover", Profile: "claude-code-1", ForceTakeover: true,
				SessionID: "sess-takeover", CLIHarness: "claude-code",
				Model: core.ModelInfo{Provider: "anthropic", Name: "opus"},
			}, &rTakeover)
			if rTakeover.Agent.Profile != "claude-code-1" {
				t.Fatalf("force_takeover failed: %+v", rTakeover.Agent)
			}

			// 7. Set role -> persists .swarm/profiles/claude-code-1.json; post pinned DECISION; restart receives saved role + catchup_pack!
			sb.runCLIOK([]string{"agent", "set-role", "-"}, map[string]any{
				"agent_id": rTakeover.Agent.AgentID,
				"role":     core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI Architect", Tags: []string{"ui", "docs"}},
			}, nil)
			if _, err := os.Stat(filepath.Join(sb.swarmHome, "profiles", "claude-code-1.json")); err != nil {
				t.Fatalf("expected saved profile json: %v", err)
			}
			sb.runCLIOK([]string{"board", "post", "-"}, core.BoardPostRequest{
				RequestID: "e2e1-pin", AuthorID: r2.Agent.AgentID, Kind: core.KindDecision, Pinned: true,
				Summary: "Use SQLite WAL", Body: "All sessions share WAL mode.",
			}, nil)
			sb.runCLIOK([]string{"agent", "heartbeat", "-"}, core.AgentHeartbeatRequest{
				AgentID: rTakeover.Agent.AgentID, Status: core.StatusDone,
			}, nil)

			var rRestart core.AgentRegisterResult
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				Profile: "claude-code-1", SessionID: "sess-restarted", CLIHarness: "claude-code",
				Model: core.ModelInfo{Provider: "anthropic", Name: "opus"},
			}, &rRestart)
			if rRestart.RolePromptRecommended || rRestart.Agent.Role.Source != core.RoleHumanDefined {
				t.Fatalf("expected persisted human_defined role on restart, got rec=%v role=%+v", rRestart.RolePromptRecommended, rRestart.Agent.Role)
			}
			if len(rRestart.CatchupPack) == 0 {
				t.Fatalf("expected non-empty inline catchup_pack containing pinned DECISION")
			}
		})
	}
}

// E2E-2: Solo-Origin (0 classifier calls), Cross-CLI Fast Path (<1s wake), Negotiation (ACCEPT vs ASSIST), unwritable wake fallback.
func TestE2E_2_RoutingAndNegotiation(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := ""
			recordOutcome(t, "E2E-2", col, &ev)

			sb := newSandbox(t, bk)
			sb.initSwarm()

			be := registerOrchCLI(sb, "e2e-be", "be-1", "s-be", "agy", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend", "api"}})
			ui := registerOrchCLI(sb, "e2e-ui", "ui-1", "s-ui", "claude", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI", Tags: []string{"ui", "frontend"}})
			un := registerOrchCLI(sb, "e2e-un", "un-1", "s-un", "codex", &core.RoleSpec{Source: core.RoleUndefined})

			// (a) Solo-Origin on backend -> inline CONFIRMED, 0 classifier_usage rows!
			clfBefore := sb.classifierUsageCount()
			var solo core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "e2e2-solo", JobID: "e2e-job-solo",
				OriginAgentID: be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Optimize SQL query", IntentTags: []string{"backend", "api"},
			}, &solo)
			if solo.RoutingPath != "SOLO_ORIGIN" || solo.Job.Status != core.JobConfirmed {
				t.Fatalf("expected SOLO_ORIGIN CONFIRMED, got path=%s status=%s", solo.RoutingPath, solo.Job.Status)
			}
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "e2e2-solo-done", JobID: solo.Job.JobID, AgentID: be.Agent.AgentID,
				FencingToken: solo.Job.FencingToken, EventType: core.EventCompleted, Summary: "done", TestsResult: "pass",
			}, nil)
			if sb.classifierUsageCount() != clfBefore {
				t.Fatalf("expected 0 classifier_usage rows on Solo-Origin fast path")
			}

			// (b) Cross-CLI Fast Path (UI prompt from backend) -> wakes ui waiter via backend in < 1s!
			wUI := sb.startWait(ui.Agent.AgentID, ui.CurrentInboxSeq, 10, 100)
			// Pre-trigger readiness settle so waiter enters WaitChange before submit.
			time.Sleep(250 * time.Millisecond)

			tEmit := time.Now()
			var cross core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "e2e2-cross", JobID: "e2e-job-cross",
				OriginAgentID: be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Build dark-mode toggle", IntentTags: []string{"ui", "frontend"},
			}, &cross)
			if cross.RoutingPath != "FAST_PATH" || cross.AwardedTo != ui.Agent.AgentID || cross.Job.Status != core.JobProvisional {
				t.Fatalf("expected FAST_PATH PROVISIONAL to ui, got %+v", cross)
			}
			outUI := wUI.await(t, 5*time.Second)
			wakeLat := time.Since(tEmit)
			if outUI.ExitCode != 0 || outUI.Res == nil || outUI.Res.Status != "woken" {
				t.Fatalf("ui wait failed: %+v", outUI)
			}
			if bk == "per_agent_doorbell" && outUI.Res.WokenBy != core.WokenByDoorbell && outUI.Res.WokenBy != core.WokenByEvent {
				t.Fatalf("expected doorbell wake, got woken_by=%q (lat=%v)", outUI.Res.WokenBy, wakeLat)
			}
			if wakeLat >= time.Second {
				t.Fatalf("wake latency %v exceeded < 1s doorbell/poll SLO (woken_by=%s)", wakeLat, outUI.Res.WokenBy)
			}
			ev = fmt.Sprintf("wake %d ms", wakeLat.Milliseconds())

			// UI claims & completes -> ORIGIN_RELAY delivered in job_seq order to be!
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "e2e2-claim", JobID: cross.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: cross.Job.FencingToken, EventType: core.EventClaimed, Summary: "claimed",
			}, nil)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "e2e2-comp", JobID: cross.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: cross.Job.FencingToken, EventType: core.EventCompleted, Summary: "toggle shipped", TestsResult: "pass",
			}, nil)
			var relays core.FeedPullResult
			sb.runCLIOK([]string{"feed", "pull", "-"}, core.FeedPullRequest{
				AgentID: be.Agent.AgentID, Lane: core.LaneOriginRelay, AutoAck: true,
			}, &relays)
			if len(relays.Items) < 3 {
				t.Fatalf("expected >=3 ORIGIN_RELAY items, got %d", len(relays.Items))
			}
			for i := 1; i < len(relays.Items); i++ {
				if relays.Items[i].JobSeq < relays.Items[i-1].JobSeq {
					t.Fatalf("ORIGIN_RELAY out of job_seq order: %+v", relays.Items)
				}
			}

			// (c) Bounded Negotiation tie on shared domain (complexity_hint="multi_domain") -> ACCEPT wins over ASSIST!
			var neg core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "e2e2-neg", JobID: "e2e-job-neg", ComplexityHint: core.ComplexityMultiDomain,
				OriginAgentID: un.Agent.AgentID, OriginProfile: un.Agent.Profile, OriginSessionID: un.Agent.SessionID,
				Prompt: "Survey caching options", IntentTags: []string{"research"},
			}, &neg)
			if neg.RoutingPath != "NEGOTIATION" {
				t.Fatalf("expected NEGOTIATION on tied research task, got %s", neg.RoutingPath)
			}
			sb.runCLIOK([]string{"job", "bid", "-"}, core.JobBid{RequestID: "b-be", JobID: neg.Job.JobID, AgentID: be.Agent.AgentID, Stance: core.StanceAccept, Confidence: 0.90}, nil)
			sb.runCLIOK([]string{"job", "bid", "-"}, core.JobBid{RequestID: "b-ui", JobID: neg.Job.JobID, AgentID: ui.Agent.AgentID, Stance: core.StanceAssist, Confidence: 0.40}, nil)
			var b3 core.JobBidResult
			sb.runCLIOK([]string{"job", "bid", "-"}, core.JobBid{RequestID: "b-un", JobID: neg.Job.JobID, AgentID: un.Agent.AgentID, Stance: core.StanceAssist, Confidence: 0.30}, &b3)
			if !b3.WindowClosed || b3.Job == nil || b3.Job.OwnerAgentID != be.Agent.AgentID {
				t.Fatalf("expected bid window early close awarding be, got %+v", b3)
			}

			// (d) On doorbell backend, verify Open-time fallback when SWARM_HOME/wake is unwritable!
			if bk == "per_agent_doorbell" {
				sbRO := newSandbox(t, "per_agent_doorbell")
				sbRO.initSwarm()
				_ = os.RemoveAll(filepath.Join(sbRO.swarmHome, "wake"))
				if err := os.WriteFile(filepath.Join(sbRO.swarmHome, "wake"), []byte("block-dir"), 0o600); err != nil {
					t.Fatal(err)
				}
				roA := registerOrchCLI(sbRO, "e2e-ro", "ro-1", "s-ro", "agy", nil)
				out, _, _ := sbRO.runCLI([]string{"wait", "--agent", roA.Agent.AgentID, "--after-seq", "999", "--timeout", "1", "--poll-ms", "100"}, "")
				var wr core.WaitResult
				if err := json.Unmarshal([]byte(out), &wr); err != nil || wr.WakeBackend != "sqlite_poll" {
					t.Fatalf("expected automatic fallback to sqlite_poll on unwritable wake dir, got raw=%s", out)
				}
			}
		})
	}
}

// E2E-2d (G2): PROVISIONAL winner never claims -> runner-up awarded immediately (no new bid window) -> runner-up expires -> BLOCKED.
func TestE2E_2d_ClaimTimeoutReRouteAndBlocked(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "no rebid"
			recordOutcome(t, "E2E-2d", col, &ev)

			sb := newSandbox(t, bk)
			sb.writeConfig(func(c *core.Config) {
				c.ClaimTimeoutMs = 900
				c.LeaseTTLMs = 15000
			})
			sb.runCLIInDir(sb.workDir, false, []string{"init", "--dir", sb.workDir}, "")

			orig := registerOrchCLI(sb, "e2e-orig", "orig-1", "s-o", "agy", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Docs", Tags: []string{"docs"}})
			// 2 eligible backend peers (primary beats runner-up by clear margin so Fast Path awards primary first).
			pri := registerOrchCLI(sb, "e2e-pri", "pri-1", "s-p", "claude", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Primary", Tags: []string{"backend", "api"}})
			run := registerOrchCLI(sb, "e2e-run", "run-1", "s-r", "codex", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "RunnerUp", Tags: []string{"backend"}})

			// Mark origin unavailable via exclusions? Even simpler: submit job with required_capabilities=["gpu"] held ONLY by pri and run!
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				AgentID: pri.Agent.AgentID, Profile: pri.Agent.Profile, SessionID: "s-p2", CLIHarness: "claude",
				Model: core.ModelInfo{Provider: "c", Name: "m", Capabilities: []string{"gpu"}},
				Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Primary", Tags: []string{"backend", "api"}},
			}, nil)
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				AgentID: run.Agent.AgentID, Profile: run.Agent.Profile, SessionID: "s-r2", CLIHarness: "codex",
				Model: core.ModelInfo{Provider: "o", Name: "m", Capabilities: []string{"gpu"}},
				Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "RunnerUp", Tags: []string{"backend"}},
			}, nil)

			var sub core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "e2e2d-sub", JobID: "e2e-job-timeout",
				OriginAgentID: orig.Agent.AgentID, OriginProfile: orig.Agent.Profile, OriginSessionID: orig.Agent.SessionID,
				Prompt: "GPU backend job", IntentTags: []string{"backend", "api"}, RequiredCapabilities: []string{"gpu"},
			}, &sub)
			if sub.AwardedTo != pri.Agent.AgentID || sub.Job.Status != core.JobProvisional {
				t.Fatalf("expected initial PROVISIONAL award to pri, got %+v", sub)
			}

			// Wait until claim_timeout expires, then sweep with stable holder -> MUST re-route directly to runner-up with 0 JOB_OFFERs!
			eventually(t, 4*time.Second, "claim timeout reroute to runner-up", func() bool {
				sb.runCLIOK([]string{"sweep", "--holder", "sw-e2e2d"}, nil, nil)
				var j core.JobEnvelope
				sb.runCLIOK([]string{"job", "get", sub.Job.JobID}, nil, &j)
				return j.OwnerAgentID == run.Agent.AgentID && j.Status == core.JobProvisional
			})
			db := sb.openDB()
			var offerCount int
			_ = db.QueryRow("SELECT COUNT(*) FROM inbox_items WHERE job_id = ? AND lane = ?", sub.Job.JobID, core.LaneJobOffer).Scan(&offerCount)
			if offerCount != 0 {
				t.Fatalf("expected 0 JOB_OFFER rows (no new bid window on runner-up re-route), got %d", offerCount)
			}

			// Runner-up ALSO never claims -> next sweep after timeout MUST transition job to BLOCKED!
			eventually(t, 4*time.Second, "no runner-up -> BLOCKED", func() bool {
				sb.runCLIOK([]string{"sweep", "--holder", "sw-e2e2d"}, nil, nil)
				var j core.JobEnvelope
				sb.runCLIOK([]string{"job", "get", sub.Job.JobID}, nil, &j)
				return j.Status == core.JobBlocked
			})
		})
	}
}

// E2E-3: 3-stage depends_on_job_ids pipeline (A -> B -> C), artifact & summary inheritance, READY_FOR_SYNTHESIS, 0 classifier calls.
func TestE2E_3_SequentialPipeline(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "0 clf calls"
			recordOutcome(t, "E2E-3", col, &ev)

			sb := newSandbox(t, bk)
			sb.initSwarm()

			be := registerOrchCLI(sb, "e2e-be", "be-1", "s-be", "agy", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}})
			ui := registerOrchCLI(sb, "e2e-ui", "ui-1", "s-ui", "claude", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI", Tags: []string{"ui"}})
			doc := registerOrchCLI(sb, "e2e-doc", "doc-1", "s-doc", "codex", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Docs", Tags: []string{"docs"}})

			clfBefore := sb.classifierUsageCount()

			var root core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "p-root", JobID: "e2e-pipe-root",
				OriginAgentID: be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Ship feature end-to-end", IntentTags: []string{"backend"},
			}, &root)

			var jA, jB, jC core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "p-a", JobID: "e2e-pipe-A", ParentJobID: root.Job.JobID, ParentFencingToken: root.Job.FencingToken,
				OriginAgentID: be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Design UI spec", IntentTags: []string{"ui"},
			}, &jA)
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "p-b", JobID: "e2e-pipe-B", ParentJobID: root.Job.JobID, ParentFencingToken: root.Job.FencingToken,
				DependsOnJobIDs: []string{jA.Job.JobID},
				OriginAgentID:   be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Implement backend API", IntentTags: []string{"backend"},
			}, &jB)
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "p-c", JobID: "e2e-pipe-C", ParentJobID: root.Job.JobID, ParentFencingToken: root.Job.FencingToken,
				DependsOnJobIDs: []string{jB.Job.JobID},
				OriginAgentID:   be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Write user docs", IntentTags: []string{"docs"},
			}, &jC)

			if jB.Job.Status != core.JobWaitingOnDeps || jC.Job.Status != core.JobWaitingOnDeps {
				t.Fatalf("expected B & C WAITING_ON_DEPS, got B=%s C=%s", jB.Job.Status, jC.Job.Status)
			}

			// Complete A with artifact_refs + summary -> B MUST unblock and inherit BOTH!
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "a-claim", JobID: jA.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: jA.Job.FencingToken, EventType: core.EventClaimed,
			}, nil)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "a-done", JobID: jA.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: jA.Job.FencingToken, EventType: core.EventCompleted,
				Summary: "UI spec v1 finalized", ArtifactRefs: []string{"blob:sha256:ui-spec-v1"}, TestsResult: "pass",
			}, nil)

			var bNow core.JobEnvelope
			sb.runCLIOK([]string{"job", "get", jB.Job.JobID}, nil, &bNow)
			if bNow.Status != core.JobConfirmed || bNow.OwnerAgentID != be.Agent.AgentID {
				t.Fatalf("expected B auto-unblocked CONFIRMED on be, got status=%s owner=%s", bNow.Status, bNow.OwnerAgentID)
			}
			if !strings.Contains(strings.Join(bNow.ContextRefs, ","), "blob:sha256:ui-spec-v1") {
				t.Fatalf("expected B to inherit upstream artifact_refs, got %v", bNow.ContextRefs)
			}
			if !strings.Contains(bNow.Prompt, "UI spec v1 finalized") {
				t.Fatalf("expected B to inherit upstream completion summary in prompt, got %q", bNow.Prompt)
			}

			// Arm C's waiter on doc, then complete B -> C unblocks & wakes doc!
			wDoc := sb.startWait(doc.Agent.AgentID, doc.CurrentInboxSeq, 10, 100)
			time.Sleep(250 * time.Millisecond)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "b-done", JobID: jB.Job.JobID, AgentID: be.Agent.AgentID,
				FencingToken: bNow.FencingToken, EventType: core.EventCompleted,
				Summary: "API shipped", ArtifactRefs: []string{"blob:sha256:api-v1"}, TestsResult: "pass",
			}, nil)
			outDoc := wDoc.await(t, 5*time.Second)
			if outDoc.ExitCode != 0 || outDoc.Res == nil || outDoc.Res.Status != "woken" {
				t.Fatalf("expected doc woken for stage C, got %+v", outDoc)
			}

			var cNow core.JobEnvelope
			sb.runCLIOK([]string{"job", "get", jC.Job.JobID}, nil, &cNow)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "c-claim", JobID: jC.Job.JobID, AgentID: doc.Agent.AgentID,
				FencingToken: cNow.FencingToken, EventType: core.EventClaimed,
			}, nil)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "c-done", JobID: jC.Job.JobID, AgentID: doc.Agent.AgentID,
				FencingToken: cNow.FencingToken, EventType: core.EventCompleted, Summary: "Docs published", TestsResult: "pass",
			}, nil)

			var rootNow core.JobEnvelope
			sb.runCLIOK([]string{"job", "get", root.Job.JobID}, nil, &rootNow)
			if rootNow.Status != core.JobReadyForSynthesis {
				t.Fatalf("expected parent READY_FOR_SYNTHESIS, got %s", rootNow.Status)
			}
			if sb.classifierUsageCount() != clfBefore {
				t.Fatalf("expected 0 classifier_usage rows during sequential pipeline")
			}
		})
	}
}

// E2E-3b (G2): Child A -> FAILED transitively blocks B and C (UPSTREAM_FAILED), wakes parent & ORIGIN_RELAY, C never OPEN_FOR_TRIAGE.
func TestE2E_3b_UpstreamFailurePropagation(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "C never open"
			recordOutcome(t, "E2E-3b", col, &ev)

			sb := newSandbox(t, bk)
			sb.initSwarm()

			be := registerOrchCLI(sb, "e2e-be", "be-1", "s-be", "agy", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}})
			ui := registerOrchCLI(sb, "e2e-ui", "ui-1", "s-ui", "claude", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI", Tags: []string{"ui"}})
			_ = registerOrchCLI(sb, "e2e-doc", "doc-1", "s-doc", "codex", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Docs", Tags: []string{"docs"}})

			var root, jA, jB, jC core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "f-root", JobID: "e2e-fail-root",
				OriginAgentID: be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Pipeline failure test", IntentTags: []string{"backend"},
			}, &root)
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "f-a", JobID: "e2e-fail-A", ParentJobID: root.Job.JobID, ParentFencingToken: root.Job.FencingToken,
				OriginAgentID: be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Stage A", IntentTags: []string{"ui"},
			}, &jA)
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "f-b", JobID: "e2e-fail-B", ParentJobID: root.Job.JobID, ParentFencingToken: root.Job.FencingToken,
				DependsOnJobIDs: []string{jA.Job.JobID},
				OriginAgentID:   be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Stage B", IntentTags: []string{"backend"},
			}, &jB)
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "f-c", JobID: "e2e-fail-C", ParentJobID: root.Job.JobID, ParentFencingToken: root.Job.FencingToken,
				DependsOnJobIDs: []string{jB.Job.JobID},
				OriginAgentID:   be.Agent.AgentID, OriginProfile: be.Agent.Profile, OriginSessionID: be.Agent.SessionID,
				Prompt: "Stage C", IntentTags: []string{"docs"},
			}, &jC)

			// A claims and FAILS -> BOTH B and C MUST become BLOCKED (UPSTREAM_FAILED)!
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "fa-claim", JobID: jA.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: jA.Job.FencingToken, EventType: core.EventClaimed,
			}, nil)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "fa-fail", JobID: jA.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: jA.Job.FencingToken, EventType: core.EventFailed, Summary: "Compile error", TestsResult: "fail",
			}, nil)

			var bNow, cNow core.JobEnvelope
			sb.runCLIOK([]string{"job", "get", jB.Job.JobID}, nil, &bNow)
			sb.runCLIOK([]string{"job", "get", jC.Job.JobID}, nil, &cNow)
			if bNow.Status != core.JobBlocked || !strings.Contains(bNow.ResultSummary, "UPSTREAM_FAILED") {
				t.Fatalf("expected B BLOCKED (UPSTREAM_FAILED), got status=%s summary=%q", bNow.Status, bNow.ResultSummary)
			}
			if cNow.Status != core.JobBlocked || !strings.Contains(cNow.ResultSummary, "UPSTREAM_FAILED") {
				t.Fatalf("expected C transitively BLOCKED (UPSTREAM_FAILED), got status=%s summary=%q", cNow.Status, cNow.ResultSummary)
			}
			// Verify C never had any JOB_OFFER or CLAIMED events (never reached OPEN_FOR_TRIAGE).
			db := sb.openDB()
			var cEvents int
			_ = db.QueryRow("SELECT COUNT(*) FROM job_events WHERE job_id = ? AND event_type = ?", jC.Job.JobID, core.EventClaimed).Scan(&cEvents)
			if cEvents != 0 || cNow.FencingToken != 0 {
				t.Fatalf("C should never have entered triage/award: events=%d token=%d", cEvents, cNow.FencingToken)
			}
			// Verify parent owner received URGENT UPSTREAM_FAILED wake AND ORIGIN_RELAY received BLOCKED events.
			var urg core.FeedPullResult
			sb.runCLIOK([]string{"feed", "pull", "-"}, core.FeedPullRequest{AgentID: be.Agent.AgentID, Lane: core.LaneUrgent}, &urg)
			foundUrg := false
			for _, it := range urg.Items {
				if it.EventType == "UPSTREAM_FAILED" {
					foundUrg = true
				}
			}
			if !foundUrg {
				t.Fatalf("expected URGENT UPSTREAM_FAILED to parent owner, got %+v", urg.Items)
			}
		})
	}
}

// E2E-4: Safe pending-question round-trip (option capture + free-text NOT captured + 409 duplicate rejection).
func TestE2E_4_PendingQuestionRoundTrip(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "safe+409 dup"
			recordOutcome(t, "E2E-4", col, &ev)

			sb := newSandbox(t, bk)
			sb.initSwarm()

			orig := registerOrchCLI(sb, "e2e-orig", "orig-1", "s-orig", "agy", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}})
			worker := registerOrchCLI(sb, "e2e-ui", "ui-1", "s-ui", "claude", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI", Tags: []string{"ui"}})

			var sub core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "q-sub", JobID: "e2e-job-q",
				OriginAgentID: orig.Agent.AgentID, OriginProfile: orig.Agent.Profile, OriginSessionID: orig.Agent.SessionID,
				Prompt: "Pick DB engine", IntentTags: []string{"ui"},
			}, &sub)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "q-claim", JobID: sub.Job.JobID, AgentID: worker.Agent.AgentID,
				FencingToken: sub.Job.FencingToken, EventType: core.EventClaimed,
			}, nil)

			// Drain initial relays so wait wakes cleanly on NEEDS_HUMAN_INPUT.
			var drain core.FeedPullResult
			sb.runCLIOK([]string{"feed", "pull", "-"}, core.FeedPullRequest{AgentID: orig.Agent.AgentID, Lane: core.LaneOriginRelay, AutoAck: true}, &drain)
			wOrig := sb.startWait(orig.Agent.AgentID, drain.CurrentInboxSeq, 10, 100)
			time.Sleep(250 * time.Millisecond)

			var qUpd core.JobUpdateResult
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "q-ask", JobID: sub.Job.JobID, AgentID: worker.Agent.AgentID,
				FencingToken: sub.Job.FencingToken, EventType: core.EventNeedsHumanInput,
				Summary: "Choose database backend?", Options: []string{"1: PostgreSQL", "2: SQLite"},
			}, &qUpd)
			if qUpd.QuestionID == "" {
				t.Fatalf("expected non-empty question_id")
			}
			outOrig := wOrig.await(t, 5*time.Second)
			if outOrig.ExitCode != 0 || outOrig.Res == nil || outOrig.Res.Status != "woken" {
				t.Fatalf("origin not woken on NEEDS_HUMAN_INPUT: %+v", outOrig)
			}

			// 1. Unrelated free text with AutoCapture=true MUST NOT be captured (§10)!
			var ign core.JobAnswerQuestionResult
			sb.runCLIOK([]string{"job", "answer", "-"}, core.JobAnswerQuestionRequest{
				RequestID: "q-free", QuestionID: qUpd.QuestionID,
				Answer: "hey also check the sidebar CSS later", SessionID: orig.Agent.SessionID, AutoCapture: true,
			}, &ign)
			if ign.Resolved {
				t.Fatalf("§10 violation: unrelated free text was captured as question answer!")
			}

			// 2. Matching option number ("2") resolves cleanly and wakes worker via URGENT!
			var wPullBefore core.FeedPullResult
			sb.runCLIOK([]string{"feed", "pull", "-"}, core.FeedPullRequest{AgentID: worker.Agent.AgentID, Lane: core.LaneUrgent, AutoAck: true}, &wPullBefore)
			wWorker := sb.startWait(worker.Agent.AgentID, wPullBefore.CurrentInboxSeq, 10, 100)
			time.Sleep(250 * time.Millisecond)

			var ansRes core.JobAnswerQuestionResult
			sb.runCLIOK([]string{"job", "answer", "-"}, core.JobAnswerQuestionRequest{
				RequestID: "q-ans2", QuestionID: qUpd.QuestionID,
				Answer: "2", SessionID: orig.Agent.SessionID, AutoCapture: true,
			}, &ansRes)
			if !ansRes.Resolved {
				t.Fatalf("expected option '2' to resolve question")
			}
			outW := wWorker.await(t, 5*time.Second)
			if outW.ExitCode != 0 || outW.Res == nil || len(outW.Res.Events) == 0 || outW.Res.Events[0].Body != "2: SQLite" {
				t.Fatalf("expected worker woken with '2: SQLite', got %+v", outW)
			}

			// 3. Duplicate answer -> 409 QUESTION_ALREADY_RESOLVED and MUST NOT reach worker inbox!
			_, stderr, code := sb.runCLI([]string{"job", "answer", "-"}, fmt.Sprintf(`{"request_id":"q-dup","question_id":%q,"answer":"1","session_id":"other"}`, qUpd.QuestionID))
			if code == 0 || !strings.Contains(stderr, "QUESTION_ALREADY_RESOLVED") {
				t.Fatalf("expected 409 QUESTION_ALREADY_RESOLVED on duplicate answer, got code=%d stderr=%q", code, stderr)
			}
			var wAfter core.FeedPullResult
			sb.runCLIOK([]string{"feed", "pull", "-"}, core.FeedPullRequest{AgentID: worker.Agent.AgentID, Lane: core.LaneUrgent}, &wAfter)
			if len(wAfter.Items) != 1 {
				t.Fatalf("duplicate answer leaked into worker inbox: %+v", wAfter.Items)
			}
		})
	}
}

// E2E-4b (G2): Hard-kill origin wait process mid-job; reconnect with new session_id replays strictly unacked ORIGIN_RELAY rows in job_seq order.
func TestE2E_4b_CrashDurableOriginRelayReplay(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "exact replay"
			recordOutcome(t, "E2E-4b", col, &ev)

			sb := newSandbox(t, bk)
			sb.initSwarm()

			orig := registerOrchCLI(sb, "e2e-orig-c", "orig-crash", "s-orig-1", "agy", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}})
			ui := registerOrchCLI(sb, "e2e-ui-c", "ui-crash", "s-ui-1", "claude", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI", Tags: []string{"ui"}})

			var sub core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "c-sub", JobID: "e2e-job-crash",
				OriginAgentID: orig.Agent.AgentID, OriginProfile: orig.Agent.Profile, OriginSessionID: orig.Agent.SessionID,
				Prompt: "Crash replay test", IntentTags: []string{"ui"},
			}, &sub)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "c-claim", JobID: sub.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: sub.Job.FencingToken, EventType: core.EventClaimed, Summary: "claimed",
			}, nil)

			// Ack ONLY the first two ORIGIN_RELAY rows (routed + claimed).
			var p1 core.FeedPullResult
			sb.runCLIOK([]string{"feed", "pull", "-"}, core.FeedPullRequest{
				AgentID: orig.Agent.AgentID, Lane: core.LaneOriginRelay, AutoAck: true,
			}, &p1)
			ackedIDs := make(map[string]bool)
			for _, it := range p1.Items {
				ackedIDs[it.InboxID] = true
			}

			// Start origin waiter, emit MILESTONE + COMPLETED, then hard-kill waiter process BEFORE acking!
			wCrash := sb.startWait(orig.Agent.AgentID, p1.CurrentInboxSeq, 30, 100)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "c-ms", JobID: sub.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: sub.Job.FencingToken, EventType: core.EventMilestone, PhaseChanged: true, Summary: "phase 2",
			}, nil)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "c-done", JobID: sub.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: sub.Job.FencingToken, EventType: core.EventCompleted, Summary: "shipped", TestsResult: "pass",
			}, nil)
			// Hard-kill waiter (simulates taskkill /F crash before ack_ids[]).
			if wCrash.cmd.Process != nil {
				_ = wCrash.cmd.Process.Kill()
			}
			// Mark old session DONE/crashed and reconnect with a BRAND-NEW session_id under same profile!
			sb.runCLIOK([]string{"agent", "heartbeat", "-"}, core.AgentHeartbeatRequest{
				AgentID: orig.Agent.AgentID, Status: core.StatusDone,
			}, nil)

			var reconn core.AgentRegisterResult
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				AgentID: "e2e-orig-reborn", Profile: orig.Agent.Profile, SessionID: "s-orig-brand-new",
				CLIHarness: "agy", Model: core.ModelInfo{Provider: "g", Name: "m"},
			}, &reconn)

			if len(reconn.ReplayedOriginRelays) != 2 {
				t.Fatalf("expected strictly 2 unacked replayed ORIGIN_RELAY rows (MILESTONE + COMPLETED), got %d: %+v", len(reconn.ReplayedOriginRelays), reconn.ReplayedOriginRelays)
			}
			for i, it := range reconn.ReplayedOriginRelays {
				if ackedIDs[it.InboxID] {
					t.Fatalf("already-acked ORIGIN_RELAY row %s was illegally replayed!", it.InboxID)
				}
				if i > 0 && it.JobSeq <= reconn.ReplayedOriginRelays[i-1].JobSeq {
					t.Fatalf("replayed ORIGIN_RELAY out of job_seq order: %+v", reconn.ReplayedOriginRelays)
				}
			}
		})
	}
}

// E2E-5: Parent-hosted subagents, real git worktrees, Windows path-identity locks, TTL expiry, job_verify_merge, DONE redirect.
func TestE2E_5_SubagentsWorktreesLocksVerifyMerge(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "0 stale mrg"
			recordOutcome(t, "E2E-5", col, &ev)

			sb := newSandbox(t, bk)
			sb.runGit(sb.workDir, "init")
			_ = os.MkdirAll(filepath.Join(sb.workDir, "src"), 0o755)
			_ = os.WriteFile(filepath.Join(sb.workDir, "src", "foo.go"), []byte("package src\n"), 0o644)
			sb.runGit(sb.workDir, "add", ".")
			sb.runGit(sb.workDir, "commit", "-m", "init")
			wtA := filepath.Join(sb.rootDir, "wt-a")
			wtB := filepath.Join(sb.rootDir, "wt-b")
			sb.runGit(sb.workDir, "worktree", "add", "-b", "worker/a", wtA)
			sb.runGit(sb.workDir, "worktree", "add", "-b", "worker/b", wtB)
			sb.initSwarm()

			parent := registerOrchCLI(sb, "e2e-lead", "lead-1", "s-lead", "agy", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Lead", Tags: []string{"backend"}})
			var wA, wB core.AgentRegisterResult
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				AgentID: "e2e-wA", SessionID: "s-wA", AgentTier: core.TierWorker, ParentAgentID: parent.Agent.AgentID,
				CLIHarness: "agy", WorkspaceRoot: wtA, Model: core.ModelInfo{Provider: "g", Name: "m"},
			}, &wA)
			sb.runCLIOK([]string{"agent", "register", "-"}, core.AgentRegisterRequest{
				AgentID: "e2e-wB", SessionID: "s-wB", AgentTier: core.TierWorker, ParentAgentID: parent.Agent.AgentID,
				CLIHarness: "agy", WorkspaceRoot: wtB, Model: core.ModelInfo{Provider: "g", Name: "m"},
			}, &wB)

			// 1. Separate worktrees -> 0 conflicts on same file!
			var lA, lB core.LockAcquireResult
			sb.runCLIOK([]string{"lock", "acquire", "-"}, map[string]any{"agent_id": wA.Agent.AgentID, "worktree_root": wtA, "paths": []string{`src\Foo.go`}, "ttl_ms": 60000}, &lA)
			sb.runCLIOK([]string{"lock", "acquire", "-"}, map[string]any{"agent_id": wB.Agent.AgentID, "worktree_root": wtB, "paths": []string{"src/foo.go"}, "ttl_ms": 60000}, &lB)
			if len(lA.ConflictHolders) != 0 || len(lB.ConflictHolders) != 0 {
				t.Fatalf("expected 0 conflicts across separate worktrees, got A=%+v B=%+v", lA, lB)
			}

			// 2. Path identity in SAME worktree: backslash/forward-slash ALWAYS conflicts; case variants conflict on Windows/macOS!
			variants := []string{"src/Foo.go"}
			if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
				variants = []string{"src/foo.go", "SRC/foo.go"}
			}
			for _, variant := range variants {
				var cRes core.LockAcquireResult
				sb.runCLIOK([]string{"lock", "acquire", "-"}, map[string]any{"agent_id": wB.Agent.AgentID, "worktree_root": wtA, "paths": []string{variant}, "ttl_ms": 60000}, &cRes)
				if len(cRes.ConflictHolders) != 1 || cRes.ConflictHolders[0].HolderAgentID != wA.Agent.AgentID {
					t.Fatalf("path identity failure for %q vs src\\Foo.go: got %+v", variant, cRes)
				}
			}
			var alertPull core.FeedPullResult
			sb.runCLIOK([]string{"feed", "pull", "-"}, core.FeedPullRequest{AgentID: wA.Agent.AgentID, Lane: core.LaneUrgent, AutoAck: true}, &alertPull)
			if len(alertPull.Items) < len(variants) || alertPull.Items[0].EventType != core.KindConflictAlert {
				t.Fatalf("expected URGENT CONFLICT_ALERT on holder, got %+v", alertPull.Items)
			}

			// 3. Lock TTL expiry releases lock cleanly!
			sb.runCLIOK([]string{"lock", "acquire", "-"}, map[string]any{"agent_id": wA.Agent.AgentID, "worktree_root": wtA, "paths": []string{"src/ttl.go"}, "ttl_ms": 300}, nil)
			eventually(t, 3*time.Second, "lock TTL expiry", func() bool {
				var r core.LockAcquireResult
				sb.runCLIOK([]string{"lock", "acquire", "-"}, map[string]any{"agent_id": wB.Agent.AgentID, "worktree_root": wtA, "paths": []string{"src/ttl.go"}, "ttl_ms": 5000}, &r)
				return len(r.ConflictHolders) == 0
			})

			// 4. Real git commit in wtA + job_verify_merge (valid PASS, stale fencing_token 409, wrong head_sha 409)!
			var jobRes core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "m-sub", JobID: "e2e-job-merge", WorkspaceMode: core.WorkspaceWorktree,
				OriginAgentID: parent.Agent.AgentID, OriginProfile: parent.Agent.Profile, OriginSessionID: parent.Agent.SessionID,
				Prompt: "Worktree commit", IntentTags: []string{"backend"},
			}, &jobRes)
			_ = os.WriteFile(filepath.Join(wtA, "src", "foo.go"), []byte("package src\n// updated\n"), 0o644)
			sb.runGit(wtA, "add", "src/foo.go")
			sb.runGit(wtA, "commit", "-m", "worker a edit")
			headSHA := sb.runGit(wtA, "rev-parse", "HEAD")

			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "m-done", JobID: jobRes.Job.JobID, AgentID: parent.Agent.AgentID,
				FencingToken: jobRes.Job.FencingToken, EventType: core.EventCompleted,
				Summary: "committed", MergeRef: &core.MergeRef{Branch: "worker/a", HeadSHA: headSHA}, TestsResult: "pass",
			}, nil)

			var vm core.JobVerifyMergeResult
			sb.runCLIOK([]string{"job", "verify-merge", "-"}, map[string]any{"job_id": jobRes.Job.JobID, "fencing_token": jobRes.Job.FencingToken, "head_sha": headSHA}, &vm)
			if !vm.Verified || vm.HeadSHA != headSHA {
				t.Fatalf("expected verify-merge PASS, got %+v", vm)
			}
			_, stderr1, code1 := sb.runCLI([]string{"job", "verify-merge", "-"}, fmt.Sprintf(`{"job_id":%q,"fencing_token":999,"head_sha":%q}`, jobRes.Job.JobID, headSHA))
			if code1 == 0 || !strings.Contains(stderr1, "STALE_MERGE_REJECTED") {
				t.Fatalf("expected 409 STALE_MERGE_REJECTED for stale fencing_token, got code=%d stderr=%q", code1, stderr1)
			}
			_, stderr2, code2 := sb.runCLI([]string{"job", "verify-merge", "-"}, fmt.Sprintf(`{"job_id":%q,"fencing_token":%d,"head_sha":"deadbeef"}`, jobRes.Job.JobID, jobRes.Job.FencingToken))
			if code2 == 0 || !strings.Contains(stderr2, "STALE_MERGE_REJECTED") {
				t.Fatalf("expected 409 STALE_MERGE_REJECTED for mismatched head_sha, got code=%d stderr=%q", code2, stderr2)
			}

			// 5. DONE child auto-releases locks AND redirects @mention URGENT to parent_agent_id!
			sb.runCLIOK([]string{"agent", "heartbeat", "-"}, core.AgentHeartbeatRequest{AgentID: wA.Agent.AgentID, Status: core.StatusDone}, nil)
			var afterDone core.LockAcquireResult
			sb.runCLIOK([]string{"lock", "acquire", "-"}, map[string]any{"agent_id": wB.Agent.AgentID, "worktree_root": wtA, "paths": []string{"src/foo.go"}, "ttl_ms": 5000}, &afterDone)
			if len(afterDone.ConflictHolders) != 0 {
				t.Fatalf("expected DONE child lock auto-released, got conflict %+v", afterDone.ConflictHolders)
			}
			var bp core.BoardPostResult
			sb.runCLIOK([]string{"board", "post", "-"}, core.BoardPostRequest{
				RequestID: "redir-1", AuthorID: wB.Agent.AgentID, Kind: core.KindQuestion,
				Summary: "Follow-up for wA", Body: "Check edge case", Mentions: []string{wA.Agent.AgentID},
			}, &bp)
			if len(bp.UrgentRecipients) != 1 || bp.UrgentRecipients[0] != parent.Agent.AgentID {
				t.Fatalf("expected URGENT for DONE worker redirected to parent %s, got %v", parent.Agent.AgentID, bp.UrgentRecipients)
			}
		})
	}
}

// E2E-5b (G2): CONFIRMED owner lease expires in shared workspace -> AWAITING_RECOVERY_CONFIRM + NEEDS_HUMAN_INPUT (3 canonical options).
func TestE2E_5b_SharedWorkspaceCrashRecoveryConfirm(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "recovery ask"
			recordOutcome(t, "E2E-5b", col, &ev)

			sb := newSandbox(t, bk)
			sb.writeConfig(func(c *core.Config) {
				c.LeaseTTLMs = 900
			})
			sb.runCLIInDir(sb.workDir, false, []string{"init", "--dir", sb.workDir}, "")

			orig := registerOrchCLI(sb, "e2e-orig", "orig-1", "s-o", "agy", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}})
			ui := registerOrchCLI(sb, "e2e-ui", "ui-1", "s-u", "claude", &core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI", Tags: []string{"ui"}})

			var sub core.JobSubmitResult
			sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
				RequestID: "sh-sub", JobID: "e2e-job-shared", WorkspaceMode: core.WorkspaceShared,
				OriginAgentID: orig.Agent.AgentID, OriginProfile: orig.Agent.Profile, OriginSessionID: orig.Agent.SessionID,
				Prompt: "Edit shared UI file", IntentTags: []string{"ui"},
			}, &sub)
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "sh-claim", JobID: sub.Job.JobID, AgentID: ui.Agent.AgentID,
				FencingToken: sub.Job.FencingToken, EventType: core.EventClaimed,
			}, nil)

			// Let ui's CONFIRMED lease expire without heartbeating, then sweep with stable holder -> MUST enter AWAITING_RECOVERY_CONFIRM!
			eventually(t, 4*time.Second, "shared crash -> AWAITING_RECOVERY_CONFIRM", func() bool {
				sb.runCLIOK([]string{"agent", "heartbeat", "-"}, core.AgentHeartbeatRequest{AgentID: orig.Agent.AgentID}, nil)
				sb.runCLIOK([]string{"sweep", "--holder", "sw-e2e5b"}, nil, nil)
				var j core.JobEnvelope
				sb.runCLIOK([]string{"job", "get", sub.Job.JobID}, nil, &j)
				return j.Status == core.JobAwaitingRecoveryConfirm
			})

			var rel core.FeedPullResult
			sb.runCLIOK([]string{"feed", "pull", "-"}, core.FeedPullRequest{AgentID: orig.Agent.AgentID, Lane: core.LaneOriginRelay}, &rel)
			foundRec := false
			var qID string
			for _, it := range rel.Items {
				if it.EventType == core.EventNeedsHumanInput && len(it.Options) == 3 &&
					strings.Contains(it.Options[0], "Reassign") && strings.Contains(it.Options[1], "Abort") && strings.Contains(it.Options[2], "continue") {
					foundRec = true
					qID = it.QuestionID
				}
			}
			if !foundRec || qID == "" {
				t.Fatalf("expected NEEDS_HUMAN_INPUT with 3 canonical recovery options, got %+v", rel.Items)
			}
			// Human replies "1" -> job reassigns cleanly to surviving origin!
			sb.runCLIOK([]string{"job", "answer", "-"}, core.JobAnswerQuestionRequest{
				RequestID: "sh-ans1", QuestionID: qID, Answer: "1", SessionID: orig.Agent.SessionID,
			}, nil)
			var jAfter core.JobEnvelope
			sb.runCLIOK([]string{"job", "get", sub.Job.JobID}, nil, &jAfter)
			if jAfter.OwnerAgentID != orig.Agent.AgentID || jAfter.Status != core.JobConfirmed {
				t.Fatalf("expected job reassigned to orig CONFIRMED after option 1, got owner=%s status=%s", jAfter.OwnerAgentID, jAfter.Status)
			}
		})
	}
}

// E2E-6: Real `swarmctl mcp` stdio JSON-RPC (exact 20 tools by name + global bypass TRAILER_ONLY) + dormant hook p95 < 100ms over 20 runs.
func TestE2E_6_LiveMCPHooksAndGlobalBypass(t *testing.T) {
	ev := ""
	recordOutcome(t, "E2E-6", "door", &ev)

	sb := newSandbox(t, "per_agent_doorbell")
	sb.writeConfig(func(c *core.Config) {
		// 10+ sequential CLI task loops (~45 subprocess spawns) exceed the 1.5s default E2E lease TTL on slower CI VMs.
		c.LeaseTTLMs = 30000
	})
	sb.runCLIInDir(sb.workDir, false, []string{"init", "--dir", sb.workDir}, "")

	// 1. Spawn real `swarmctl mcp` process over stdio pipes!
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, testBinPath, "mcp")
	cmd.Dir = sb.workDir
	cmd.Env = sb.env(true)
	inPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	outPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = inPipe.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})

	sc := bufio.NewScanner(outPipe)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	callRPC := func(id int, method string, params any) map[string]any {
		req := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
		if params != nil {
			req["params"] = params
		}
		b, _ := json.Marshal(req)
		if _, err := inPipe.Write(append(b, '\n')); err != nil {
			t.Fatalf("write rpc %s: %v", method, err)
		}
		if !sc.Scan() {
			t.Fatalf("eof reading rpc %s (err=%v)", method, sc.Err())
		}
		var resp map[string]any
		if err := json.Unmarshal(sc.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal rpc %s: %v", method, err)
		}
		if resp["error"] != nil {
			t.Fatalf("rpc %s returned error: %+v", method, resp["error"])
		}
		return resp["result"].(map[string]any)
	}

	initRes := callRPC(1, "initialize", map[string]any{})
	if initRes["protocolVersion"] == "" {
		t.Fatalf("empty initialize protocolVersion")
	}

	// Verify ALL 20 §9.2 MCP primitives by exact name!
	listRes := callRPC(2, "tools/list", map[string]any{})
	toolsRaw := listRes["tools"].([]any)
	gotTools := make(map[string]bool)
	for _, tr := range toolsRaw {
		gotTools[tr.(map[string]any)["name"].(string)] = true
	}
	wantTools := []string{
		"agent_register", "agent_heartbeat", "agent_set_role", "agent_list",
		"job_submit", "job_bid", "job_update", "job_answer_question", "job_handoff", "job_attach", "job_rate", "job_verify_merge",
		"board_post", "board_edit", "feed_pull", "board_search",
		"lock_acquire", "lock_release", "blob_put", "blob_get",
	}
	if len(gotTools) != len(wantTools) {
		t.Fatalf("expected exactly %d MCP tools, got %d: %v", len(wantTools), len(gotTools), gotTools)
	}
	for _, w := range wantTools {
		if !gotTools[w] {
			t.Fatalf("missing required §9.2 MCP tool %q", w)
		}
	}

	// Exercise live tools/call: register two agents + post global bypass -> lands in CriticalTrailer (delivery_mode=TRAILER_ONLY)!
	callRPC(3, "tools/call", map[string]any{
		"name": "agent_register",
		"arguments": core.AgentRegisterRequest{
			AgentID: "e2e-mcp-a", Profile: "mcp-a", SessionID: "s-ma", CLIHarness: "claude-code",
			Model:       core.ModelInfo{Provider: "a", Name: "m"},
			Fingerprint: &core.ContextFingerprint{WorkState: core.WorkStateWorking, ActiveJobs: []core.ActiveJobRef{{JobID: "j1", RootJobID: "root-mcp"}}},
		},
	})
	callRPC(4, "tools/call", map[string]any{
		"name": "agent_register",
		"arguments": core.AgentRegisterRequest{
			AgentID: "e2e-mcp-b", Profile: "mcp-b", SessionID: "s-mb", CLIHarness: "antigravity-cli",
			Model:       core.ModelInfo{Provider: "g", Name: "m"},
			Fingerprint: &core.ContextFingerprint{WorkState: core.WorkStateWorking, ActiveJobs: []core.ActiveJobRef{{JobID: "j2", RootJobID: "root-mcp"}}},
		},
	})
	callRPC(5, "tools/call", map[string]any{
		"name": "board_post",
		"arguments": core.BoardPostRequest{
			RequestID: "mcp-gb-1", AuthorID: "e2e-mcp-a", RootJobID: "root-mcp",
			Kind: core.KindFinding, BlastRadius: core.BlastGlobal,
			Summary: "Global TLS 1.3 policy", Body: "All outbound calls must enforce TLS 1.3.",
		},
	})
	pullToolRes := callRPC(6, "tools/call", map[string]any{
		"name":      "feed_pull",
		"arguments": core.FeedPullRequest{AgentID: "e2e-mcp-b", Lane: core.LaneRoutine},
	})
	contentText := pullToolRes["content"].([]any)[0].(map[string]any)["text"].(string)
	var fp core.FeedPullResult
	if err := json.Unmarshal([]byte(contentText), &fp); err != nil {
		t.Fatalf("parse MCP feed_pull text: %v", err)
	}
	if fp.CriticalTrailer == nil || fp.CriticalTrailer.Count != 1 || len(fp.Items) != 0 {
		t.Fatalf("expected global bypass in CriticalTrailer outside K_max via MCP, got items=%d trailer=%+v", len(fp.Items), fp.CriticalTrailer)
	}

	// 2. Dormant hook latency across 20 runs on non-swarm directory (assert p95 < 100ms, report p50/p95)!
	emptyDir := filepath.Join(sb.rootDir, "no-swarm-here")
	_ = os.MkdirAll(emptyDir, 0o700)
	var latsMs []float64
	payload := fmt.Sprintf(`{"cwd":%q,"conversationId":"c1","invocationNum":0}`, emptyDir)
	for i := 0; i < 20; i++ {
		t0 := time.Now()
		out, _, code := sb.runCLIInDir(emptyDir, false, []string{"hook", "agy", "PreInvocation"}, payload)
		dt := float64(time.Since(t0).Microseconds()) / 1000.0
		if code != 0 || strings.TrimSpace(out) != "{}" {
			t.Fatalf("dormant hook iter %d failed: code=%d out=%q", i, code, out)
		}
		latsMs = append(latsMs, dt)
	}
	sort.Float64s(latsMs)
	p50 := latsMs[len(latsMs)/2]
	p95 := latsMs[int(math.Ceil(0.95*float64(len(latsMs))))-1]
	t.Logf("dormant hook 20 runs: p50=%.1fms p95=%.1fms", p50, p95)
	if p95 >= 100.0 {
		t.Fatalf("dormant hook p95=%.1fms exceeded <100ms gate", p95)
	}
	ev = fmt.Sprintf("20t p95 %.0fms", p95)
}

// E2E-6b (G4): Explicit §11.4 "0 mid-thought routine injections" test for BOTH hook claude and hook agy, plus <=45 approx-token nudge cap.
func TestE2E_6b_ZeroMidThoughtRoutineInjections(t *testing.T) {
	ev := "0 mid-thght"
	recordOutcome(t, "E2E-6b", "door", &ev)

	sb := newSandbox(t, "per_agent_doorbell")
	sb.writeConfig(func(c *core.Config) {
		// 10+ sequential CLI task loops (~45 subprocess spawns) exceed the 1.5s default E2E lease TTL on slower CI VMs.
		c.LeaseTTLMs = 30000
	})
	sb.runCLIInDir(sb.workDir, false, []string{"init", "--dir", sb.workDir}, "")

	cAgent := registerOrchCLI(sb, "e2e-hk-claude", "hk-c", "s-hkc", "claude-code", nil)
	aAgent := registerOrchCLI(sb, "e2e-hk-agy", "hk-a", "s-hka", "antigravity-cli", nil)

	// Insert unread ROUTINE items (with long summaries to stress the <=45 token cap!) and 1 ORIGIN_RELAY for agy.
	db := sb.openDB()
	nowStr := core.FormatTime(time.Now().UTC())
	for _, aid := range []string{cAgent.Agent.AgentID, aAgent.Agent.AgentID} {
		for i := 1; i <= 4; i++ {
			_, err := db.Exec(
				`INSERT INTO inbox_items (inbox_id, inbox_seq, recipient_id, lane, post_id, event_type, relevance, action_hint, summary, created_at)
				 VALUES (?, ?, ?, ?, ?, 'FINDING', 0.88, 'REVIEW', ?, ?)`,
				fmt.Sprintf("inb-%s-%d", aid, i), 100+i, aid, core.LaneRoutine, fmt.Sprintf("p-%d", i),
				fmt.Sprintf("Detailed routine architectural finding number %d about distributed caching and lock striping", i), nowStr)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	_, _ = db.Exec(
		`INSERT INTO inbox_items (inbox_id, inbox_seq, recipient_id, lane, job_id, job_seq, event_type, relevance, summary, critical, created_at)
		 VALUES ('inb-relay-agy', 200, ?, ?, 'job-r1', 1, 'MILESTONE', 1.0, 'Backend tests passed', 1, ?)`,
		aAgent.Agent.AgentID, core.LaneOriginRelay, nowStr)

	// 1. Claude Code: PreToolUse & PostToolUse MUST emit ZERO routine content!
	for _, event := range []string{"PreToolUse", "PostToolUse"} {
		in := fmt.Sprintf(`{"cwd":%q,"agent_id":%q,"tool_name":"Read","tool_input":{"file_path":"README.md"}}`, sb.workDir, cAgent.Agent.AgentID)
		out, _, code := sb.runCLI([]string{"hook", "claude", event}, in)
		if code != 0 || strings.TrimSpace(out) != "{}" || strings.Contains(out, "For You") {
			t.Fatalf("G4 VIOLATION: hook claude %s leaked mid-thought content: %q", event, out)
		}
	}
	// Claude Code turn boundaries (Stop & UserPromptSubmit) MUST return compact nudge <= 45 approx tokens!
	for _, event := range []string{"Stop", "UserPromptSubmit"} {
		in := fmt.Sprintf(`{"cwd":%q,"agent_id":%q}`, sb.workDir, cAgent.Agent.AgentID)
		out, _, code := sb.runCLI([]string{"hook", "claude", event}, in)
		var resp map[string]string
		if code != 0 || json.Unmarshal([]byte(out), &resp) != nil || !strings.Contains(resp["systemMessage"], "[For You:") {
			t.Fatalf("expected turn-boundary routine nudge on hook claude %s, got %q", event, out)
		}
		if tok := core.ApproxTokens(resp["systemMessage"]); tok > 45 {
			t.Fatalf("Claude nudge exceeded <=45 approx-tokens cap: got %d tokens (%q)", tok, resp["systemMessage"])
		}
	}

	// 2. Antigravity CLI: PreToolUse, PostToolUse, and mid-turn PreInvocation(invocationNum=1) MUST emit ZERO routine content!
	for _, event := range []string{"PreToolUse", "PostToolUse"} {
		in := fmt.Sprintf(`{"cwd":%q,"conversationId":%q,"toolCall":{"name":"read_file","args":{}}}`, sb.workDir, aAgent.Agent.AgentID)
		out, _, code := sb.runCLI([]string{"hook", "agy", event}, in)
		if code != 0 || strings.Contains(out, "For You") {
			t.Fatalf("G4 VIOLATION: hook agy %s leaked mid-thought routine nudge: %q", event, out)
		}
	}
	inMid := fmt.Sprintf(`{"cwd":%q,"conversationId":%q,"invocationNum":1}`, sb.workDir, aAgent.Agent.AgentID)
	outMid, _, codeMid := sb.runCLI([]string{"hook", "agy", "PreInvocation"}, inMid)
	if codeMid != 0 || strings.Contains(outMid, "For You") {
		t.Fatalf("G4 VIOLATION: hook agy PreInvocation(invocationNum=1) leaked mid-thought routine nudge: %q", outMid)
	}
	// Note: passive 0-token ORIGIN_RELAY user_markdown was already drained on invocationNum=1 with empty systemMessage!
	if !strings.Contains(outMid, "user_markdown") || !strings.Contains(outMid, `"systemMessage":""`) {
		t.Fatalf("expected 0-token passive user_markdown ORIGIN_RELAY on agy PreInvocation, got %q", outMid)
	}

	// Turn boundary PreInvocation(invocationNum=0) MUST emit compact nudge <= 45 approx tokens!
	inTurn := fmt.Sprintf(`{"cwd":%q,"conversationId":%q,"invocationNum":0}`, sb.workDir, aAgent.Agent.AgentID)
	outTurn, _, codeTurn := sb.runCLI([]string{"hook", "agy", "PreInvocation"}, inTurn)
	if codeTurn != 0 || !strings.Contains(outTurn, "[For You:") {
		t.Fatalf("expected turn-boundary routine nudge on hook agy PreInvocation(0), got %q", outTurn)
	}
	var agyResp struct {
		InjectSteps []struct {
			SystemMessage struct {
				SystemMessage string `json:"systemMessage"`
			} `json:"systemMessage"`
		} `json:"injectSteps"`
	}
	if err := json.Unmarshal([]byte(outTurn), &agyResp); err != nil || len(agyResp.InjectSteps) == 0 {
		t.Fatalf("parse agy PreInvocation output: %v raw=%q", err, outTurn)
	}
	nudge := agyResp.InjectSteps[0].SystemMessage.SystemMessage
	if tok := core.ApproxTokens(nudge); tok > 45 {
		t.Fatalf("Agy nudge exceeded <=45 approx-tokens cap: got %d tokens (%q)", tok, nudge)
	}
}

// E2E-7 (G3): 10 tasks (5 backend -> alpha, 5 ui -> beta) with scripted bids; exact §6.3 math to 1e-4, emergent promotion at ep 5, Fast Path on ep 11, job_rate replay + hysteresis + demotion.
func TestE2E_7_EmergentLearningAndJobRate(t *testing.T) {
	ev := "q=0.7891 prm"
	recordOutcome(t, "E2E-7", "door", &ev)

	sb := newSandbox(t, "per_agent_doorbell")
	sb.writeConfig(func(c *core.Config) {
		// 10+ sequential CLI task loops (~45 subprocess spawns) exceed the 1.5s default E2E lease TTL on slower CI VMs.
		c.LeaseTTLMs = 30000
	})
	sb.runCLIInDir(sb.workDir, false, []string{"init", "--dir", sb.workDir}, "")

	alpha := registerOrchCLI(sb, "e2e-alpha", "alpha-1", "s-al", "agy", &core.RoleSpec{Source: core.RoleUndefined})
	beta := registerOrchCLI(sb, "e2e-beta", "beta-1", "s-be", "claude", &core.RoleSpec{Source: core.RoleUndefined})

	runLearningTask := func(idx int, tag string, winner, loser core.AgentRegisterResult) string {
		jobID := fmt.Sprintf("e2e-learn-%s-%d", tag, idx)
		var sub core.JobSubmitResult
		sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
			RequestID: "lrn-sub-" + jobID, JobID: jobID,
			OriginAgentID: alpha.Agent.AgentID, OriginProfile: alpha.Agent.Profile, OriginSessionID: alpha.Agent.SessionID,
			Prompt: fmt.Sprintf("Task %d on %s", idx, tag), IntentTags: []string{tag},
		}, &sub)
		if sub.RoutingPath == "NEGOTIATION" {
			sb.runCLIOK([]string{"job", "bid", "-"}, core.JobBid{
				RequestID: "bid-w-" + jobID, JobID: jobID, AgentID: winner.Agent.AgentID, Stance: core.StanceAccept, Confidence: 0.80,
			}, nil)
			var br core.JobBidResult
			sb.runCLIOK([]string{"job", "bid", "-"}, core.JobBid{
				RequestID: "bid-l-" + jobID, JobID: jobID, AgentID: loser.Agent.AgentID, Stance: core.StanceAssist, Confidence: 0.40,
			}, &br)
			if !br.WindowClosed || br.Job == nil || br.Job.OwnerAgentID != winner.Agent.AgentID {
				t.Fatalf("job %s: expected scripted winner %s, got %+v", jobID, winner.Agent.AgentID, br)
			}
			sub.Job = *br.Job
		}
		if sub.Job.OwnerAgentID != winner.Agent.AgentID {
			t.Fatalf("job %s: expected owner %s, got %s (path=%s)", jobID, winner.Agent.AgentID, sub.Job.OwnerAgentID, sub.RoutingPath)
		}
		if sub.Job.Status == core.JobProvisional {
			sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
				RequestID: "cl-" + jobID, JobID: jobID, AgentID: winner.Agent.AgentID,
				FencingToken: sub.Job.FencingToken, EventType: core.EventClaimed,
			}, nil)
		}
		sb.runCLIOK([]string{"job", "update", "-"}, core.JobUpdateRequest{
			RequestID: "dn-" + jobID, JobID: jobID, AgentID: winner.Agent.AgentID,
			FencingToken: sub.Job.FencingToken, EventType: core.EventCompleted, Summary: "ok", TestsResult: "pass",
		}, nil)
		return jobID
	}

	readPosterior := func(agentID, tag string) (core.TagPosterior, core.RoleSpec) {
		st, err := core.Open(core.OpenOptions{SwarmHome: sb.swarmHome})
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		conn, err := st.DB.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		posts, err := st.ComputeTagPosteriorsTx(context.Background(), conn, agentID, "")
		if err != nil {
			t.Fatal(err)
		}
		var roleJSON string
		_ = conn.QueryRowContext(context.Background(), "SELECT role_json FROM agents WHERE agent_id = ?", agentID).Scan(&roleJSON)
		var role core.RoleSpec
		_ = json.Unmarshal([]byte(roleJSON), &role)
		return posts[tag], role
	}

	assertNear := func(label string, got, want float64) {
		if math.Abs(got-want) > 1e-4 {
			t.Fatalf("%s: got %.6f, want %.6f (tol 1e-4)", label, got, want)
		}
	}

	// Episodes 1..4 on backend (alpha) and ui (beta): after 4 episodes -> alpha=5.5942, beta=1.7706, q=0.7596, NO promotion (4 < 5)!
	var backendJobs []string
	for i := 1; i <= 4; i++ {
		backendJobs = append(backendJobs, runLearningTask(i, "backend", alpha, beta))
		runLearningTask(i, "ui", beta, alpha)
	}
	p4, r4 := readPosterior(alpha.Agent.AgentID, "backend")
	assertNear("ep4 alpha", p4.Alpha, 5.5942)
	assertNear("ep4 beta", p4.Beta, 1.7706)
	assertNear("ep4 q_hat", p4.QHat, 0.7596)
	if r4.Source != core.RoleUndefined || len(r4.Tags) != 0 {
		t.Fatalf("expected NO emergent promotion after 4 episodes (<5), got %+v", r4)
	}

	// Episode 5 on backend (alpha) and ui (beta): alpha=6.4263, beta=1.7175, q=0.7891 -> PROMOTED (role.source="emergent")!
	backendJobs = append(backendJobs, runLearningTask(5, "backend", alpha, beta))
	runLearningTask(5, "ui", beta, alpha)

	p5, r5 := readPosterior(alpha.Agent.AgentID, "backend")
	assertNear("ep5 alpha", p5.Alpha, 6.4263)
	assertNear("ep5 beta", p5.Beta, 1.7175)
	assertNear("ep5 q_hat", p5.QHat, 0.7891)
	if r5.Source != core.RoleEmergent || len(r5.Tags) != 1 || r5.Tags[0] != "backend" {
		t.Fatalf("expected emergent promotion of 'backend' on alpha at ep5, got %+v", r5)
	}
	_, rBeta5 := readPosterior(beta.Agent.AgentID, "ui")
	if rBeta5.Source != core.RoleEmergent || len(rBeta5.Tags) != 1 || rBeta5.Tags[0] != "ui" {
		t.Fatalf("expected emergent promotion of 'ui' on beta at ep5, got %+v", rBeta5)
	}

	// Task 11 (backend) now routes via FAST_PATH (SOLO_ORIGIN since origin=alpha) automatically without human role labels!
	var fp11 core.JobSubmitResult
	sb.runCLIOK([]string{"job", "submit", "-"}, core.JobSubmitRequest{
		RequestID: "lrn-11", JobID: "e2e-learn-fp11",
		OriginAgentID: beta.Agent.AgentID, OriginProfile: beta.Agent.Profile, OriginSessionID: beta.Agent.SessionID,
		Prompt: "New backend service", IntentTags: []string{"backend"},
	}, &fp11)
	if fp11.RoutingPath != "FAST_PATH" || fp11.AwardedTo != alpha.Agent.AgentID {
		t.Fatalf("expected learned emergent specialist alpha to win FAST_PATH from beta's CLI, got path=%s awarded=%s", fp11.RoutingPath, fp11.AwardedTo)
	}

	// job_rate episode 3 -> 0.0: recomputes to alpha=5.4854, beta=2.6584, q=0.6736 (retained by hysteresis [0.55, 0.72))!
	sb.runCLIOK([]string{"job", "rate", "-"}, core.JobRateRequest{
		RequestID: "rate-ep3", JobID: backendJobs[2], Score: 0.0, Note: "reverted PR",
	}, nil)
	pRated, rRated := readPosterior(alpha.Agent.AgentID, "backend")
	assertNear("rated ep3 alpha", pRated.Alpha, 5.4854)
	assertNear("rated ep3 beta", pRated.Beta, 2.6584)
	assertNear("rated ep3 q_hat", pRated.QHat, 0.6736)
	if rRated.Source != core.RoleEmergent {
		t.Fatalf("expected hysteresis to retain emergent tag at q=0.6736 (>=0.55), got %+v", rRated)
	}

	// Rate episodes 1 and 2 to 0.0 -> q drops below 0.55 -> emergent tag demoted cleanly!
	sb.runCLIOK([]string{"job", "rate", "-"}, core.JobRateRequest{RequestID: "rate-ep1", JobID: backendJobs[0], Score: 0.0}, nil)
	sb.runCLIOK([]string{"job", "rate", "-"}, core.JobRateRequest{RequestID: "rate-ep2", JobID: backendJobs[1], Score: 0.0}, nil)
	pDem, rDem := readPosterior(alpha.Agent.AgentID, "backend")
	if pDem.QHat >= core.EmergentDemoteQHat || rDem.Source != core.RoleUndefined {
		t.Fatalf("expected demotion below 0.55, got q=%.4f role=%+v", pDem.QHat, rDem)
	}
}

// E2E-8: Missed heartbeat -> OFFLINE (0 resumes over 3 sweeps); explicit DORMANT -> strictly 1 single-shot resume over 3 sweeps + duplicate DORMANT.
func TestE2E_8_DormantCleanDetachAndSingleShotResume(t *testing.T) {
	for _, bk := range allBackends {
		bk := bk
		col := backendShort(bk)
		t.Run(col, func(t *testing.T) {
			ev := "1 call"
			recordOutcome(t, "E2E-8", col, &ev)

			sb := newSandbox(t, bk)
			sb.writeConfig(func(c *core.Config) { c.LeaseTTLMs = 1000 })
			sb.runCLIInDir(sb.workDir, false, []string{"init", "--dir", sb.workDir}, "")

			fakeNow := time.Date(2026, 12, 12, 19, 0, 0, 0, time.UTC)
			st, err := core.Open(core.OpenOptions{SwarmHome: sb.swarmHome, Now: func() time.Time { return fakeNow }})
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			ctx := context.Background()

			origin, err := st.AgentRegister(ctx, core.AgentRegisterRequest{
				AgentID: "e2e-d-orig", Profile: "d-orig", SessionID: "s-do", CLIHarness: "agy",
				Model: core.ModelInfo{Provider: "g", Name: "m"},
				Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI", Tags: []string{"ui"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			hung, err := st.AgentRegister(ctx, core.AgentRegisterRequest{
				AgentID: "e2e-d-hung", Profile: "d-hung", SessionID: "s-dh", CLIHarness: "claude-code",
				WakeMode: core.WakeModeHeadlessResume, ResumeHandle: &core.ResumeHandle{Harness: "claude-code", SessionRef: "sess_hung_12345678"},
				Model: core.ModelInfo{Provider: "a", Name: "m"},
				Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
			})
			if err != nil {
				t.Fatal(err)
			}

			var resumeCalls atomic.Int32
			fakeResume := func(_ context.Context, _ core.ResumeHandle, _ string) error {
				resumeCalls.Add(1)
				return nil
			}

			// 1. Hung agent misses heartbeat -> MUST become OFFLINE and receive 0 resume calls across 3 sweeps!
			fakeNow = fakeNow.Add(3 * time.Second)
			_, _ = st.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: origin.Agent.AgentID})
			for i := 0; i < 3; i++ {
				if _, err := st.SweepOnce(ctx, "sw-e2e8", fakeResume); err != nil {
					t.Fatal(err)
				}
			}
			agents, _ := st.AgentList(ctx, core.AgentListFilter{})
			for _, a := range agents {
				if a.AgentID == hung.Agent.AgentID && a.Status != core.StatusOffline {
					t.Fatalf("expected hung agent OFFLINE, got %s", a.Status)
				}
			}
			if resumeCalls.Load() != 0 {
				t.Fatalf("expected 0 resume calls for hung OFFLINE agent, got %d", resumeCalls.Load())
			}

			// 2. Clean detach DORMANT -> routed job -> 3 sweeps + duplicate DORMANT -> strictly 1 resume call!
			_, err = st.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: hung.Agent.AgentID, Status: core.StatusOnline})
			if err != nil {
				t.Fatal(err)
			}
			_, err = st.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: hung.Agent.AgentID, Status: core.StatusDormant})
			if err != nil {
				t.Fatal(err)
			}
			sub, err := st.JobSubmit(ctx, core.JobSubmitRequest{
				RequestID: "d-job-1", JobID: "e2e-job-dorm",
				OriginAgentID: origin.Agent.AgentID, OriginProfile: origin.Agent.Profile, OriginSessionID: origin.Agent.SessionID,
				Prompt: "Backend task for dormant peer", IntentTags: []string{"backend"},
			})
			if err != nil || sub.AwardedTo != hung.Agent.AgentID {
				t.Fatalf("expected award to DORMANT backend, got sub=%+v err=%v", sub, err)
			}
			for i := 0; i < 3; i++ {
				if _, err := st.SweepOnce(ctx, "sw-e2e8", fakeResume); err != nil {
					t.Fatal(err)
				}
				// Duplicate DORMANT heartbeat must NOT re-trigger resume!
				_, _ = st.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: hung.Agent.AgentID, Status: core.StatusDormant})
			}
			if got := resumeCalls.Load(); got != 1 {
				t.Fatalf("expected strictly 1 single-shot resume call across 3 sweeps + duplicate DORMANT, got %d", got)
			}
		})
	}
}

// E2E-8L: Live claude -p --resume smoke test (gated behind -live-resume).
// Note: Intentionally preserves real HOME/USERPROFILE for local Claude CLI auth while isolating
// SWARM_HOME/SWARM_GLOBAL_HOME/cwd to the temp sandbox; makes 2 billed calls (1 throwaway session create + 1 resume).
func TestE2E_8L_LiveClaudeHeadlessResume(t *testing.T) {
	ev := "-live-resume"
	recordOutcome(t, "E2E-8L", "door", &ev)
	if !*flagLiveResume {
		t.Skip("skipped by default; pass -live-resume to execute isolated 1-call claude -p --resume smoke test")
	}

	sb := newSandbox(t, "per_agent_doorbell")
	sb.writeConfig(func(c *core.Config) {
		// 10+ sequential CLI task loops (~45 subprocess spawns) exceed the 1.5s default E2E lease TTL on slower CI VMs.
		c.LeaseTTLMs = 30000
	})
	sb.runCLIInDir(sb.workDir, false, []string{"init", "--dir", sb.workDir}, "")

	// Step 1: Create a throwaway test-owned Claude session (isolated SWARM_HOME/cwd = sb.workDir, real auth env preserved, nested CLAUDECODE stripped, stdin=DEVNULL).
	liveEnv := func() []string {
		var out []string
		for _, kv := range os.Environ() {
			k := kv
			if idx := strings.IndexByte(kv, '='); idx >= 0 {
				k = strings.ToUpper(kv[:idx])
			}
			if k == "CLAUDECODE" || k == "CLAUDE_CODE_ENTRYPOINT" || k == "SWARM_HOME" || k == "SWARM_GLOBAL_HOME" || k == "SWARM_PROFILE" {
				continue
			}
			out = append(out, kv)
		}
		return append(out, "SWARM_HOME="+sb.swarmHome, "SWARM_GLOBAL_HOME="+sb.globalHome)
	}

	ctx1, cancel1 := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel1()
	createCmd := exec.CommandContext(ctx1, "claude", "-p", "--output-format", "json", "--", "Reply with ONLY the word READY")
	createCmd.Dir = sb.workDir
	createCmd.Env = liveEnv()
	createCmd.Stdin = nil // mandatory DEVNULL on Windows!
	out1, err := createCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("create isolated test claude session failed: %v\n%s", err, string(out1))
	}
	var createJSON struct {
		SessionID string `json:"session_id"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(out1), &createJSON); err != nil || !core.ValidResumeRefRe.MatchString(createJSON.SessionID) {
		t.Fatalf("could not extract valid test-created session_id: err=%v raw=%s", err, string(out1))
	}
	createdRef := createJSON.SessionID
	t.Logf("E2E-8L created throwaway session_id=%s", createdRef)

	// Step 2: Register DORMANT agent with ONLY this test-created ref, award job, and invoke 1 real `claude -p --resume` (60s timeout, stdin=DEVNULL, no retries)!
	st, err := core.Open(core.OpenOptions{SwarmHome: sb.swarmHome})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()

	orig, err := st.AgentRegister(ctx, core.AgentRegisterRequest{
		AgentID: "e2e-live-orig", Profile: "live-orig", SessionID: "s-lo", CLIHarness: "agy",
		Model: core.ModelInfo{Provider: "g", Name: "m"},
		Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "UI", Tags: []string{"ui"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	dorm, err := st.AgentRegister(ctx, core.AgentRegisterRequest{
		AgentID: "e2e-live-dorm", Profile: "live-dorm", SessionID: "s-ld", CLIHarness: "claude-code",
		WakeMode:     core.WakeModeHeadlessResume,
		ResumeHandle: &core.ResumeHandle{Harness: "claude-code", SessionRef: createdRef},
		Model:        core.ModelInfo{Provider: "anthropic", Name: "claude"},
		Role:         &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: dorm.Agent.AgentID, Status: core.StatusDormant}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.JobSubmit(ctx, core.JobSubmitRequest{
		RequestID: "live-res-1", JobID: "e2e-job-live-resume",
		OriginAgentID: orig.Agent.AgentID, OriginProfile: orig.Agent.Profile, OriginSessionID: orig.Agent.SessionID,
		Prompt: "Smoke resume test", IntentTags: []string{"backend"},
	}); err != nil {
		t.Fatal(err)
	}

	var resumedSession string
	var wallResume time.Duration
	var calls int
	liveExec := func(_ context.Context, h core.ResumeHandle, _ string) error {
		calls++
		// Guard: refuse to resume anything other than our test-created session ref!
		if h.SessionRef != createdRef {
			return fmt.Errorf("refusing to resume non-test session_ref %q (want %q)", h.SessionRef, createdRef)
		}
		rCtx, rCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer rCancel()
		t0 := time.Now()
		cmd := exec.CommandContext(rCtx, "claude", "-p", "--resume", h.SessionRef, "--output-format", "json", "--", "Reply with ONLY the word RESUMED")
		cmd.Dir = sb.workDir
		cmd.Env = liveEnv()
		cmd.Stdin = nil // mandatory DEVNULL on Windows!
		out, err := cmd.CombinedOutput()
		wallResume = time.Since(t0)
		if err != nil {
			return fmt.Errorf("claude -p --resume failed (%v): %s", err, string(out))
		}
		var resp struct {
			SessionID string `json:"session_id"`
		}
		if err := json.Unmarshal(bytes.TrimSpace(out), &resp); err != nil {
			return fmt.Errorf("parse resume output: %v raw=%s", err, string(out))
		}
		resumedSession = resp.SessionID
		return nil
	}

	if _, err := st.SweepOnce(ctx, "sw-live-res", liveExec); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || resumedSession != createdRef {
		t.Fatalf("expected 1 live resume matching createdRef=%q, got calls=%d resumed=%q", createdRef, calls, resumedSession)
	}
	t.Logf("E2E-8L live resume PASS: session=%s wall=%v exit=0", resumedSession, wallResume)
	ev = fmt.Sprintf("ok %.1fs", wallResume.Seconds())
}
