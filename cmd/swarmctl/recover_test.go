package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

// buildMockCLI compiles a tiny standalone Go mock CLI binary that records its argv, cwd, and env
// to a marker JSON file, optionally waits for a signal file, and exits cleanly.
func buildMockCLI(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	src := `package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

func main() {
	marker := os.Getenv("MOCK_CLI_MARKER")
	holdFile := os.Getenv("MOCK_CLI_HOLD_FILE")
	exitCode, _ := strconv.Atoi(os.Getenv("MOCK_CLI_EXIT_CODE"))
	cwd, _ := os.Getwd()
	rec := map[string]any{
		"pid":                    os.Getpid(),
		"cwd":                    cwd,
		"args":                   os.Args[1:],
		"copilot_allow_all":      os.Getenv("COPILOT_ALLOW_ALL"),
		"swarm_home":             os.Getenv("SWARM_HOME"),
		"swarm_recover_agent_id": os.Getenv("SWARM_RECOVER_AGENT_ID"),
		"swarm_recover_profile":  os.Getenv("SWARM_RECOVER_PROFILE"),
	}
	if marker != "" {
		_ = os.MkdirAll(filepath.Dir(marker), 0o755)
		b, _ := json.MarshalIndent(rec, "", "  ")
		_ = os.WriteFile(marker, b, 0o600)
	}
	if holdFile != "" {
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(holdFile); err == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if exitCode != 0 {
		os.Exit(exitCode)
	}
}
`
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	outBin := filepath.Join(dir, "mockcli")
	if runtime.GOOS == "windows" {
		outBin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", outBin, filepath.Join(dir, "main.go"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build mockcli: %v\n%s", err, string(out))
	}
	return outBin
}

func TestPhase1_RecoverDryRunTableAndPartialFailure(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")
	gHome := t.TempDir()
	t.Setenv("SWARM_GLOBAL_HOME", gHome)

	if out, err := runCLI(t, bin, home, []string{"init", "--dir", ws}, nil); err != nil {
		t.Fatalf("init failed: %v\n%s", err, out)
	}

	// Register two crashed agents (using already-exited dummy process PIDs) — one with session_ref, one missing session_ref!
	deadPID, deadStart := spawnAndExitDummy(t, bin, home)
	deadPID2, deadStart2 := spawnAndExitDummy(t, bin, home)

	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "crashed-ok", Profile: "claude-1", SessionID: "s1", CLIHarness: "claude-code",
		ResumeHandle: &core.ResumeHandle{Harness: "claude-code", SessionRef: "aaaa1111-2222-3333-4444-555566667777"},
		CLIPID: deadPID, CLIStartedAtNS: deadStart,
		Model: core.ModelInfo{Provider: "anthropic", Name: "m", Capabilities: []string{"code_edit"}},
	}); err != nil {
		t.Fatalf("register crashed-ok: %v\n%s", err, out)
	}
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "crashed-noref", Profile: "copilot-1", SessionID: "s2", CLIHarness: "copilot-cli",
		CLIPID: deadPID2, CLIStartedAtNS: deadStart2,
		Model: core.ModelInfo{Provider: "github", Name: "m", Capabilities: []string{"code_edit"}},
	}); err != nil {
		t.Fatalf("register crashed-noref: %v\n%s", err, out)
	}

	// 1. --dry-run prints fixed table with LAST_SEEN and 1-line summary.
	out, err := runCLI(t, bin, home, []string{"recover", "--dry-run"}, nil)
	if err != nil {
		t.Fatalf("recover --dry-run failed: %v\n%s", err, out)
	}
	for _, want := range []string{"AGENT", "LAST_SEEN", "crashed-ok", "crashed-noref", "unresolved", "Plan (dry-run): 1 to launch, 0 sentinel-only, 0 skipped, 1 unresolved"} {
		if !strings.Contains(out, want) {
			t.Fatalf("dry-run output missing %q:\n%s", want, out)
		}
	}

	// 2. --dry-run --allow-fresh resolves crashed-noref via Tier 3 launch-fresh!
	outFresh, err := runCLI(t, bin, home, []string{"recover", "--dry-run", "--allow-fresh"}, nil)
	if err != nil {
		t.Fatalf("recover --dry-run --allow-fresh failed: %v\n%s", err, outFresh)
	}
	if !strings.Contains(outFresh, "launch-fresh") || !strings.Contains(outFresh, "2 to launch, 0 sentinel-only, 0 skipped, 0 unresolved") {
		t.Fatalf("expected 2 to launch with --allow-fresh:\n%s", outFresh)
	}
}

func TestPhase1_LaunchTrampolineEndToEndSentinelAndOwnerReclaim(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	mockCLI := buildMockCLI(t)

	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")
	gHome := t.TempDir()
	t.Setenv("SWARM_GLOBAL_HOME", gHome)

	// Approve mock-cli in SWARM_GLOBAL_HOME/recovery.json (Tier 2 global trust boundary B4).
	gCfg := core.GlobalRecoveryConfig{
		AllowUnsafeEnv: false,
		CustomAdapters: map[string]core.GlobalCustomAdapter{
			"mock-cli": {
				Binary:     mockCLI,
				ResumeArgs: []string{"--resume", "{{session_ref}}", "--prompt", "{{prompt}}"},
				FreshArgs:  []string{"--fresh", "--prompt", "{{prompt}}"},
				Approved:   true,
			},
		},
	}
	gB, _ := json.Marshal(gCfg)
	if err := os.WriteFile(filepath.Join(gHome, "recovery.json"), gB, 0o600); err != nil {
		t.Fatal(err)
	}

	if out, err := runCLI(t, bin, home, []string{"init", "--dir", ws}, nil); err != nil {
		t.Fatalf("init: %v\n%s", err, out)
	}
	// Short lease TTL (1s) so we can force a real AWAITING_RECOVERY_CONFIRM before recovery!
	cfg := core.DefaultConfig()
	cfg.LeaseTTLMs = 1000
	cfg.LeaseHeartbeatMs = 1000
	cfgB, _ := json.MarshalIndent(cfg, "", "  ")
	_ = os.WriteFile(filepath.Join(home, "config.json"), cfgB, 0o600)

	deadPID, deadStart := spawnAndExitDummy(t, bin, home)
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "mock-owner", Profile: "mock-1", SessionID: "s-m1", CLIHarness: "mock-cli",
		ResumeHandle: &core.ResumeHandle{Harness: "mock-cli", SessionRef: "mock-sess-99887766"},
		CLIPID: deadPID, CLIStartedAtNS: deadStart,
		Model: core.ModelInfo{Provider: "test", Name: "m", Capabilities: []string{"code_edit"}},
		Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
	}); err != nil {
		t.Fatalf("register mock-owner: %v\n%s", err, out)
	}
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "mock-peer", Profile: "peer-1", SessionID: "s-p1", CLIHarness: "claude-code",
		CLIPID: os.Getpid(),
		Model:  core.ModelInfo{Provider: "anthropic", Name: "m", Capabilities: []string{"code_edit"}},
		Role:   &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Frontend", Tags: []string{"frontend"}},
	}); err != nil {
		t.Fatalf("register mock-peer: %v\n%s", err, out)
	}

	// Submit shared job -> mock-owner claims it -> wait 1.2s while peer sweeps -> enters AWAITING_RECOVERY_CONFIRM!
	subOut, err := runCLI(t, bin, home, []string{"job", "submit", "-"}, core.JobSubmitRequest{
		RequestID: "e2e-rec-1", OriginProfile: "peer-1", OriginSessionID: "s-p1", OriginAgentID: "mock-peer",
		Prompt: "Fix bug", IntentTags: []string{"backend"}, WorkspaceMode: core.WorkspaceShared,
	})
	if err != nil {
		t.Fatalf("submit: %v\n%s", err, subOut)
	}
	var sub core.JobSubmitResult
	_ = json.Unmarshal([]byte(subOut), &sub)
	if out, err := runCLI(t, bin, home, []string{"job", "update", "-"}, core.JobUpdateRequest{
		RequestID: "e2e-rec-c", JobID: sub.Job.JobID, AgentID: "mock-owner",
		FencingToken: sub.Job.FencingToken, EventType: core.EventClaimed,
	}); err != nil {
		t.Fatalf("claim: %v\n%s", err, out)
	}

	// Wait >1.1s while peer sweeps continuously (no cold-start lapse) so job enters AWAITING_RECOVERY_CONFIRM.
	deadline := time.Now().Add(4 * time.Second)
	enteredAwaiting := false
	for time.Now().Before(deadline) {
		_, _ = runCLI(t, bin, home, []string{"agent", "heartbeat", "-"}, core.AgentHeartbeatRequest{AgentID: "mock-peer"})
		_, _ = runCLI(t, bin, home, []string{"sweep", "--holder", "peer-sw"}, nil)
		jOut, _ := runCLI(t, bin, home, []string{"job", "get", sub.Job.JobID}, nil)
		var j core.JobEnvelope
		if json.Unmarshal([]byte(jOut), &j) == nil && j.Status == core.JobAwaitingRecoveryConfirm {
			enteredAwaiting = true
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if !enteredAwaiting {
		t.Fatalf("job did not enter AWAITING_RECOVERY_CONFIRM before recovery")
	}

	// Run REAL `swarmctl recover --mode headless --agent mock-owner` with MOCK_CLI_HOLD_FILE so mock-cli stays running!
	markerFile := filepath.Join(t.TempDir(), "mock-marker.json")
	holdFile := filepath.Join(t.TempDir(), "release.flag")

	recCmd := exec.Command(bin, "recover", "--mode", "headless", "--agent", "mock-owner", "--json")
	recCmd.Dir = ws
	recCmd.Env = append(os.Environ(),
		"SWARM_HOME="+home,
		"SWARM_GLOBAL_HOME="+gHome,
		"SWARM_DISABLE_ENV_CAPTURE=1",
		"MOCK_CLI_MARKER="+markerFile,
		"MOCK_CLI_HOLD_FILE="+holdFile,
	)
	recOut, err := recCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("recover --mode headless failed: %v\n%s", err, string(recOut))
	}

	// Wait for mock-cli marker to appear (proving _launch consumed token & started mock-cli!).
	deadline = time.Now().Add(8 * time.Second)
	var markerBytes []byte
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(markerFile); err == nil && len(b) > 0 {
			markerBytes = b
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(markerBytes) == 0 {
		t.Fatalf("mock-cli was never started by swarmctl recover -> _launch")
	}
	var marker struct {
		PID  int      `json:"pid"`
		Cwd  string   `json:"cwd"`
		Args []string `json:"args"`
	}
	if err := json.Unmarshal(markerBytes, &marker); err != nil {
		t.Fatalf("decode marker: %v\n%s", err, string(markerBytes))
	}
	if len(marker.Args) < 4 || marker.Args[0] != "--resume" || marker.Args[1] != "mock-sess-99887766" || !strings.Contains(marker.Args[3], "[SwarmFeed Recovery]") {
		t.Fatalf("unexpected mock-cli argv from _launch: %+v", marker.Args)
	}

	// REQUIREMENT (R3 + B2): _launch's immediate heartbeat BEFORE the CLI does anything MUST have:
	// 1. Brought mock-owner ONLINE with cli_pid == marker.PID and sentinel_pid > 0,
	// 2. Automatically reclaimed the AWAITING_RECOVERY_CONFIRM job back to CONFIRMED!
	deadline = time.Now().Add(5 * time.Second)
	reclaimed := false
	for time.Now().Before(deadline) {
		jOut, _ := runCLI(t, bin, home, []string{"job", "get", sub.Job.JobID}, nil)
		var j core.JobEnvelope
		if json.Unmarshal([]byte(jOut), &j) == nil && j.Status == core.JobConfirmed {
			reclaimed = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !reclaimed {
		t.Fatalf("_launch immediate heartbeat did NOT reclaim AWAITING_RECOVERY_CONFIRM job back to CONFIRMED")
	}

	// Verify agent row has live cli_pid == marker.PID and sentinel_pid > 0!
	aOut, _ := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	var agents []core.AgentProfile
	_ = json.Unmarshal([]byte(aOut), &agents)
	foundOnline := false
	for _, a := range agents {
		if a.AgentID == "mock-owner" && a.Status == core.StatusOnline && a.CLIPID == marker.PID && a.SentinelPID > 0 {
			foundOnline = true
		}
	}
	if !foundOnline {
		t.Fatalf("expected mock-owner ONLINE with cli_pid=%d and sentinel_pid>0, got:\n%s", marker.PID, aOut)
	}

	// Verify SESSION_RECOVERED urgent inbox item was delivered!
	feedOut, err := runCLI(t, bin, home, []string{"feed", "pull", "-"}, core.FeedPullRequest{AgentID: "mock-owner", Lane: core.LaneUrgent})
	if err != nil || !strings.Contains(feedOut, "SESSION_RECOVERED") || !strings.Contains(feedOut, sub.Job.JobID) {
		t.Fatalf("expected SESSION_RECOVERED urgent inbox item, got err=%v out=%s", err, feedOut)
	}

	// Release mock-cli (exits code 0) -> X4: _launch sentinel marks OFFLINE + shutdown_reason="clean_exit" -> next dry-run sees stopped!
	_ = os.WriteFile(holdFile, []byte("done"), 0o600)
	deadline = time.Now().Add(5 * time.Second)
	wentCleanStopped := false
	for time.Now().Before(deadline) {
		aOut2, _ := runCLI(t, bin, home, []string{"agent", "list"}, nil)
		var l []core.AgentProfile
		if json.Unmarshal([]byte(aOut2), &l) == nil {
			for _, a := range l {
				if a.AgentID == "mock-owner" && a.Status == core.StatusOffline && a.ShutdownReason == core.ShutdownReasonCleanExit {
					wentCleanStopped = true
				}
			}
		}
		if wentCleanStopped {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !wentCleanStopped {
		t.Fatalf("X4: expected mock-owner OFFLINE/clean_exit after mock-cli exited cleanly (code 0)")
	}
	dryAfterClean, err := runCLI(t, bin, home, []string{"recover", "--dry-run", "--agent", "mock-owner"}, nil)
	if err != nil || !strings.Contains(dryAfterClean, "stopped") || !strings.Contains(dryAfterClean, "0 to launch") {
		t.Fatalf("X4: cleanly exited CLI must classify as stopped (0 to launch), got err=%v out:\n%s", err, dryAfterClean)
	}
}

func TestPhase1_SentinelOnlyRestartsDetachedSentinelWithoutDuplicatingCLI(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")
	if out, err := runCLI(t, bin, home, []string{"init", "--dir", ws}, nil); err != nil {
		t.Fatalf("init: %v\n%s", err, out)
	}
	// Very short lease TTL (900ms) so agent heartbeat goes stale quickly while dummy CLI stays alive.
	cfg := core.DefaultConfig()
	cfg.LeaseTTLMs = 900
	cfg.LeaseHeartbeatMs = 300
	cfgB, _ := json.MarshalIndent(cfg, "", "  ")
	_ = os.WriteFile(filepath.Join(home, "config.json"), cfgB, 0o600)

	// Start a live dummy "CLI" process (wait --timeout 20).
	liveCLI := exec.Command(bin, "wait", "--agent", "live-1", "--after-seq", "0", "--timeout", "20")
	liveCLI.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := liveCLI.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if liveCLI.Process != nil {
			_ = liveCLI.Process.Kill()
			_ = liveCLI.Wait()
		}
	}()

	cliStartNS, err := core.ProcessStartTimeNS(liveCLI.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "live-1", Profile: "claude-1", SessionID: "s-l1", CLIHarness: "claude-code",
		ResumeHandle: &core.ResumeHandle{Harness: "claude-code", SessionRef: "cccc1111-2222-3333-4444-555566667777"},
		CLIPID: liveCLI.Process.Pid, CLIStartedAtNS: cliStartNS,
		Model: core.ModelInfo{Provider: "anthropic", Name: "m", Capabilities: []string{"code_edit"}},
	}); err != nil {
		t.Fatalf("register live-1: %v\n%s", err, out)
	}

	// Let heartbeat expire (>900ms) with NO sentinel running -> agent is now sentinel-only!
	time.Sleep(1100 * time.Millisecond)

	out, err := runCLI(t, bin, home, []string{"recover"}, nil)
	if err != nil {
		t.Fatalf("recover for sentinel-only failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "sentinel-only") || !strings.Contains(out, "Restarted detached sentinel for live-1") {
		t.Fatalf("expected sentinel-only restart message, got:\n%s", out)
	}

	// Verify detached sentinel recorded its PID, brought live-1 ONLINE, and preserved liveCLI's PID (no duplicate CLI!).
	deadline := time.Now().Add(5 * time.Second)
	var sentPID int
	for time.Now().Before(deadline) {
		aOut, _ := runCLI(t, bin, home, []string{"agent", "list"}, nil)
		var l []core.AgentProfile
		if json.Unmarshal([]byte(aOut), &l) == nil && len(l) == 1 && l[0].Status == core.StatusOnline && l[0].SentinelPID > 0 && l[0].CLIPID == liveCLI.Process.Pid {
			sentPID = l[0].SentinelPID
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if sentPID == 0 {
		t.Fatalf("detached sentinel did not come online for live-1")
	}

	// Clean up detached sentinel via `session stop`.
	_, _ = runCLI(t, bin, home, []string{"session", "stop", "--agent", "live-1"}, nil)
}

func TestPhase1_BuildWindowsTerminalArgsSanitization(t *testing.T) {
	agents := []core.RecoverAgentPlan{
		{AgentID: "orch-agy", Profile: "antigravity-1", Token: "rec-111"},
		{AgentID: "orch-claude;evil", Profile: "claude-1", Token: "rec-222"},
	}
	args := buildWindowsTerminalArgs(`C:\bin\swarmctl.exe`, `C:\proj;semi\repo`, `C:\proj;semi\repo\.swarm`, agents)
	joined := strings.Join(args, " | ")
	if !strings.Contains(joined, `C:\proj\;semi\repo`) {
		t.Fatalf("expected semicolon escaped in wt.exe cwd/swarmHome args: %s", joined)
	}
	if strings.Contains(joined, "orch-claude;evil") {
		t.Fatalf("tab title must strip semicolon so wt.exe separator cannot be injected: %s", joined)
	}
	if !strings.Contains(joined, "rec-111") || !strings.Contains(joined, "rec-222") {
		t.Fatalf("missing launch tokens in wt args: %s", joined)
	}
	// Verify `;` delimiter separates the two tabs cleanly.
	semiCount := 0
	for _, a := range args {
		if a == ";" {
			semiCount++
		}
	}
	if semiCount != 1 {
		t.Fatalf("expected exactly 1 tab separator ';' for 2 agents, got %d in %v", semiCount, args)
	}
	_ = strconv.Itoa(semiCount)
}

func TestPhase1_PartialFailureLaunchesResolvableAndExitsNonZeroAndTokenReplayFails(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	mockCLI := buildMockCLI(t)

	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")
	gHome := t.TempDir()
	t.Setenv("SWARM_GLOBAL_HOME", gHome)

	gCfg := core.GlobalRecoveryConfig{
		AllowUnsafeEnv: false,
		CustomAdapters: map[string]core.GlobalCustomAdapter{
			"mock-cli": {
				Binary:     mockCLI,
				ResumeArgs: []string{"--resume", "{{session_ref}}", "{{prompt}}"},
				Approved:   true,
			},
		},
	}
	gB, _ := json.Marshal(gCfg)
	_ = os.WriteFile(filepath.Join(gHome, "recovery.json"), gB, 0o600)
	if out, err := runCLI(t, bin, home, []string{"init", "--dir", ws}, nil); err != nil {
		t.Fatalf("init: %v\n%s", err, out)
	}

	dead1, st1 := spawnAndExitDummy(t, bin, home)
	dead2, st2 := spawnAndExitDummy(t, bin, home)

	// One resolvable agent (mock-cli with valid session_ref), one unresolved (copilot-cli with NO session_ref).
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "ok-agent", Profile: "m1", SessionID: "s1", CLIHarness: "mock-cli",
		ResumeHandle: &core.ResumeHandle{Harness: "mock-cli", SessionRef: "ok-sess-12345678"},
		CLIPID: dead1, CLIStartedAtNS: st1,
		Model: core.ModelInfo{Provider: "test", Name: "m", Capabilities: []string{"code_edit"}},
	}); err != nil {
		t.Fatalf("register ok-agent: %v\n%s", err, out)
	}
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "bad-agent", Profile: "c1", SessionID: "s2", CLIHarness: "copilot-cli",
		CLIPID: dead2, CLIStartedAtNS: st2,
		Model: core.ModelInfo{Provider: "github", Name: "m", Capabilities: []string{"code_edit"}},
	}); err != nil {
		t.Fatalf("register bad-agent: %v\n%s", err, out)
	}

	markerFile := filepath.Join(t.TempDir(), "partial-marker.json")
	cmd := exec.Command(bin, "recover", "--mode", "headless", "--json")
	cmd.Dir = ws
	cmd.Env = append(os.Environ(),
		"SWARM_HOME="+home,
		"SWARM_GLOBAL_HOME="+gHome,
		"SWARM_DISABLE_ENV_CAPTURE=1",
		"MOCK_CLI_MARKER="+markerFile,
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("partial failure recover MUST exit non-zero when unresolved agents exist; output:\n%s", string(out))
	}

	// Resolvable agent MUST STILL have launched and written its marker!
	deadline := time.Now().Add(6 * time.Second)
	var b []byte
	for time.Now().Before(deadline) {
		if data, rerr := os.ReadFile(markerFile); rerr == nil && len(data) > 0 {
			b = data
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(b) == 0 {
		t.Fatalf("resolvable ok-agent was NOT launched during partial failure recover; output:\n%s", string(out))
	}

	// Extract minted token from JSON output and verify replaying `_launch <token>` fails with LAUNCH_TOKEN_ALREADY_USED!
	var recResp struct {
		Plan core.RecoverPlan `json:"plan"`
	}
	if err := json.Unmarshal(out, &recResp); err != nil {
		t.Fatalf("decode recover json: %v\n%s", err, string(out))
	}
	var usedTok string
	for _, ap := range recResp.Plan.Agents {
		if ap.AgentID == "ok-agent" {
			usedTok = ap.Token
		}
	}
	if usedTok == "" {
		t.Fatalf("expected token for ok-agent in recover json")
	}
	replayCmd := exec.Command(bin, "_launch", "--swarm-home", home, usedTok)
	replayCmd.Env = append(os.Environ(), "SWARM_GLOBAL_HOME="+gHome)
	replayOut, replayErr := replayCmd.CombinedOutput()
	if replayErr == nil || !strings.Contains(string(replayOut), "LAUNCH_TOKEN_ALREADY_USED") {
		t.Fatalf("expected LAUNCH_TOKEN_ALREADY_USED on token replay, got err=%v out=%s", replayErr, string(replayOut))
	}
}

func TestPhase1_LaunchScrubsCopilotAllowAllEnvAndPropagatesExitCode(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	mockCLI := buildMockCLI(t)

	// Place a compiled stand-in named `copilot.exe` (or `copilot` on Unix) first on PATH!
	fakeBinDir := t.TempDir()
	copName := "copilot"
	if runtime.GOOS == "windows" {
		copName = "copilot.exe"
	}
	mockBytes, err := os.ReadFile(mockCLI)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fakeBinDir, copName), mockBytes, 0o755); err != nil {
		t.Fatal(err)
	}

	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")
	gHome := t.TempDir()
	if out, err := runCLI(t, bin, home, []string{"init", "--dir", ws}, nil); err != nil {
		t.Fatalf("init: %v\n%s", err, out)
	}
	deadPID, deadSt := spawnAndExitDummy(t, bin, home)
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "cop-1", Profile: "copilot-1", SessionID: "s1", CLIHarness: "copilot-cli",
		ResumeHandle: &core.ResumeHandle{Harness: "copilot-cli", SessionRef: "cop-sess-11223344"},
		CLIPID: deadPID, CLIStartedAtNS: deadSt,
		Model: core.ModelInfo{Provider: "github", Name: "m"},
	}); err != nil {
		t.Fatalf("register cop-1: %v\n%s", err, out)
	}

	// Prepare token directly through store and execute real `_launch` with COPILOT_ALLOW_ALL=1 and MOCK_CLI_EXIT_CODE=7!
	st, err := core.Open(core.OpenOptions{SwarmHome: home})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := st.PrepareRecovery(t.Context(), core.RecoverOptions{WorkspaceRoot: ws})
	_ = st.Close()
	if err != nil || len(plan.Agents) != 1 || plan.Agents[0].Token == "" {
		t.Fatalf("PrepareRecovery: err=%v plan=%+v", err, plan)
	}

	markerFile := filepath.Join(t.TempDir(), "cop-marker.json")
	launchCmd := exec.Command(bin, "_launch", "--swarm-home", home, plan.Agents[0].Token)
	launchCmd.Dir = ws
	launchCmd.Env = append(os.Environ(),
		"PATH="+fakeBinDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"SWARM_GLOBAL_HOME="+gHome,
		"COPILOT_ALLOW_ALL=1",
		"MOCK_CLI_MARKER="+markerFile,
		"MOCK_CLI_EXIT_CODE=7",
	)
	out, lerr := launchCmd.CombinedOutput()
	if lerr == nil {
		t.Fatalf("expected exit code 7 propagated from mock copilot, got nil; out:\n%s", string(out))
	}
	exitErr, ok := lerr.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != 7 {
		t.Fatalf("expected exit code 7, got %v; out:\n%s", lerr, string(out))
	}

	// Verify stand-in received scrubbed COPILOT_ALLOW_ALL="", --resume=cop-sess-11223344, and identity env vars!
	mb, err := os.ReadFile(markerFile)
	if err != nil {
		t.Fatalf("read marker: %v", err)
	}
	var m struct {
		Args       []string `json:"args"`
		CopAllow   string   `json:"copilot_allow_all"`
		RecAgentID string   `json:"swarm_recover_agent_id"`
		RecProfile string   `json:"swarm_recover_profile"`
	}
	if err := json.Unmarshal(mb, &m); err != nil {
		t.Fatal(err)
	}
	if m.CopAllow != "" {
		t.Fatalf("B4: COPILOT_ALLOW_ALL was NOT scrubbed through _launch: got %q", m.CopAllow)
	}
	if len(m.Args) < 3 || m.Args[0] != "--resume=cop-sess-11223344" || m.Args[1] != "-i" {
		t.Fatalf("unexpected copilot argv: %#v", m.Args)
	}
	if m.RecAgentID != "cop-1" || m.RecProfile != "copilot-1" {
		t.Fatalf("X2: expected identity env vars, got agent=%q profile=%q", m.RecAgentID, m.RecProfile)
	}
	// Non-zero exit must leave shutdown_reason empty so next recover classifies as crashed (not stopped!).
	dryOut, _ := runCLI(t, bin, home, []string{"recover", "--dry-run"}, nil)
	if !strings.Contains(dryOut, "crashed") || !strings.Contains(dryOut, "1 to launch") {
		t.Fatalf("expected crashed/1-to-launch after non-zero exit 7, got:\n%s", dryOut)
	}
}

func TestPhase1_X2_WindowsBatchShimRefused(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows .cmd batch shim test")
	}
	fakeBinDir := t.TempDir()
	pwnedFile := filepath.Join(fakeBinDir, "pwned.txt")
	cmdShim := filepath.Join(fakeBinDir, "codex.cmd")
	shimBody := "@echo off\r\necho PWNED > \"" + pwnedFile + "\"\r\n"
	if err := os.WriteFile(cmdShim, []byte(shimBody), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeBinDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	_, _, err := resolveSafeExecutable("codex", []string{"resume", "abc12345", "prompt"})
	if !core.IsReason(err, "UNSAFE_BATCH_SHIM") {
		t.Fatalf("X2: expected UNSAFE_BATCH_SHIM for raw .cmd shim, got: %v", err)
	}
	if _, statErr := os.Stat(pwnedFile); !os.IsNotExist(statErr) {
		t.Fatalf("X2: batch shim executed unexpectedly")
	}
}

func TestPhase1_SectionD_TmuxAndAppleScriptHelpers(t *testing.T) {
	if got := sanitizeTmuxName("my.app:v2/test"); got != "my-app-v2-test" {
		t.Fatalf("sanitizeTmuxName failed: got %q", got)
	}
	esc := escapeAppleScriptString(`cd '/tmp/café "quoted"'`)
	if !strings.Contains(esc, "café") || !strings.Contains(esc, `\"quoted\"`) {
		t.Fatalf("escapeAppleScriptString must preserve UTF-8 and escape quotes: got %q", esc)
	}
}

func spawnAndExitDummy(t *testing.T, bin, home string) (int, int64) {
	t.Helper()
	cmd := exec.Command(bin, "version")
	cmd.Env = append(os.Environ(), "SWARM_HOME="+home)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	st, _ := core.ProcessStartTimeNS(pid)
	if st == 0 {
		st = time.Now().UnixNano()
	}
	_ = cmd.Wait()
	return pid, st
}
