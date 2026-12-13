package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

func buildSwarmctlForTest(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "swarmctl")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, ".")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build swarmctl failed: %v\n%s", err, string(out))
	}
	return bin
}

func runCLI(t *testing.T, bin, swarmHome string, args []string, stdinObj any) (string, error) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(),
		"SWARM_HOME="+swarmHome,
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	if stdinObj != nil {
		b, _ := json.Marshal(stdinObj)
		cmd.Stdin = bytes.NewReader(b)
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestPhase0_SentinelExitsOnUnknownAgent(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	home := filepath.Join(t.TempDir(), ".swarm")
	if out, err := runCLI(t, bin, home, []string{"init", "--dir", filepath.Dir(home)}, nil); err != nil {
		t.Fatalf("init failed: %v\n%s", err, out)
	}

	// B3 requirement: sentinel for a non-existent agent must exit non-zero promptly instead of looping silently.
	cmd := exec.Command(bin, "session", "start", "--agent", "does-not-exist")
	cmd.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	done := make(chan error, 1)
	go func() { done <- cmd.Run() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("expected non-zero exit for unknown agent sentinel")
		}
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("sentinel hung on non-existent agent instead of exiting promptly")
	}
}

func TestPhase0_SentinelWatchesCLIPIDAndSessionStop(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	home := filepath.Join(t.TempDir(), ".swarm")
	if out, err := runCLI(t, bin, home, []string{"init", "--dir", filepath.Dir(home)}, nil); err != nil {
		t.Fatalf("init failed: %v\n%s", err, out)
	}

	// Register agent a1.
	regReq := core.AgentRegisterRequest{
		AgentID: "a1", Profile: "claude-1", SessionID: "s1", CLIHarness: "claude-code",
		Model: core.ModelInfo{Provider: "anthropic", Name: "test", Capabilities: []string{"code_edit"}},
	}
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, regReq); err != nil {
		t.Fatalf("register failed: %v\n%s", err, out)
	}

	// Spawn a short-lived dummy "CLI" child process (using swarmctl wait --timeout 30) and bind sentinel to --cli-pid.
	dummyCLI := exec.Command(bin, "wait", "--agent", "a1", "--after-seq", "0", "--timeout", "30")
	dummyCLI.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := dummyCLI.Start(); err != nil {
		t.Fatalf("start dummy cli: %v", err)
	}
	defer func() {
		if dummyCLI.Process != nil {
			_ = dummyCLI.Process.Kill()
		}
	}()

	sentinel := exec.Command(bin, "session", "start", "--agent", "a1", "--cli-pid", strconv.Itoa(dummyCLI.Process.Pid))
	sentinel.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := sentinel.Start(); err != nil {
		t.Fatalf("start sentinel: %v", err)
	}
	sentinelDone := make(chan error, 1)
	go func() { sentinelDone <- sentinel.Wait() }()
	defer func() {
		if sentinel.Process != nil {
			_ = sentinel.Process.Kill()
		}
	}()

	// Wait until sentinel records its PID & CLI PID in DB.
	deadline := time.Now().Add(5 * time.Second)
	var recorded bool
	for time.Now().Before(deadline) {
		out, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
		if err == nil {
			var list []core.AgentProfile
			if json.Unmarshal([]byte(out), &list) == nil && len(list) == 1 && list[0].SentinelPID == sentinel.Process.Pid && list[0].CLIPID == dummyCLI.Process.Pid {
				recorded = true
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !recorded {
		t.Fatalf("sentinel did not record sentinel_pid and cli_pid in agents table")
	}

	// Kill the dummy CLI -> sentinel MUST detect CLI exit on next 3s tick, mark OFFLINE, and exit cleanly!
	_ = dummyCLI.Process.Kill()
	_ = dummyCLI.Wait()

	select {
	case err := <-sentinelDone:
		if err != nil {
			t.Fatalf("expected clean sentinel exit when parent CLI dies, got: %v", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatalf("sentinel failed to exit after parent CLI died")
	}

	out, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	if err != nil {
		t.Fatalf("agent list failed: %v\n%s", err, out)
	}
	var list []core.AgentProfile
	_ = json.Unmarshal([]byte(out), &list)
	if len(list) != 1 || list[0].Status != core.StatusOffline || list[0].ShutdownReason != "" {
		t.Fatalf("expected OFFLINE with empty shutdown_reason after CLI crash, got %+v", list)
	}

	// Now start a second sentinel (no dead CLI) and test explicit `swarmctl session stop`.
	if _, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, regReq); err != nil {
		t.Fatal(err)
	}
	sentinel2 := exec.Command(bin, "session", "start", "--agent", "a1")
	sentinel2.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := sentinel2.Start(); err != nil {
		t.Fatal(err)
	}
	s2Done := make(chan error, 1)
	go func() { s2Done <- sentinel2.Wait() }()
	defer func() {
		if sentinel2.Process != nil {
			_ = sentinel2.Process.Kill()
		}
	}()

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		out, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
		if err == nil {
			var l []core.AgentProfile
			if json.Unmarshal([]byte(out), &l) == nil && len(l) == 1 && l[0].SentinelPID == sentinel2.Process.Pid {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}

	stopOut, err := runCLI(t, bin, home, []string{"session", "stop", "--agent", "a1"}, nil)
	if err != nil {
		t.Fatalf("session stop failed: %v\n%s", err, stopOut)
	}
	var stopRes core.AgentStopResult
	if err := json.Unmarshal([]byte(stopOut), &stopRes); err != nil {
		t.Fatalf("decode stopRes: %v\n%s", err, stopOut)
	}
	if stopRes.Status != core.StatusDone || stopRes.ShutdownReason != core.ShutdownReasonIntentional || !stopRes.SentinelStopped {
		t.Fatalf("unexpected session stop result: %+v", stopRes)
	}
	select {
	case <-s2Done:
	case <-time.After(5 * time.Second):
		t.Fatalf("sentinel2 did not exit after session stop")
	}
}

func TestPhase0_SentinelHeartbeatBeforeSweepPreservesConfirmedJob(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	home := filepath.Join(t.TempDir(), ".swarm")
	if out, err := runCLI(t, bin, home, []string{"init", "--dir", filepath.Dir(home)}, nil); err != nil {
		t.Fatalf("init failed: %v\n%s", err, out)
	}
	// Configure 5s lease TTL (longer than 3s sweep tick, shorter than 15s heartbeat ticker) to reproduce E1 cleanly.
	cfg := core.DefaultConfig()
	cfg.LeaseTTLMs = 5000
	cfg.LeaseHeartbeatMs = 15000 // heartbeat ticker much slower than 3s sweep ticker!
	cfgB, _ := json.MarshalIndent(cfg, "", "  ")
	if err := os.WriteFile(filepath.Join(home, "config.json"), cfgB, 0o600); err != nil {
		t.Fatal(err)
	}

	ownerReq := core.AgentRegisterRequest{
		AgentID: "e1-owner", Profile: "claude-1", SessionID: "s-o", CLIHarness: "claude-code",
		Model: core.ModelInfo{Provider: "anthropic", Name: "test", Capabilities: []string{"code_edit"}},
		Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
	}
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, ownerReq); err != nil {
		t.Fatalf("register owner failed: %v\n%s", err, out)
	}
	subOut, err := runCLI(t, bin, home, []string{"job", "submit", "-"}, core.JobSubmitRequest{
		RequestID: "e1-bin-job", OriginProfile: "claude-1", OriginSessionID: "s-o", OriginAgentID: "e1-owner",
		Prompt: "Long edit", IntentTags: []string{"backend"}, WorkspaceMode: core.WorkspaceShared,
	})
	if err != nil {
		t.Fatalf("submit failed: %v\n%s", err, subOut)
	}
	var sub core.JobSubmitResult
	_ = json.Unmarshal([]byte(subOut), &sub)

	// Simulate downtime longer than LeaseTTLMs (5.4s > 5.0s).
	time.Sleep(5400 * time.Millisecond)

	// Start sentinel (whose sweep ticker is 3s and heartbeat ticker is 15s -> previously failed E1!).
	sentinel := exec.Command(bin, "session", "start", "--agent", "e1-owner")
	sentinel.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := sentinel.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if sentinel.Process != nil {
			_ = sentinel.Process.Kill()
			_ = sentinel.Wait()
		}
	}()

	// Wait >3.5s so the 3s sweep ticker definitely fires, then verify job stayed CONFIRMED & MILESTONE succeeds!
	time.Sleep(3600 * time.Millisecond)
	jOut, err := runCLI(t, bin, home, []string{"job", "get", sub.Job.JobID}, nil)
	if err != nil {
		t.Fatalf("job get failed: %v\n%s", err, jOut)
	}
	var got core.JobEnvelope
	_ = json.Unmarshal([]byte(jOut), &got)
	if got.Status != core.JobConfirmed || got.FencingToken != sub.Job.FencingToken {
		t.Fatalf("E1 requirement failed: expected CONFIRMED at token=%d, got status=%s token=%d",
			sub.Job.FencingToken, got.Status, got.FencingToken)
	}
	if out, err := runCLI(t, bin, home, []string{"job", "update", "-"}, core.JobUpdateRequest{
		RequestID: "e1-bin-ms", JobID: sub.Job.JobID, AgentID: "e1-owner",
		FencingToken: sub.Job.FencingToken, EventType: core.EventMilestone, Summary: "still running",
	}); err != nil {
		t.Fatalf("owner MILESTONE after sentinel restart must succeed, got: %v\n%s", err, out)
	}
}

func TestClassifySentinelSignalReason(t *testing.T) {
	// Untracked CLI -> always records "signal".
	if got := classifySentinelSignalReason(0, 0, func(int, int64) bool { return false }, 50*time.Millisecond, 10*time.Millisecond); got != core.ShutdownReasonSignal {
		t.Fatalf("untracked CLI: expected %q, got %q", core.ShutdownReasonSignal, got)
	}

	// Already-dead parent CLI -> records "" (STATE=crashed).
	if got := classifySentinelSignalReason(1234, 999, func(int, int64) bool { return false }, 50*time.Millisecond, 10*time.Millisecond); got != "" {
		t.Fatalf("already-dead CLI: expected empty reason, got %q", got)
	}

	// Parent CLI dying during kernel exit_files->SZOMB window (alive for 2 checks, dead on 3rd) -> records "" (STATE=crashed).
	calls := 0
	got := classifySentinelSignalReason(1234, 999, func(int, int64) bool {
		calls++
		return calls < 3
	}, 200*time.Millisecond, 10*time.Millisecond)
	if got != "" {
		t.Fatalf("dying parent CLI race: expected empty reason, got %q (calls=%d)", got, calls)
	}

	// Parent CLI remains alive when sentinel alone is signaled -> records "signal".
	if got := classifySentinelSignalReason(1234, 999, func(int, int64) bool { return true }, 40*time.Millisecond, 10*time.Millisecond); got != core.ShutdownReasonSignal {
		t.Fatalf("live parent CLI: expected %q, got %q", core.ShutdownReasonSignal, got)
	}
}
