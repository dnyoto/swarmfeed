//go:build !windows

package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

// TestSentinelSIGHUPAfterCLIKillClassifiesAsCrashed reproduces the real macOS/Unix child-PTY finding:
// when a parent CLI is hard-killed (`kill -9`), closing its child PTY immediately sends SIGHUP to
// `swarmctl session start`. Because the parent CLI is dead, the sentinel must record an empty
// shutdown_reason so `swarmctl recover --dry-run` classifies it as STATE=crashed (not STATE=closed).
// Conversely, signaling the sentinel while the CLI stays alive must still record shutdown_reason="signal".
func TestSentinelSIGHUPAfterCLIKillClassifiesAsCrashed(t *testing.T) {
	bin := buildSwarmctlForTest(t)
	workDir := t.TempDir()
	home := filepath.Join(workDir, ".swarm")
	if out, err := runCLI(t, bin, home, []string{"init", "--dir", workDir}, nil); err != nil {
		t.Fatalf("init failed: %v\n%s", err, out)
	}

	regReq := core.AgentRegisterRequest{
		AgentID: "mac-crash-1", Profile: "agy-1", SessionID: "01234567-89ab-4cde-8f01-23456789abcd",
		CLIHarness: "antigravity-cli",
		ResumeHandle: &core.ResumeHandle{
			Harness:    "antigravity-cli",
			SessionRef: "01234567-89ab-4cde-8f01-23456789abcd",
		},
		Model: core.ModelInfo{Provider: "google", Name: "test", Capabilities: []string{"code_edit"}},
	}
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, regReq); err != nil {
		t.Fatalf("register failed: %v\n%s", err, out)
	}

	// 1. Spawn dummy CLI + sentinel bound to --cli-pid.
	dummyCLI := exec.Command(bin, "wait", "--agent", "mac-crash-1", "--after-seq", "0", "--timeout", "30")
	dummyCLI.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := dummyCLI.Start(); err != nil {
		t.Fatalf("start dummy cli: %v", err)
	}
	defer func() {
		if dummyCLI.Process != nil {
			_ = dummyCLI.Process.Kill()
		}
	}()

	sentinel := exec.Command(bin, "session", "start", "--agent", "mac-crash-1", "--cli-pid", strconv.Itoa(dummyCLI.Process.Pid))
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

	waitForSentinelPID := func(wantSentinelPID, wantCLIPID int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			out, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
			if err == nil {
				var list []core.AgentProfile
				if json.Unmarshal([]byte(out), &list) == nil && len(list) == 1 &&
					list[0].SentinelPID == wantSentinelPID && list[0].CLIPID == wantCLIPID {
					return
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("sentinel pid=%d cli_pid=%d not recorded in DB", wantSentinelPID, wantCLIPID)
	}
	waitForSentinelPID(sentinel.Process.Pid, dummyCLI.Process.Pid)

	// Simulate `kill -9 <cli_pid>` + immediate child-PTY SIGHUP to sentinel (before the 3s sweep tick!).
	_ = dummyCLI.Process.Signal(syscall.SIGKILL)
	_ = sentinel.Process.Signal(syscall.SIGHUP)
	_ = dummyCLI.Wait()

	select {
	case <-sentinelDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("sentinel did not exit after SIGHUP")
	}

	out, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	if err != nil {
		t.Fatalf("agent list failed: %v\n%s", err, out)
	}
	var list []core.AgentProfile
	if err := json.Unmarshal([]byte(out), &list); err != nil || len(list) != 1 {
		t.Fatalf("unexpected agent list: %v\n%s", err, out)
	}
	if list[0].Status != core.StatusOffline || list[0].ShutdownReason != "" {
		t.Fatalf("expected OFFLINE with empty shutdown_reason after SIGKILL+SIGHUP, got status=%q reason=%q",
			list[0].Status, list[0].ShutdownReason)
	}

	// Verify `swarmctl recover --dry-run --json` classifies it as STATE=crashed, ACTION=launch!
	recOut, err := runCLI(t, bin, home, []string{"recover", "--dry-run", "--json"}, nil)
	if err != nil {
		t.Fatalf("recover --dry-run failed: %v\n%s", err, recOut)
	}
	var plan core.RecoverPlan
	if err := json.Unmarshal([]byte(recOut), &plan); err != nil || len(plan.Agents) != 1 {
		t.Fatalf("unexpected recover plan: %v\n%s", err, recOut)
	}
	if plan.Agents[0].State != core.RecoverStateCrashed || plan.Agents[0].Action != core.RecoverActionLaunch {
		t.Fatalf("expected state=%q action=%q after kill -9 + SIGHUP, got state=%q action=%q (reason=%q)",
			core.RecoverStateCrashed, core.RecoverActionLaunch,
			plan.Agents[0].State, plan.Agents[0].Action, plan.Agents[0].Reason)
	}

	// 2. Sibling case: signal sentinel with SIGTERM while CLI stays alive -> must still record shutdown_reason="signal".
	dummyCLI2 := exec.Command(bin, "wait", "--agent", "mac-crash-1", "--after-seq", "0", "--timeout", "30")
	dummyCLI2.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := dummyCLI2.Start(); err != nil {
		t.Fatalf("start dummy cli 2: %v", err)
	}
	defer func() {
		if dummyCLI2.Process != nil {
			_ = dummyCLI2.Process.Kill()
			_ = dummyCLI2.Wait()
		}
	}()

	sentinel2 := exec.Command(bin, "session", "start", "--agent", "mac-crash-1", "--cli-pid", strconv.Itoa(dummyCLI2.Process.Pid))
	sentinel2.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := sentinel2.Start(); err != nil {
		t.Fatalf("start sentinel 2: %v", err)
	}
	s2Done := make(chan error, 1)
	go func() { s2Done <- sentinel2.Wait() }()
	waitForSentinelPID(sentinel2.Process.Pid, dummyCLI2.Process.Pid)

	_ = sentinel2.Process.Signal(syscall.SIGTERM)
	select {
	case <-s2Done:
	case <-time.After(5 * time.Second):
		t.Fatalf("sentinel2 did not exit after SIGTERM")
	}

	out2, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	if err != nil {
		t.Fatalf("agent list 2 failed: %v\n%s", err, out2)
	}
	var list2 []core.AgentProfile
	if err := json.Unmarshal([]byte(out2), &list2); err != nil || len(list2) != 1 {
		t.Fatalf("unexpected agent list 2: %v\n%s", err, out2)
	}
	if list2[0].Status != core.StatusOffline || list2[0].ShutdownReason != core.ShutdownReasonSignal {
		t.Fatalf("expected OFFLINE with shutdown_reason=%q when CLI stays alive, got status=%q reason=%q",
			core.ShutdownReasonSignal, list2[0].Status, list2[0].ShutdownReason)
	}

	// 3. Unix tab-close simulation on a normally started (`session start`) sentinel (U1):
	// sending SIGHUP to both the parent CLI and sentinel together leaves the CLI dead within the
	// 250ms poll window, so it intentionally records empty shutdown_reason -> STATE=crashed
	// (because a child-PTY sentinel on Unix cannot distinguish CLI kill -9 from CLI SIGHUP).
	dummyCLI3 := exec.Command(bin, "wait", "--agent", "mac-crash-1", "--after-seq", "0", "--timeout", "30")
	dummyCLI3.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := dummyCLI3.Start(); err != nil {
		t.Fatalf("start dummy cli 3: %v", err)
	}
	defer func() {
		if dummyCLI3.Process != nil {
			_ = dummyCLI3.Process.Kill()
		}
	}()

	sentinel3 := exec.Command(bin, "session", "start", "--agent", "mac-crash-1", "--cli-pid", strconv.Itoa(dummyCLI3.Process.Pid))
	sentinel3.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_DISABLE_ENV_CAPTURE=1")
	if err := sentinel3.Start(); err != nil {
		t.Fatalf("start sentinel 3: %v", err)
	}
	s3Done := make(chan error, 1)
	go func() { s3Done <- sentinel3.Wait() }()
	waitForSentinelPID(sentinel3.Process.Pid, dummyCLI3.Process.Pid)

	_ = dummyCLI3.Process.Signal(syscall.SIGHUP)
	_ = sentinel3.Process.Signal(syscall.SIGHUP)
	_ = dummyCLI3.Wait()

	select {
	case <-s3Done:
	case <-time.After(5 * time.Second):
		t.Fatalf("sentinel3 did not exit after SIGHUP")
	}

	out3, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	if err != nil {
		t.Fatalf("agent list 3 failed: %v\n%s", err, out3)
	}
	var list3 []core.AgentProfile
	if err := json.Unmarshal([]byte(out3), &list3); err != nil || len(list3) != 1 {
		t.Fatalf("unexpected agent list 3: %v\n%s", err, out3)
	}
	if list3[0].Status != core.StatusOffline || list3[0].ShutdownReason != "" {
		t.Fatalf("expected OFFLINE with empty shutdown_reason after simultaneous SIGHUP, got status=%q reason=%q",
			list3[0].Status, list3[0].ShutdownReason)
	}
	recOut3, err := runCLI(t, bin, home, []string{"recover", "--dry-run", "--json"}, nil)
	if err != nil {
		t.Fatalf("recover --dry-run 3 failed: %v\n%s", err, recOut3)
	}
	var plan3 core.RecoverPlan
	if err := json.Unmarshal([]byte(recOut3), &plan3); err != nil || len(plan3.Agents) != 1 {
		t.Fatalf("unexpected recover plan 3: %v\n%s", err, recOut3)
	}
	if plan3.Agents[0].State != core.RecoverStateCrashed || plan3.Agents[0].Action != core.RecoverActionLaunch {
		t.Fatalf("expected state=%q action=%q after Unix tab-close SIGHUP, got state=%q action=%q (reason=%q)",
			core.RecoverStateCrashed, core.RecoverActionLaunch,
			plan3.Agents[0].State, plan3.Agents[0].Action, plan3.Agents[0].Reason)
	}
}
