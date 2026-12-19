package main

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

func startStandinCLI(t *testing.T, bin, home string) (*exec.Cmd, func()) {
	t.Helper()
	cmd := exec.Command(bin, "mcp")
	cmd.Env = append(os.Environ(),
		"SWARM_HOME="+home,
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("standin stdin pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start standin CLI: %v", err)
	}
	cleanup := func() {
		_ = stdinPipe.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}
	t.Cleanup(cleanup)
	return cmd, cleanup
}

func TestCLI_WaitDefaultIndefinite_ExitCodes_NotFound_AndDeadCLIReap(t *testing.T) {
	t.Setenv("SWARM_GLOBAL_HOME", t.TempDir())
	bin := buildSwarmctlForTest(t)
	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")

	if out, err := runCLI(t, bin, home, []string{"init", "--dir", ws}, nil); err != nil {
		t.Fatalf("init failed: %v\n%s", err, out)
	}
	for _, aid := range []string{"w1", "w2", "w3", "w4"} {
		reg := core.AgentRegisterRequest{
			AgentID: aid, Profile: "p-" + aid, SessionID: "s-" + aid, CLIHarness: "custom",
		}
		if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, reg); err != nil {
			t.Fatalf("register %s failed: %v\n%s", aid, err, out)
		}
	}

	// 1. Unregistered / typo'd agent fails immediately (exit 1, AGENT_NOT_FOUND) instead of hanging.
	startNF := time.Now()
	outNF, errNF := runCLI(t, bin, home, []string{"wait", "--agent", "orch-typo", "--after-seq", "0"}, nil)
	var eeNF *exec.ExitError
	if !errors.As(errNF, &eeNF) || eeNF.ExitCode() != 1 || !strings.Contains(outNF, "AGENT_NOT_FOUND") {
		t.Fatalf("expected exit 1 + AGENT_NOT_FOUND for typo'd agent, got err=%v out=%s", errNF, outNF)
	}
	if time.Since(startNF) > 3*time.Second {
		t.Fatalf("expected fast AGENT_NOT_FOUND failure, took %v", time.Since(startNF))
	}

	// 2. Default wait (no --timeout) stops cleanly on `session stop` with exit code 3 and stopped/session_stop.
	waitCmd := exec.Command(bin, "wait", "--agent", "w1", "--after-seq", "0", "--poll-ms", "50")
	waitCmd.Env = append(os.Environ(),
		"SWARM_HOME="+home,
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	type cliDone struct {
		out []byte
		err error
	}
	doneCh := make(chan cliDone, 1)
	go func() {
		o, e := waitCmd.CombinedOutput()
		doneCh <- cliDone{o, e}
	}()
	defer func() {
		if waitCmd.Process != nil {
			_ = waitCmd.Process.Kill()
		}
	}()

	time.Sleep(250 * time.Millisecond)
	select {
	case r := <-doneCh:
		t.Fatalf("default indefinite wait exited early: err=%v out=%s", r.err, string(r.out))
	default:
	}

	if out, err := runCLI(t, bin, home, []string{"session", "stop", "--agent", "w1"}, nil); err != nil {
		t.Fatalf("session stop failed: %v\n%s", err, out)
	}

	select {
	case r := <-doneCh:
		var ee *exec.ExitError
		if !errors.As(r.err, &ee) || ee.ExitCode() != 3 {
			t.Fatalf("expected exit code 3 on session stop, got err=%v out=%s", r.err, string(r.out))
		}
		var wr core.WaitResult
		if err := json.Unmarshal(r.out, &wr); err != nil {
			t.Fatalf("parse wait JSON failed: %v raw=%s", err, string(r.out))
		}
		if wr.Status != "stopped" || wr.StopReason != "session_stop" {
			t.Fatalf("expected stopped/session_stop, got %+v", wr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("swarmctl wait did not exit promptly after session stop")
	}

	// 3. Hard-killed stand-in CLI bound via sentinel (`session start --cli-pid`) reaps default `wait` with exit 3 / cli_exited.
	standin1, _ := startStandinCLI(t, bin, home)
	sent := exec.Command(bin, "session", "start", "--agent", "w3", "--cli-pid", strconv.Itoa(standin1.Process.Pid))
	sent.Env = append(os.Environ(),
		"SWARM_HOME="+home,
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	if err := sent.Start(); err != nil {
		t.Fatalf("start sentinel: %v", err)
	}
	defer func() {
		if sent.Process != nil {
			_ = sent.Process.Kill()
		}
		_ = sent.Wait()
	}()

	// Wait until sentinel records cli_pid in DB.
	deadline := time.Now().Add(5 * time.Second)
	var recorded bool
	for time.Now().Before(deadline) {
		out, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
		if err == nil {
			var agents []core.AgentProfile
			if json.Unmarshal([]byte(out), &agents) == nil {
				for _, a := range agents {
					if a.AgentID == "w3" && a.CLIPID == standin1.Process.Pid && a.CLIStartedAtNS > 0 {
						recorded = true
						break
					}
				}
			}
		}
		if recorded {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !recorded {
		t.Fatalf("sentinel did not record cli_pid=%d for w3", standin1.Process.Pid)
	}

	waitDeadDB := exec.Command(bin, "wait", "--agent", "w3", "--after-seq", "0", "--poll-ms", "50")
	waitDeadDB.Env = append(os.Environ(),
		"SWARM_HOME="+home,
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	doneDB := make(chan cliDone, 1)
	go func() {
		o, e := waitDeadDB.CombinedOutput()
		doneDB <- cliDone{o, e}
	}()
	defer func() {
		if waitDeadDB.Process != nil {
			_ = waitDeadDB.Process.Kill()
		}
	}()

	time.Sleep(250 * time.Millisecond)
	select {
	case r := <-doneDB:
		t.Fatalf("wait for live stand-in CLI exited early: err=%v out=%s", r.err, string(r.out))
	default:
	}

	// Hard-kill the stand-in CLI process -> listener MUST exit cleanly with code 3 and stopped/cli_exited.
	if err := standin1.Process.Kill(); err != nil {
		t.Fatalf("kill standin1: %v", err)
	}
	_ = standin1.Wait()

	select {
	case r := <-doneDB:
		var ee *exec.ExitError
		if !errors.As(r.err, &ee) || ee.ExitCode() != 3 {
			t.Fatalf("expected exit code 3 on dead DB-tracked CLI, got err=%v out=%s", r.err, string(r.out))
		}
		var wr core.WaitResult
		if err := json.Unmarshal(r.out, &wr); err != nil {
			t.Fatalf("parse wait JSON failed: %v raw=%s", err, string(r.out))
		}
		if wr.Status != "stopped" || wr.StopReason != "cli_exited" {
			t.Fatalf("expected stopped/cli_exited, got %+v", wr)
		}
	case <-time.After(8 * time.Second):
		t.Fatalf("swarmctl wait outlived hard-killed stand-in CLI")
	}

	// 4. Direct `wait --cli-pid <standin>` without a sentinel also reaps on hard kill (exit 3 / cli_exited).
	standin2, _ := startStandinCLI(t, bin, home)
	waitExp := exec.Command(bin, "wait", "--agent", "w4", "--after-seq", "0", "--poll-ms", "50", "--cli-pid", strconv.Itoa(standin2.Process.Pid))
	waitExp.Env = append(os.Environ(),
		"SWARM_HOME="+home,
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	doneExp := make(chan cliDone, 1)
	go func() {
		o, e := waitExp.CombinedOutput()
		doneExp <- cliDone{o, e}
	}()
	defer func() {
		if waitExp.Process != nil {
			_ = waitExp.Process.Kill()
		}
	}()
	time.Sleep(250 * time.Millisecond)
	if err := standin2.Process.Kill(); err != nil {
		t.Fatalf("kill standin2: %v", err)
	}
	_ = standin2.Wait()
	select {
	case r := <-doneExp:
		var ee *exec.ExitError
		if !errors.As(r.err, &ee) || ee.ExitCode() != 3 {
			t.Fatalf("expected exit code 3 on dead --cli-pid, got err=%v out=%s", r.err, string(r.out))
		}
		var wr core.WaitResult
		if err := json.Unmarshal(r.out, &wr); err != nil || wr.Status != "stopped" || wr.StopReason != "cli_exited" {
			t.Fatalf("expected stopped/cli_exited for --cli-pid, got err=%v wr=%+v raw=%s", err, wr, string(r.out))
		}
	case <-time.After(8 * time.Second):
		t.Fatalf("swarmctl wait --cli-pid outlived hard-killed process")
	}

	// 5. Negative --timeout and --cli-pid are rejected cleanly.
	if out, err := runCLI(t, bin, home, []string{"wait", "--agent", "w2", "--after-seq", "0", "--timeout", "-1"}, nil); err == nil {
		t.Fatalf("expected error for --timeout -1, got success: %s", out)
	}
	if out, err := runCLI(t, bin, home, []string{"wait", "--agent", "w2", "--after-seq", "0", "--cli-pid", "-5"}, nil); err == nil {
		t.Fatalf("expected error for --cli-pid -5, got success: %s", out)
	}

	// 6. Explicit positive --timeout still exits with code 2 and status="timeout".
	outTO, errTO := runCLI(t, bin, home, []string{"wait", "--agent", "w2", "--after-seq", "0", "--timeout", "1", "--poll-ms", "50"}, nil)
	var ee *exec.ExitError
	if !errors.As(errTO, &ee) || ee.ExitCode() != 2 {
		t.Fatalf("expected exit code 2 for explicit --timeout 1, got err=%v out=%s", errTO, outTO)
	}
	var wrTO core.WaitResult
	if err := json.Unmarshal([]byte(outTO), &wrTO); err != nil || wrTO.Status != "timeout" {
		t.Fatalf("expected JSON status=timeout, got err=%v out=%s", err, outTO)
	}
}
