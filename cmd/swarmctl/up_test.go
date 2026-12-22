package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

func TestCLI_UpOneCommandBootstrap_IdempotentAndWaitMode(t *testing.T) {
	t.Setenv("SWARM_GLOBAL_HOME", t.TempDir())
	bin := buildSwarmctlForTest(t)
	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")

	// S1a: Explicit dead --cli-pid MUST fail fast BEFORE creating .swarm/ or registering!
	deadCmd := exec.Command(bin, "up", "--dir", ws, "--cli-pid", "99999999")
	deadCmd.Env = append(os.Environ(),
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	if out, err := deadCmd.CombinedOutput(); err == nil {
		t.Fatalf("expected dead --cli-pid to fail before init/register, got success: %s", string(out))
	}
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Fatalf("dead --cli-pid must not initialize .swarm/ before failing")
	}

	// S1b: With no detectable CLI and no --cli-pid, `up` MUST skip spawning an un-reapable orphan sentinel!
	noCLICmd := exec.Command(bin, "up", "--dir", ws, "--agent", "orch-nocli")
	noCLICmd.Env = append(os.Environ(),
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	outNoCLI, err := noCLICmd.CombinedOutput()
	if err != nil {
		t.Fatalf("up without CLI PID failed: %v\n%s", err, string(outNoCLI))
	}
	var resNoCLI UpResult
	if err := json.Unmarshal(outNoCLI, &resNoCLI); err != nil {
		t.Fatalf("decode UpResult (no CLI): %v\n%s", err, string(outNoCLI))
	}
	if !resNoCLI.Initialized || resNoCLI.Sentinel != "skipped" || resNoCLI.SentinelReason != "no_cli_pid_detected" {
		t.Fatalf("expected initialized=true, sentinel=skipped/no_cli_pid_detected, got %+v", resNoCLI)
	}

	// 1. Register an agent with full model details (capabilities + context_window), then run `swarmctl up`:
	// B2: model must be preserved on plain re-run; B3: role/tags must merge without wiping other fields or posting duplicate PRESENCE_ANNOUNCE.
	standin, _ := startStandinCLI(t, bin, home)
	richReg := core.AgentRegisterRequest{
		AgentID:    "orch-fast",
		Profile:    "claude-1",
		SessionID:  "s-rich",
		CLIHarness: "claude-code",
		CLIPID:     standin.Process.Pid,
		Model: core.ModelInfo{
			Provider:      "anthropic",
			Name:          "claude-test",
			ContextWindow: 1000000,
			Capabilities:  []string{"code_edit", "shell"},
		},
		Role: &core.RoleSpec{
			Source:      core.RoleHumanDefined,
			Title:       "Reviewer",
			Description: "Critical reviewer",
			Tags:        []string{"testing", "docs"},
		},
	}
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, richReg); err != nil {
		t.Fatalf("seed rich agent: %v\n%s", err, out)
	}

	// Cleanly stop detached sentinels even on early failure so temp dirs clean up cleanly on Windows.
	t.Cleanup(func() {
		_, _ = runCLI(t, bin, home, []string{"session", "stop", "--agent", "orch-fast"}, nil)
		_, _ = runCLI(t, bin, home, []string{"session", "stop", "--agent", "orch-race"}, nil)
	})

	// Plain `up` (no --agent, matched via --cli-pid) -> preserves model, role, and starts detached sentinel!
	upCmd := exec.Command(bin, "up", "--dir", ws, "--cli-pid", strconv.Itoa(standin.Process.Pid))
	upCmd.Env = append(os.Environ(),
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	out1, err := upCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("swarmctl up failed: %v\n%s", err, string(out1))
	}
	var res1 UpResult
	if err := json.Unmarshal(out1, &res1); err != nil {
		t.Fatalf("decode UpResult: %v\nraw=%s", err, string(out1))
	}
	if res1.Initialized || res1.AgentID != "orch-fast" || res1.Sentinel != "started" {
		t.Fatalf("expected reuse of orch-fast with sentinel=started, got %+v", res1)
	}

	// Wait until detached sentinel records its sentinel_pid in DB, and verify model was NOT wiped (B2)!
	deadline := time.Now().Add(5 * time.Second)
	var firstSentinelPID int
	for time.Now().Before(deadline) {
		listOut, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
		if err == nil {
			var agents []core.AgentProfile
			if json.Unmarshal([]byte(listOut), &agents) == nil {
				for _, a := range agents {
					if a.AgentID == "orch-fast" && a.SentinelPID > 0 {
						firstSentinelPID = a.SentinelPID
						if a.Model.Provider != "anthropic" || a.Model.Name != "claude-test" || a.Model.ContextWindow != 1000000 || len(a.Model.Capabilities) != 2 {
							t.Fatalf("B2: swarmctl up wiped stored model: got %+v", a.Model)
						}
						break
					}
				}
			}
		}
		if firstSentinelPID > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if firstSentinelPID == 0 {
		t.Fatalf("detached sentinel spawned by swarmctl up did not record sentinel_pid")
	}

	// B3: `up --tags backend` MUST preserve existing Title ("Reviewer") and Description ("Critical reviewer")!
	// And re-running the exact same `--tags backend` MUST NOT add another PRESENCE_ANNOUNCE post!
	countPresence := func() int {
		st, err := core.Open(core.OpenOptions{SwarmHome: home, ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		var n int
		if err := st.DB.QueryRow(`SELECT COUNT(*) FROM posts WHERE kind = 'PRESENCE_ANNOUNCE' AND author_id = 'orch-fast'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	beforePresence := countPresence()
	for i := 0; i < 3; i++ {
		c := exec.Command(bin, "up", "--dir", ws, "--agent", "orch-fast", "--tags", "backend", "--cli-pid", strconv.Itoa(standin.Process.Pid))
		c.Env = append(os.Environ(), "SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"), "SWARM_DISABLE_ENV_CAPTURE=1")
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("up --tags run %d failed: %v\n%s", i, err, string(out))
		}
	}
	afterPresence := countPresence()
	if afterPresence != beforePresence+1 {
		t.Fatalf("B3: expected exactly 1 PRESENCE_ANNOUNCE across 3 identical --tags runs, got delta=%d (before=%d after=%d)",
			afterPresence-beforePresence, beforePresence, afterPresence)
	}
	listOut, _ := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	var agentsAfter []core.AgentProfile
	_ = json.Unmarshal([]byte(listOut), &agentsAfter)
	for _, a := range agentsAfter {
		if a.AgentID == "orch-fast" {
			if a.Role.Title != "Reviewer" || a.Role.Description != "Critical reviewer" || len(a.Role.Tags) != 1 || a.Role.Tags[0] != "backend" {
				t.Fatalf("B3: expected merged role (Title=Reviewer, Desc=Critical reviewer, Tags=[backend]), got %+v", a.Role)
			}
		}
	}

	// B5: 4 concurrent `swarmctl up` calls for a brand-new agent MUST leave only ONE live sentinel holding the slot!
	standinConc, _ := startStandinCLI(t, bin, home)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := exec.Command(bin, "up", "--dir", ws, "--agent", "orch-race", "--harness", "custom", "--cli-pid", strconv.Itoa(standinConc.Process.Pid))
			c.Env = append(os.Environ(), "SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"), "SWARM_DISABLE_ENV_CAPTURE=1")
			_, _ = c.CombinedOutput()
		}()
	}
	wg.Wait()
	// Also launch two explicit overlapping `session start` processes against orch-race and confirm the second exits cleanly!
	deadline = time.Now().Add(5 * time.Second)
	var winnerPID int
	for time.Now().Before(deadline) {
		lo, _ := runCLI(t, bin, home, []string{"agent", "list"}, nil)
		var al []core.AgentProfile
		if json.Unmarshal([]byte(lo), &al) == nil {
			for _, a := range al {
				if a.AgentID == "orch-race" && a.SentinelPID > 0 && core.ProcessAlive(a.SentinelPID, a.SentinelStartedAtNS) {
					winnerPID = a.SentinelPID
					break
				}
			}
		}
		if winnerPID > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if winnerPID == 0 {
		t.Fatalf("B5: no winning sentinel recorded for orch-race")
	}
	dupSent := exec.Command(bin, "session", "start", "--agent", "orch-race", "--cli-pid", strconv.Itoa(standinConc.Process.Pid))
	dupSent.Env = append(os.Environ(), "SWARM_HOME="+home, "SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"), "SWARM_DISABLE_ENV_CAPTURE=1")
	dupDone := make(chan error, 1)
	go func() {
		_, err := dupSent.CombinedOutput()
		dupDone <- err
	}()
	select {
	case err := <-dupDone:
		if err != nil {
			t.Fatalf("B5: duplicate session start should exit cleanly (0), got err=%v", err)
		}
	case <-time.After(4 * time.Second):
		if dupSent.Process != nil {
			_ = dupSent.Process.Kill()
		}
		t.Fatalf("B5: duplicate session start stayed running instead of exiting when live sentinel already active")
	}

	// 3. `swarmctl up --wait` emits compact 1-line ready JSON on stderr and pure WaitResult JSON on stdout,
	// wakes immediately on an URGENT mention, and exits 0!
	upWait := exec.Command(bin, "up", "--dir", ws, "--agent", "orch-listener", "--harness", "antigravity-cli", "--no-sentinel", "--wait", "--poll-ms", "50")
	upWait.Env = append(os.Environ(),
		"SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"),
		"SWARM_DISABLE_ENV_CAPTURE=1",
	)
	var stdoutBuf, stderrBuf bytes.Buffer
	upWait.Stdout = &stdoutBuf
	upWait.Stderr = &stderrBuf
	if err := upWait.Start(); err != nil {
		t.Fatalf("start up --wait: %v", err)
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- upWait.Wait() }()
	defer func() {
		if upWait.Process != nil {
			_ = upWait.Process.Kill()
		}
	}()

	deadline = time.Now().Add(5 * time.Second)
	var listenerReg bool
	for time.Now().Before(deadline) {
		listOut, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
		if err == nil && strings.Contains(listOut, `"orch-listener"`) {
			listenerReg = true
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !listenerReg {
		t.Fatalf("up --wait did not register orch-listener promptly; stderr=%s", stderrBuf.String())
	}

	postReq := core.BoardPostRequest{
		RequestID:   "up-wait-ping-1",
		AuthorID:    "orch-fast",
		Kind:        core.KindFinding,
		Summary:     "Ping listener",
		Body:        "@orch-listener wake up",
		Mentions:    []string{"orch-listener"},
		UrgencyHint: core.LaneUrgent,
	}
	if out, err := runCLI(t, bin, home, []string{"board", "post", "-"}, postReq); err != nil {
		t.Fatalf("board post failed: %v\n%s", err, out)
	}

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("expected exit 0 on urgent wake, got err=%v stdout=%s stderr=%s", err, stdoutBuf.String(), stderrBuf.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("up --wait did not wake on URGENT mention; stderr=%s", stderrBuf.String())
	}

	var readyHeader UpResult
	if err := json.Unmarshal([]byte(strings.TrimSpace(stderrBuf.String())), &readyHeader); err != nil || readyHeader.AgentID != "orch-listener" {
		t.Fatalf("expected compact UpResult JSON on stderr, got err=%v stderr=%s", err, stderrBuf.String())
	}
	var waitRes core.WaitResult
	if err := json.Unmarshal(stdoutBuf.Bytes(), &waitRes); err != nil || waitRes.Status != "woken" || len(waitRes.Events) != 1 {
		t.Fatalf("expected pure WaitResult JSON on stdout with 1 event, got err=%v res=%+v stdout=%s", err, waitRes, stdoutBuf.String())
	}

	// Cleanly stop detached sentinels so temp dirs clean up cleanly on Windows.
	_, _ = runCLI(t, bin, home, []string{"session", "stop", "--agent", "orch-fast"}, nil)
	_, _ = runCLI(t, bin, home, []string{"session", "stop", "--agent", "orch-race"}, nil)

	// 4. Flag-based `agent register` works without raw JSON, and `--help` exits 0 without initializing `.swarm/`.
	soloDir := t.TempDir()
	helpCmd := exec.Command(bin, "agent", "register", "--help")
	helpCmd.Dir = soloDir
	helpCmd.Env = append(os.Environ(), "SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"))
	if out, err := helpCmd.CombinedOutput(); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) && ee.ExitCode() != 0 {
			t.Fatalf("agent register --help should exit 0, got err=%v out=%s", err, string(out))
		}
	}
	if _, err := os.Stat(filepath.Join(soloDir, ".swarm")); !os.IsNotExist(err) {
		t.Fatalf("agent register --help must stay dormant and not create .swarm/")
	}

	outFlagReg, err := runCLI(t, bin, home, []string{"agent", "register", "--agent", "flag-reg-1", "--harness", "custom", "--model", "m1"}, nil)
	if err != nil || !strings.Contains(outFlagReg, `"flag-reg-1"`) {
		t.Fatalf("flag-based agent register failed: err=%v out=%s", err, outFlagReg)
	}
}

func TestCLI_UpReplacesSentinelWhenCLIProcessChanges(t *testing.T) {
	t.Setenv("SWARM_GLOBAL_HOME", t.TempDir())
	bin := buildSwarmctlForTest(t)
	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")

	t.Cleanup(func() {
		_, _ = runCLI(t, bin, home, []string{"session", "stop", "--agent", "orch-r1"}, nil)
		_, _ = runCLI(t, bin, home, []string{"session", "stop", "--agent", "orch-r2"}, nil)
	})

	waitForSentinel := func(agentID string, wantCLIPID, notSentPID int) (int, int64) {
		t.Helper()
		deadline := time.Now().Add(6 * time.Second)
		for time.Now().Before(deadline) {
			lo, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
			if err == nil {
				var al []core.AgentProfile
				if json.Unmarshal([]byte(lo), &al) == nil {
					for _, a := range al {
						if a.AgentID == agentID && a.Status == core.StatusOnline &&
							a.CLIPID == wantCLIPID && a.SentinelPID > 0 && a.SentinelPID != notSentPID &&
							core.ProcessAlive(a.SentinelPID, a.SentinelStartedAtNS) {
							return a.SentinelPID, a.SentinelStartedAtNS
						}
					}
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for live sentinel on %s with cli_pid=%d (notSentPID=%d)", agentID, wantCLIPID, notSentPID)
		return 0, 0
	}

	// Scenario 1 (R1): Old CLI A and new CLI B both alive; B runs `up` -> replaces sentinel A with sentinel B -> A closes.
	cliA, killA := startStandinCLI(t, bin, home)
	cliB, _ := startStandinCLI(t, bin, home)

	runUp := func(agentID string, cliPID int) UpResult {
		t.Helper()
		c := exec.Command(bin, "up", "--dir", ws, "--agent", agentID, "--harness", "custom", "--cli-pid", strconv.Itoa(cliPID))
		c.Env = append(os.Environ(), "SWARM_GLOBAL_HOME="+os.Getenv("SWARM_GLOBAL_HOME"), "SWARM_DISABLE_ENV_CAPTURE=1")
		out, err := c.CombinedOutput()
		if err != nil {
			t.Fatalf("up %s cli=%d failed: %v\n%s", agentID, cliPID, err, string(out))
		}
		var r UpResult
		if err := json.Unmarshal(out, &r); err != nil {
			t.Fatalf("decode up: %v\n%s", err, string(out))
		}
		return r
	}

	rA := runUp("orch-r1", cliA.Process.Pid)
	if rA.Sentinel != "started" {
		t.Fatalf("expected sentinel=started for A, got %+v", rA)
	}
	sentA, sentAStart := waitForSentinel("orch-r1", cliA.Process.Pid, 0)

	// New CLI B takes over while A is still alive: MUST NOT report already_running!
	rB := runUp("orch-r1", cliB.Process.Pid)
	if rB.Sentinel != "started" {
		t.Fatalf("R1: expected new sentinel=started when CLI changed A->B, got %+v", rB)
	}
	sentB, sentBStart := waitForSentinel("orch-r1", cliB.Process.Pid, sentA)

	// Kill old CLI A and wait past sentinel's 3s sweep tick -> agent MUST remain ONLINE with sentinel B!
	killA()
	time.Sleep(3500 * time.Millisecond)
	if core.ProcessAlive(sentA, sentAStart) {
		t.Fatalf("R1: superseded sentinel A pid=%d is still alive", sentA)
	}
	if !core.ProcessAlive(sentB, sentBStart) {
		t.Fatalf("R1: new sentinel B pid=%d died after old CLI A exited", sentB)
	}
	lo, _ := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	var al []core.AgentProfile
	_ = json.Unmarshal([]byte(lo), &al)
	for _, a := range al {
		if a.AgentID == "orch-r1" {
			if a.Status != core.StatusOnline || a.CLIPID != cliB.Process.Pid || a.SentinelPID != sentB {
				t.Fatalf("R1: expected orch-r1 ONLINE with cli=%d sent=%d after A exited, got %+v", cliB.Process.Pid, sentB, a)
			}
		}
	}

	// Scenario 2 (R1): Old CLI A2 killed, new CLI B2 runs `up` 200ms later (before A2's sentinel sweeps).
	cliA2, killA2 := startStandinCLI(t, bin, home)
	cliB2, _ := startStandinCLI(t, bin, home)
	runUp("orch-r2", cliA2.Process.Pid)
	sentA2, _ := waitForSentinel("orch-r2", cliA2.Process.Pid, 0)

	killA2()
	time.Sleep(200 * time.Millisecond)
	rB2 := runUp("orch-r2", cliB2.Process.Pid)
	if rB2.Sentinel != "started" {
		t.Fatalf("R1 race: expected sentinel=started when B2 starts 200ms after A2 killed, got %+v", rB2)
	}
	sentB2, sentB2Start := waitForSentinel("orch-r2", cliB2.Process.Pid, sentA2)
	time.Sleep(3500 * time.Millisecond)
	if !core.ProcessAlive(sentB2, sentB2Start) {
		t.Fatalf("R1 race: sentinel B2 died")
	}
	lo2, _ := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	var al2 []core.AgentProfile
	_ = json.Unmarshal([]byte(lo2), &al2)
	for _, a := range al2 {
		if a.AgentID == "orch-r2" {
			if a.Status != core.StatusOnline || a.CLIPID != cliB2.Process.Pid || a.SentinelPID != sentB2 {
				t.Fatalf("R1 race: expected orch-r2 ONLINE with cli=%d sent=%d, got %+v", cliB2.Process.Pid, sentB2, a)
			}
		}
	}
}
