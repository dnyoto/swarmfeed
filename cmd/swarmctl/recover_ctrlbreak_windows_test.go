//go:build windows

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
	"golang.org/x/sys/windows"
)

// TestPhase1_X6_LaunchSurvivesWindowsCtrlBreak verifies that sending a real Windows CTRL_BREAK_EVENT
// to `_launch`'s process group does NOT kill `_launch` (0xC000013A); `_launch` swallows the interrupt
// on a drained signal.Notify channel, stays alive as the supervising sentinel while the interactive child
// CLI handles the interrupt, and exits cleanly when the child later exits.
func TestPhase1_X6_LaunchSurvivesWindowsCtrlBreak(t *testing.T) {
	bin := buildSwarmctlForTest(t)

	// Compile a tiny interrupt-tolerant stand-in CLI (no GUI window).
	cliDir := t.TempDir()
	cliSrc := `package main

import (
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"time"
)

func main() {
	readyFile := os.Getenv("CLI_READY_FILE")
	intFile := os.Getenv("CLI_INT_FILE")
	holdFile := os.Getenv("CLI_HOLD_FILE")

	var ints atomic.Int32
	ch := make(chan os.Signal, 16)
	signal.Notify(ch, os.Interrupt)
	go func() {
		for range ch {
			n := ints.Add(1)
			if intFile != "" {
				_ = os.WriteFile(intFile, []byte(strconv.Itoa(int(n))), 0o600)
			}
		}
	}()

	if readyFile != "" {
		_ = os.WriteFile(readyFile, []byte(strconv.Itoa(os.Getpid())), 0o600)
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(holdFile); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}
`
	if err := os.WriteFile(filepath.Join(cliDir, "main.go"), []byte(cliSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	cliBin := filepath.Join(cliDir, "intcli.exe")
	if out, err := exec.Command("go", "build", "-o", cliBin, filepath.Join(cliDir, "main.go")).CombinedOutput(); err != nil {
		t.Fatalf("build intcli: %v\n%s", err, string(out))
	}

	ws := t.TempDir()
	home := filepath.Join(ws, ".swarm")
	gHome := t.TempDir()
	gCfg := core.GlobalRecoveryConfig{
		CustomAdapters: map[string]core.GlobalCustomAdapter{
			"int-cli": {Binary: cliBin, ResumeArgs: []string{"--resume={{session_ref}}"}, Approved: true},
		},
	}
	gB, _ := json.Marshal(gCfg)
	_ = os.WriteFile(filepath.Join(gHome, "recovery.json"), gB, 0o600)
	t.Setenv("SWARM_GLOBAL_HOME", gHome)

	if out, err := runCLI(t, bin, home, []string{"init", "--dir", ws}, nil); err != nil {
		t.Fatalf("init: %v\n%s", err, out)
	}
	deadPID, deadSt := spawnAndExitDummy(t, bin, home)
	if out, err := runCLI(t, bin, home, []string{"agent", "register", "-"}, core.AgentRegisterRequest{
		AgentID: "x6-agent", Profile: "int-1", SessionID: "s1", CLIHarness: "int-cli",
		ResumeHandle: &core.ResumeHandle{Harness: "int-cli", SessionRef: "int-sess-12345678"},
		CLIPID: deadPID, CLIStartedAtNS: deadSt,
		Model: core.ModelInfo{Provider: "test", Name: "m"},
	}); err != nil {
		t.Fatalf("register: %v\n%s", err, out)
	}

	st, err := core.Open(core.OpenOptions{SwarmHome: home})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := st.PrepareRecovery(t.Context(), core.RecoverOptions{WorkspaceRoot: ws})
	_ = st.Close()
	if err != nil || len(plan.Agents) != 1 || plan.Agents[0].Token == "" {
		t.Fatalf("PrepareRecovery failed: err=%v plan=%+v", err, plan)
	}

	sigDir := t.TempDir()
	readyFile := filepath.Join(sigDir, "ready.pid")
	intFile := filepath.Join(sigDir, "ints.txt")
	holdFile := filepath.Join(sigDir, "hold.done")

	// Start `_launch` in its own process group (same hidden console; NO new desktop window!).
	launchCmd := exec.Command(bin, "_launch", "--swarm-home", home, plan.Agents[0].Token)
	launchCmd.Dir = ws
	launchCmd.Env = append(os.Environ(),
		"SWARM_GLOBAL_HOME="+gHome,
		"CLI_READY_FILE="+readyFile,
		"CLI_INT_FILE="+intFile,
		"CLI_HOLD_FILE="+holdFile,
	)
	launchCmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP,
	}
	if err := launchCmd.Start(); err != nil {
		t.Fatalf("start _launch: %v", err)
	}
	launchDone := make(chan error, 1)
	go func() { launchDone <- launchCmd.Wait() }()
	defer func() {
		_ = os.WriteFile(holdFile, []byte("done"), 0o600)
		select {
		case <-launchDone:
		case <-time.After(3 * time.Second):
			_ = launchCmd.Process.Kill()
		}
	}()

	// Wait until stand-in CLI starts and writes its PID.
	var childPID int
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(readyFile); err == nil && len(b) > 0 {
			if p, err := strconv.Atoi(string(b)); err == nil && p > 0 {
				childPID = p
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatalf("stand-in CLI did not start under _launch")
	}

	// Send real Windows CTRL_BREAK_EVENT to `_launch`'s process group!
	if err := windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, uint32(launchCmd.Process.Pid)); err != nil {
		// In headless CI runners without an attached console, GenerateConsoleCtrlEvent returns ERROR_INVALID_HANDLE; skip cleanly if no console exists.
		if err == windows.ERROR_INVALID_HANDLE {
			t.Skipf("no attached Windows console in CI environment: %v", err)
		}
		t.Fatalf("GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT) failed: %v", err)
	}

	// Wait up to 2.5s: `_launch` MUST stay alive (not exit 0xC000013A) while child receives the interrupt!
	select {
	case err := <-launchDone:
		t.Fatalf("X6 FAILED: _launch exited prematurely on CTRL_BREAK_EVENT: %v", err)
	case <-time.After(2 * time.Second):
	}

	// Verify child CLI actually received the interrupt AND agent is still ONLINE supervised by `_launch`!
	if b, err := os.ReadFile(intFile); err != nil || len(b) == 0 {
		t.Fatalf("expected stand-in CLI to receive CTRL_BREAK_EVENT, intFile err=%v content=%q", err, string(b))
	}
	aOut, err := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var list []core.AgentProfile
	_ = json.Unmarshal([]byte(aOut), &list)
	if len(list) != 1 || list[0].Status != core.StatusOnline || list[0].SentinelPID != launchCmd.Process.Pid || list[0].CLIPID != childPID {
		t.Fatalf("expected agent ONLINE supervised by _launch pid=%d and child pid=%d, got %+v",
			launchCmd.Process.Pid, childPID, list)
	}

	// Now let child exit cleanly (code 0) -> `_launch` MUST exit 0 and record OFFLINE/clean_exit!
	_ = os.WriteFile(holdFile, []byte("done"), 0o600)
	select {
	case err := <-launchDone:
		if err != nil {
			t.Fatalf("expected clean _launch exit 0 after child quit, got: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("_launch did not exit after child exited")
	}

	aOut2, _ := runCLI(t, bin, home, []string{"agent", "list"}, nil)
	var list2 []core.AgentProfile
	_ = json.Unmarshal([]byte(aOut2), &list2)
	if len(list2) != 1 || list2[0].Status != core.StatusOffline || list2[0].ShutdownReason != core.ShutdownReasonCleanExit {
		t.Fatalf("expected OFFLINE/clean_exit after child quit, got %+v", list2)
	}
}
