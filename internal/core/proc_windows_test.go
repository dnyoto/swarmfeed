//go:build windows

package core

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestWindowsProcessCmdLineNative_MatchesChildArgs(t *testing.T) {
	// N5: Spawn a real child process with a unique argument and assert NtQueryInformationProcess returns it.
	const marker = "swarmfeed-native-cmdline-marker-7391"
	cmd := exec.Command("cmd.exe", "/C", "ping", "-n", "10", "127.0.0.1", "&", "rem", marker)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}
	defer func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}()

	cmdLine, ok := windowsProcessCmdLineNative(cmd.Process.Pid)
	if !ok {
		t.Fatalf("windowsProcessCmdLineNative(%d) returned ok=false", cmd.Process.Pid)
	}
	if !strings.Contains(cmdLine, marker) {
		t.Fatalf("expected native cmdline to contain %q, got %q", marker, cmdLine)
	}

	// Self check also succeeds.
	selfLine, selfOK := windowsProcessCmdLineNative(os.Getpid())
	if !selfOK || selfLine == "" {
		t.Fatalf("expected non-empty native cmdline for self pid=%d, got ok=%v line=%q", os.Getpid(), selfOK, selfLine)
	}
}
