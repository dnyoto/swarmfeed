//go:build windows

package core

import (
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

const stillActiveExitCode = 259

// ProcessStartTimeNS returns the Windows process creation time in Unix nanoseconds.
func ProcessStartTimeNS(pid int) (int64, error) {
	if pid <= 0 {
		return 0, errors.New("invalid pid")
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return 0, err
	}
	defer windows.CloseHandle(h)

	var exitCode uint32
	if err := windows.GetExitCodeProcess(h, &exitCode); err != nil {
		return 0, err
	}
	if exitCode != stillActiveExitCode {
		return 0, errors.New("process already exited")
	}

	var creation, exitT, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &creation, &exitT, &kernel, &user); err != nil {
		return 0, err
	}
	return creation.Nanoseconds(), nil
}

// CurrentLogonSessionID returns the current Windows logon session LUID (changes on logoff, reboot, and Fast Startup shutdown).
func CurrentLogonSessionID() string {
	var tok windows.Token
	if err := windows.OpenProcessToken(windows.CurrentProcess(), windows.TOKEN_QUERY, &tok); err != nil {
		return ""
	}
	defer tok.Close()

	type tokenStatistics struct {
		TokenID            windows.LUID
		AuthenticationID   windows.LUID
		ExpirationTime     int64
		TokenType          uint32
		ImpersonationLevel uint32
		DynamicCharged     uint32
		DynamicAvailable   uint32
		GroupCount         uint32
		PrivilegeCount     uint32
		ModifiedID         windows.LUID
	}
	var stats tokenStatistics
	var retLen uint32
	err := windows.GetTokenInformation(tok, windows.TokenStatistics, (*byte)(unsafe.Pointer(&stats)), uint32(unsafe.Sizeof(stats)), &retLen)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("win-luid-%x-%x", uint32(stats.AuthenticationID.HighPart), stats.AuthenticationID.LowPart)
}

// StopProcess terminates pid only if it still matches startedAtNS.
func StopProcess(pid int, startedAtNS int64) error {
	if !ProcessAlive(pid, startedAtNS) {
		return nil
	}
	h, err := windows.OpenProcess(windows.PROCESS_TERMINATE|windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return err
	}
	defer windows.CloseHandle(h)
	// Re-verify creation time on the opened handle to eliminate TOCTOU.
	if startedAtNS > 0 {
		var creation, exitT, kernel, user windows.Filetime
		if err := windows.GetProcessTimes(h, &creation, &exitT, &kernel, &user); err == nil {
			diff := creation.Nanoseconds() - startedAtNS
			if diff < 0 {
				diff = -diff
			}
			if diff > procStartToleranceNS {
				return nil
			}
		}
	}
	return windows.TerminateProcess(h, 0)
}

func walkAncestors(startPID, maxDepth int) []ProcInfo {
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return nil
	}
	defer windows.CloseHandle(snap)

	type entry struct {
		ppid int
		name string
	}
	procs := make(map[int]entry, 256)
	var pe windows.ProcessEntry32
	pe.Size = uint32(unsafe.Sizeof(pe))
	if err := windows.Process32First(snap, &pe); err != nil {
		return nil
	}
	for {
		procs[int(pe.ProcessID)] = entry{
			ppid: int(pe.ParentProcessID),
			name: windows.UTF16ToString(pe.ExeFile[:]),
		}
		if err := windows.Process32Next(snap, &pe); err != nil {
			break
		}
	}

	var out []ProcInfo
	visited := make(map[int]bool)
	cur := startPID
	if me, ok := procs[cur]; ok {
		cur = me.ppid
	} else {
		return nil
	}
	for i := 0; i < maxDepth && cur > 0 && !visited[cur]; i++ {
		visited[cur] = true
		e, ok := procs[cur]
		if !ok {
			break
		}
		st, _ := ProcessStartTimeNS(cur)
		info := ProcInfo{
			PID:         cur,
			PPID:        e.ppid,
			StartedAtNS: st,
			Name:        e.name,
		}
		base := strings.ToLower(strings.TrimSuffix(filepath.Base(e.name), ".exe"))
		if base == "node" || base == "bun" || base == "deno" {
			info.CmdLine = windowsProcessCmdLine(cur)
		}
		out = append(out, info)
		cur = e.ppid
	}
	return out
}

func windowsProcessCmdLine(pid int) string {
	cmd := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
		fmt.Sprintf("(Get-CimInstance Win32_Process -Filter 'ProcessId=%d').CommandLine", pid))
	b, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
