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

const (
	processCommandLineInformation = 60
	statusInfoLengthMismatch      = 0xC0000004
	statusBufferOverflow          = 0x80000005
	statusBufferTooSmall          = 0xC0000023
)

var (
	modNtdll                      = windows.NewLazySystemDLL("ntdll.dll")
	procNtQueryInformationProcess = modNtdll.NewProc("NtQueryInformationProcess")
)

type unicodeString struct {
	Length        uint16
	MaximumLength uint16
	Buffer        *uint16
}

func windowsProcessCmdLine(pid int) string {
	if s, ok := windowsProcessCmdLineNative(pid); ok {
		return s
	}
	cmd := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
		fmt.Sprintf("(Get-CimInstance Win32_Process -Filter 'ProcessId=%d').CommandLine", pid))
	b, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// windowsProcessCmdLineNative reads another process's command line in <0.1 ms via ntdll
// NtQueryInformationProcess(ProcessCommandLineInformation = 60, Windows 8.1+), needing only
// PROCESS_QUERY_LIMITED_INFORMATION (zero PowerShell/WMI spawn).
func windowsProcessCmdLineNative(pid int) (string, bool) {
	if pid <= 0 {
		return "", false
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return "", false
	}
	defer windows.CloseHandle(h)

	bufLen := uint32(4096)
	for attempt := 0; attempt < 3; attempt++ {
		buf := make([]byte, bufLen)
		var retLen uint32
		r1, _, _ := procNtQueryInformationProcess.Call(
			uintptr(h),
			uintptr(processCommandLineInformation),
			uintptr(unsafe.Pointer(&buf[0])),
			uintptr(len(buf)),
			uintptr(unsafe.Pointer(&retLen)),
		)
		status := uint32(r1)
		if status == 0 {
			if len(buf) < int(unsafe.Sizeof(unicodeString{})) {
				return "", false
			}
			us := (*unicodeString)(unsafe.Pointer(&buf[0]))
			if us.Length == 0 || us.Buffer == nil {
				return "", true
			}
			nChars := int(us.Length / 2)
			slice := unsafe.Slice(us.Buffer, nChars)
			return strings.TrimSpace(windows.UTF16ToString(slice)), true
		}
		if (status == statusInfoLengthMismatch || status == statusBufferOverflow || status == statusBufferTooSmall) && retLen > bufLen && retLen <= 1<<20 {
			bufLen = retLen + 64
			continue
		}
		return "", false
	}
	return "", false
}
