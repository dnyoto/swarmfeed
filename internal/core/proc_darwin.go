//go:build darwin

package core

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// ProcessStartTimeNS returns the macOS process start timestamp in Unix nanoseconds via sysctl kern.proc.pid.
func ProcessStartTimeNS(pid int) (int64, error) {
	if pid <= 0 {
		return 0, errors.New("invalid pid")
	}
	kp, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return 0, err
	}
	// SZOMB == 5 on Darwin.
	if kp.Proc.P_stat == 5 {
		return 0, errors.New("zombie process")
	}
	tv := kp.Proc.P_starttime
	return int64(tv.Sec)*1e9 + int64(tv.Usec)*1e3, nil
}

// CurrentLogonSessionID combines macOS kern.boottime and SECURITYSESSIONID.
func CurrentLogonSessionID() string {
	bt := ""
	if tv, err := unix.SysctlTimeval("kern.boottime"); err == nil {
		bt = fmt.Sprintf("%d.%d", tv.Sec, tv.Usec)
	}
	sec := strings.TrimSpace(os.Getenv("SECURITYSESSIONID"))
	if bt == "" && sec == "" {
		return ""
	}
	if sec == "" {
		return "darwin-" + bt
	}
	if bt == "" {
		return "darwin-" + sec
	}
	return fmt.Sprintf("darwin-%s-%s", bt, sec)
}

// StopProcess sends SIGTERM to pid only if it still matches startedAtNS.
func StopProcess(pid int, startedAtNS int64) error {
	if !ProcessAlive(pid, startedAtNS) {
		return nil
	}
	return syscall.Kill(pid, syscall.SIGTERM)
}

func walkAncestors(startPID, maxDepth int) []ProcInfo {
	var out []ProcInfo
	visited := make(map[int]bool)
	kp, err := unix.SysctlKinfoProc("kern.proc.pid", startPID)
	if err != nil {
		return nil
	}
	cur := int(kp.Eproc.Ppid)
	for i := 0; i < maxDepth && cur > 1 && !visited[cur]; i++ {
		visited[cur] = true
		p, err := unix.SysctlKinfoProc("kern.proc.pid", cur)
		if err != nil {
			break
		}
		name := unix.ByteSliceToString(p.Proc.P_comm[:])
		st := int64(p.Proc.P_starttime.Sec)*1e9 + int64(p.Proc.P_starttime.Usec)*1e3
		info := ProcInfo{
			PID:         cur,
			PPID:        int(p.Eproc.Ppid),
			StartedAtNS: st,
			Name:        name,
		}
		base := strings.ToLower(name)
		if base == "node" || base == "bun" || base == "deno" {
			info.CmdLine = darwinProcessCmdLine(cur)
		}
		out = append(out, info)
		cur = int(p.Eproc.Ppid)
	}
	return out
}

func darwinProcessCmdLine(pid int) string {
	b, err := exec.Command("ps", "-o", "args=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
