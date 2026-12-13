//go:build linux

package core

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
)

const linuxClockTicksPerSec = 100 // standard Linux USER_HZ

// ProcessStartTimeNS returns a monotonic process creation timestamp derived from /proc/<pid>/stat starttime ticks.
// Using raw ticks since boot (rather than adding wall-clock btime) keeps liveness immune to NTP/clock steps.
func ProcessStartTimeNS(pid int) (int64, error) {
	if pid <= 0 {
		return 0, errors.New("invalid pid")
	}
	_, _, ticks, err := readLinuxProcStat(pid)
	if err != nil {
		return 0, err
	}
	// Ensure > 0 even for PIDs started at tick 0 right after boot.
	return (ticks + 1) * (1e9 / linuxClockTicksPerSec), nil
}

// CurrentLogonSessionID returns a logon/boot session identifier on Linux.
func CurrentLogonSessionID() string {
	bootID := ""
	if b, err := os.ReadFile("/proc/sys/kernel/random/boot_id"); err == nil {
		bootID = strings.TrimSpace(string(b))
	}
	sessID := ""
	if b, err := os.ReadFile("/proc/self/sessionid"); err == nil {
		s := strings.TrimSpace(string(b))
		if s != "" && s != "4294967295" {
			sessID = s
		}
	}
	if bootID == "" && sessID == "" {
		return ""
	}
	return fmt.Sprintf("linux-%s-%s", bootID, sessID)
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
	_, cur, _, err := readLinuxProcStat(startPID)
	if err != nil {
		return nil
	}
	for i := 0; i < maxDepth && cur > 1 && !visited[cur]; i++ {
		visited[cur] = true
		name, ppid, _, err := readLinuxProcStat(cur)
		if err != nil {
			break
		}
		st, _ := ProcessStartTimeNS(cur)
		cmdLine := ""
		if b, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", cur)); err == nil {
			cmdLine = strings.TrimSpace(string(bytes.ReplaceAll(b, []byte{0}, []byte{' '})))
		}
		out = append(out, ProcInfo{
			PID:         cur,
			PPID:        ppid,
			StartedAtNS: st,
			Name:        name,
			CmdLine:     cmdLine,
		})
		cur = ppid
	}
	return out
}

func readLinuxProcStat(pid int) (name string, ppid int, startTicks int64, err error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", 0, 0, err
	}
	s := string(b)
	lp := strings.IndexByte(s, '(')
	rp := strings.LastIndexByte(s, ')')
	if lp < 0 || rp <= lp || rp+2 >= len(s) {
		return "", 0, 0, errors.New("malformed proc stat")
	}
	name = s[lp+1 : rp]
	fields := strings.Fields(s[rp+2:])
	// fields[0]=state, [1]=ppid, ..., [19]=starttime (field 22 overall).
	if len(fields) < 20 {
		return "", 0, 0, errors.New("short proc stat")
	}
	if fields[0] == "Z" {
		return "", 0, 0, errors.New("zombie process")
	}
	ppid, err = strconv.Atoi(fields[1])
	if err != nil {
		return "", 0, 0, err
	}
	startTicks, err = strconv.ParseInt(fields[19], 10, 64)
	if err != nil {
		return "", 0, 0, err
	}
	return name, ppid, startTicks, nil
}
