//go:build !windows

package sim

import "syscall"

func currentProcessCPUSec() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	u := float64(ru.Utime.Sec) + float64(ru.Utime.Usec)*1e-6
	s := float64(ru.Stime.Sec) + float64(ru.Stime.Usec)*1e-6
	return u + s
}
