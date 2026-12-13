//go:build windows

package sim

import "golang.org/x/sys/windows"

// currentProcessCPUSec returns cumulative user+kernel CPU seconds of the current process (Windows GetProcessTimes).
func currentProcessCPUSec() float64 {
	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(windows.CurrentProcess(), &creation, &exit, &kernel, &user); err != nil {
		return 0
	}
	k := uint64(kernel.HighDateTime)<<32 | uint64(kernel.LowDateTime)
	u := uint64(user.HighDateTime)<<32 | uint64(user.LowDateTime)
	// FILETIME units are 100 nanoseconds.
	return float64(k+u) * 1e-7
}
