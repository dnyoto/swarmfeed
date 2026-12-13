//go:build !windows

package core

import (
	"os"
	"syscall"
)

// ShutdownSignals returns OS signals that terminate a sentinel on Unix (including SIGHUP for closed terminals).
func ShutdownSignals() []os.Signal {
	return []os.Signal{os.Interrupt, syscall.SIGTERM, syscall.SIGHUP}
}

// LaunchTermSignals returns termination signals for `_launch` (excludes os.Interrupt so Ctrl+C goes to the interactive CLI — X6).
func LaunchTermSignals() []os.Signal {
	return []os.Signal{syscall.SIGTERM, syscall.SIGHUP}
}
