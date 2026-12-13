//go:build windows

package sim

import (
	"os"

	"golang.org/x/sys/windows"
)

// EnableVTAndCheckTTY enables Windows Virtual Terminal processing on stdout (Part B.5).
// Returns true iff stdout is a console AND VT processing succeeded.
func EnableVTAndCheckTTY(f *os.File) bool {
	h := windows.Handle(f.Fd())
	var mode uint32
	if err := windows.GetConsoleMode(h, &mode); err != nil {
		return false
	}
	if err := windows.SetConsoleMode(h, mode|windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING); err != nil {
		return false
	}
	return true
}
