//go:build windows

package main

import (
	"os/exec"
	"syscall"
)

const (
	winDetachedProcess        = 0x00000008
	winCreateNewConsole       = 0x00000010
	winCreateNewProcessGroup  = 0x00000200
)

func configureDetachedCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: winDetachedProcess | winCreateNewProcessGroup,
	}
}

func configureNewConsoleCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: winCreateNewConsole,
	}
}
