//go:build !linux

package envd

import (
	"os"
	"os/exec"
	"syscall"
)

func openPTY(_, _ uint32) (*os.File, *os.File, error) {
	return nil, nil, newConnectError(CodeUnimplemented, "pty is only supported on linux")
}

func resizePTY(_ *os.File, _, _ uint32) error {
	return newConnectError(CodeUnimplemented, "pty is only supported on linux")
}

func configureProcessAttrs(cmd *exec.Cmd, _ bool) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

func applyUserCredential(_ *exec.Cmd, _ string) error {
	return nil
}

func chownPathBestEffort(_, _ string) {}
