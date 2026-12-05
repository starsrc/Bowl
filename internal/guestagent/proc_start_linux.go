//go:build linux

package guestagent

import "syscall"

func ptySysProcAttr(realTTY bool) *syscall.SysProcAttr {
	if realTTY {
		return &syscall.SysProcAttr{
			Setsid:  true,
			Setctty: true,
			Ctty:    0,
		}
	}
	return &syscall.SysProcAttr{Setpgid: true}
}
