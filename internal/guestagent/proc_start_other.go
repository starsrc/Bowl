//go:build !linux

package guestagent

import "syscall"

func ptySysProcAttr(_ bool) *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}
