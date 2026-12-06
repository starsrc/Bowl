//go:build !linux

package guestagent

import "syscall"

func workloadSysProcAttr(_ bool, _ int) *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}
