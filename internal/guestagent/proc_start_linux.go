//go:build linux

package guestagent

import "syscall"

func workloadSysProcAttr(realTTY bool, cgroupFD int) *syscall.SysProcAttr {
	var attr *syscall.SysProcAttr
	if realTTY {
		attr = &syscall.SysProcAttr{
			Setsid:  true,
			Setctty: true,
			Ctty:    0,
		}
	} else {
		attr = &syscall.SysProcAttr{Setpgid: true}
	}
	if cgroupFD >= 0 {
		attr.UseCgroupFD = true
		attr.CgroupFD = cgroupFD
	}
	return attr
}
