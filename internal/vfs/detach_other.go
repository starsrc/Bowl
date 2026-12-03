//go:build !linux

package vfs

import "syscall"

func lazyDetachMount(_ string) error {
	return syscall.ENOTSUP
}
