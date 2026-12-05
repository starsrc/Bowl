//go:build !linux

package vfs

import "syscall"

func pinnedMountTarget(mountPoint string, _ uintptr) string {
	return mountPoint
}

func unmountMount(_ string) error {
	return syscall.ENOTSUP
}

func lazyDetachMount(_ string) error {
	return syscall.ENOTSUP
}
