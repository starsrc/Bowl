//go:build linux

package vfs

import "golang.org/x/sys/unix"

func lazyDetachMount(mountPoint string) error {
	return unix.Unmount(mountPoint, unix.MNT_DETACH)
}
