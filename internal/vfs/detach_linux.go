//go:build linux

package vfs

import (
	"errors"
	"fmt"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func pinnedMountTarget(_ string, fd uintptr) string {
	return fmt.Sprintf("/proc/self/fd/%d", fd)
}

func unmountMount(mountPoint string) error {
	var err error
	delay := time.Duration(0)
	for range 5 {
		err = unix.Unmount(mountPoint, 0)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EBUSY) {
			return err
		}
		delay = 2*delay + 5*time.Millisecond
		time.Sleep(delay)
	}
	return err
}

func lazyDetachMount(mountPoint string) error {
	return unix.Unmount(mountPoint, unix.MNT_DETACH)
}
