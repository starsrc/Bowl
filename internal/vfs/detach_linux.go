//go:build linux

package vfs

import (
	"errors"
	"fmt"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const goFusePollHackName = ".go-fuse-epoll-hack"

func pinnedMountTarget(_ string, fd uintptr) string {
	return fmt.Sprintf("/proc/self/fd/%d", fd)
}

func waitPinnedMount(mountPoint string) error {
	fd, err := unix.Open(filepath.Join(mountPoint, goFusePollHackName), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	pollData := []unix.PollFd{{
		Fd:     int32(fd),
		Events: unix.POLLIN | unix.POLLPRI | unix.POLLOUT,
	}}
	_, _ = unix.Poll(pollData, 0)
	_ = unix.Close(fd)
	return nil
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
