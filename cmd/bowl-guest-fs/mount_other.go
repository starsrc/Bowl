//go:build !linux

package main

import (
	"errors"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"
)

var errUnsupportedOS = errors.New("bowl-guest-fs: linux FUSE mounting is only supported on linux")

func defaultMountServerFactory(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
	return nil, errUnsupportedOS
}

func lazyDetachMount(_ string) error {
	return syscall.ENOTSUP
}

func isMountPointActive(_ string) (bool, error) {
	return true, nil
}
