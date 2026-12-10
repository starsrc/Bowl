//go:build linux

package vfs

import (
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"
)

const (
	fuseWriteCache       uint32 = fuse.WRITE_CACHE
	fuseWriteKillSUIDGID uint32 = fuse.WRITE_KILL_SUIDGID
	fuseOpenKillSUIDGID  uint32 = fuse.OPEN_KILL_SUIDGID
	openFlagDirect       uint32 = syscall.O_DIRECT
	capHandleKillPrivV2  uint64 = fuse.CAP_HANDLE_KILLPRIV_V2
)

func platformExtraCapabilities(readOnly, disableWriteback bool) uint64 {
	if readOnly {
		return fuse.CAP_IOCTL_DIR | fuse.CAP_DIRECT_IO_ALLOW_MMAP | fuse.CAP_READDIRPLUS_AUTO
	}
	caps := uint64(fuse.CAP_HANDLE_KILLPRIV_V2 |
		fuse.CAP_ATOMIC_O_TRUNC |
		fuse.CAP_IOCTL_DIR |
		fuse.CAP_DIRECT_IO_ALLOW_MMAP |
		fuse.CAP_READDIRPLUS_AUTO)
	if !disableWriteback {
		caps |= fuse.CAP_WRITEBACK_CACHE
	}
	return caps
}

func platformDisabledCapabilities(readOnly, disableWriteback bool) uint64 {
	if readOnly {
		return fuse.CAP_WRITEBACK_CACHE | fuse.CAP_PASSTHROUGH
	}
	if disableWriteback {
		return fuse.CAP_WRITEBACK_CACHE | fuse.CAP_PASSTHROUGH | fuse.CAP_AUTO_INVAL_DATA
	}
	return fuse.CAP_PASSTHROUGH | fuse.CAP_AUTO_INVAL_DATA
}

func kernelSupportsKillPrivV2(settings *fuse.InitIn) bool {
	return settings != nil && settings.Flags64()&fuse.CAP_HANDLE_KILLPRIV_V2 != 0
}
