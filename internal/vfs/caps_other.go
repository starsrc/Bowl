//go:build !linux

package vfs

import "github.com/hanwen/go-fuse/v2/fuse"

const (
	fuseWriteCache       uint32 = 1 << 0
	fuseWriteKillSUIDGID uint32 = 1 << 2
	fuseOpenKillSUIDGID  uint32 = 1 << 0
	openFlagDirect       uint32 = 0
	capHandleKillPrivV2  uint64 = 1 << 28
)

func platformExtraCapabilities(readOnly, disableWriteback bool) uint64 {
	if readOnly {
		return fuse.CAP_IOCTL_DIR | fuse.CAP_DIRECT_IO_ALLOW_MMAP
	}
	caps := uint64(fuse.CAP_ATOMIC_O_TRUNC |
		fuse.CAP_IOCTL_DIR |
		fuse.CAP_DIRECT_IO_ALLOW_MMAP)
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
	return settings != nil && settings.Flags64()&capHandleKillPrivV2 != 0
}
