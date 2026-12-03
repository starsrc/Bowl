package vfs

import (
	"context"
	"errors"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/disk"
)

var (
	ErrAlreadyMounted = errors.New("vfs: mount point already mounted")
	ErrMountNotFound  = errors.New("vfs: mount not found")
	ErrUnmounted      = errors.New("vfs: mount unmounted")
	ErrFenced         = errors.New("vfs: mount fenced")
)

func diskErrToStatus(err error) fuse.Status {
	if err == nil {
		return fuse.OK
	}
	if errno, ok := errors.AsType[syscall.Errno](err); ok {
		return fuse.Status(errno)
	}
	switch {
	case errors.Is(err, disk.ErrNotFound):
		return fuse.ENOENT
	case errors.Is(err, disk.ErrExist):
		return fuse.Status(syscall.EEXIST)
	case errors.Is(err, disk.ErrNotDir):
		return fuse.Status(syscall.ENOTDIR)
	case errors.Is(err, disk.ErrIsDir):
		return fuse.Status(syscall.EISDIR)
	case errors.Is(err, disk.ErrNotEmpty):
		return fuse.Status(syscall.ENOTEMPTY)
	case errors.Is(err, disk.ErrPerm), errors.Is(err, disk.ErrDefaultBranch), errors.Is(err, disk.ErrSyncBoundDisk):
		return fuse.EPERM
	case errors.Is(err, disk.ErrNotSupported):
		return fuse.Status(syscall.EOPNOTSUPP)
	case errors.Is(err, disk.ErrNoData):
		return fuse.Status(syscall.ENODATA)
	case errors.Is(err, disk.ErrNoSpace), errors.Is(err, disk.ErrInodeExhausted):
		return fuse.Status(syscall.ENOSPC)
	case errors.Is(err, disk.ErrTooManyLinks):
		return fuse.Status(syscall.EMLINK)
	case errors.Is(err, disk.ErrTooManyOpenDisks):
		return fuse.Status(syscall.EMFILE)
	case errors.Is(err, disk.ErrFileTooLarge):
		return fuse.Status(syscall.EFBIG)
	case errors.Is(err, disk.ErrNameTooLong):
		return fuse.Status(syscall.ENAMETOOLONG)
	case errors.Is(err, disk.ErrStaleEpoch),
		errors.Is(err, disk.ErrDiskMounted),
		errors.Is(err, disk.ErrDiskInGC),
		errors.Is(err, disk.ErrDiskInSync),
		errors.Is(err, disk.ErrCommitInUse),
		errors.Is(err, ErrFenced),
		errors.Is(err, ErrUnmounted):
		return fuse.EBUSY
	case errors.Is(err, disk.ErrInvalid),
		errors.Is(err, disk.ErrInvalidKey),
		errors.Is(err, disk.ErrInvalidValue),
		errors.Is(err, disk.ErrQuotaShrinkBelowUsed):
		return fuse.EINVAL
	case errors.Is(err, disk.ErrClosed):
		return fuse.EIO
	case errors.Is(err, context.Canceled):
		return fuse.EINTR
	case errors.Is(err, context.DeadlineExceeded):
		return fuse.Status(syscall.ETIMEDOUT)
	default:
		return fuse.EIO
	}
}
