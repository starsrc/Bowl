package vfs

import (
	"context"
	"errors"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/fsmodel"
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
	case errors.Is(err, fsmodel.ErrNotFound):
		return fuse.ENOENT
	case errors.Is(err, fsmodel.ErrExist):
		return fuse.Status(syscall.EEXIST)
	case errors.Is(err, fsmodel.ErrNotDir):
		return fuse.Status(syscall.ENOTDIR)
	case errors.Is(err, fsmodel.ErrIsDir):
		return fuse.Status(syscall.EISDIR)
	case errors.Is(err, fsmodel.ErrNotEmpty):
		return fuse.Status(syscall.ENOTEMPTY)
	case errors.Is(err, fsmodel.ErrPerm), errors.Is(err, fsmodel.ErrDefaultBranch), errors.Is(err, fsmodel.ErrSyncBoundDisk):
		return fuse.EPERM
	case errors.Is(err, fsmodel.ErrNotSupported):
		return fuse.Status(syscall.EOPNOTSUPP)
	case errors.Is(err, fsmodel.ErrNoData):
		return fuse.Status(syscall.ENODATA)
	case errors.Is(err, fsmodel.ErrNoSpace), errors.Is(err, fsmodel.ErrInodeExhausted):
		return fuse.Status(syscall.ENOSPC)
	case errors.Is(err, fsmodel.ErrTooManyLinks):
		return fuse.Status(syscall.EMLINK)
	case errors.Is(err, fsmodel.ErrTooManyOpenDisks):
		return fuse.Status(syscall.EMFILE)
	case errors.Is(err, fsmodel.ErrFileTooLarge):
		return fuse.Status(syscall.EFBIG)
	case errors.Is(err, fsmodel.ErrNameTooLong):
		return fuse.Status(syscall.ENAMETOOLONG)
	case errors.Is(err, fsmodel.ErrStaleEpoch),
		errors.Is(err, fsmodel.ErrDiskMounted),
		errors.Is(err, fsmodel.ErrDiskInGC),
		errors.Is(err, fsmodel.ErrDiskInSync),
		errors.Is(err, fsmodel.ErrCommitInUse),
		errors.Is(err, ErrFenced),
		errors.Is(err, ErrUnmounted):
		return fuse.EBUSY
	case errors.Is(err, fsmodel.ErrInvalid),
		errors.Is(err, fsmodel.ErrInvalidKey),
		errors.Is(err, fsmodel.ErrInvalidValue),
		errors.Is(err, fsmodel.ErrQuotaShrinkBelowUsed):
		return fuse.EINVAL
	case errors.Is(err, fsmodel.ErrClosed):
		return fuse.EIO
	case errors.Is(err, context.Canceled):
		return fuse.EINTR
	case errors.Is(err, context.DeadlineExceeded):
		return fuse.Status(syscall.ETIMEDOUT)
	default:
		return fuse.EIO
	}
}
