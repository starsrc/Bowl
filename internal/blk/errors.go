package blk

import (
	"context"
	"errors"

	"github.com/starsrc/bowl/internal/disk"
)

const (
	linuxEPERM      int32 = 1
	linuxENOENT     int32 = 2
	linuxEINTR      int32 = 4
	linuxEIO        int32 = 5
	linuxEBUSY      int32 = 16
	linuxENODEV     int32 = 19
	linuxEINVAL     int32 = 22
	linuxENOSPC     int32 = 28
	linuxEROFS      int32 = 30
	linuxEOPNOTSUPP int32 = 95
	linuxETIMEDOUT  int32 = 110
)

var (
	ErrReadOnly            = errors.New("blk: device is read-only")
	ErrFenced              = errors.New("blk: device fenced")
	ErrDetached            = errors.New("blk: device detached")
	ErrDeviceNotFound      = errors.New("blk: device not found")
	ErrUblkUnavailable     = errors.New("blk: /dev/ublk-control unavailable; ensure ublk_drv kernel module is loaded")
	ErrUnsupportedPlatform = errors.New("blk: ublk driver is only supported on Linux")
)

func isFatalLeaseError(err error) bool {
	return errors.Is(err, disk.ErrStaleEpoch) ||
		errors.Is(err, disk.ErrNotFound) ||
		errors.Is(err, disk.ErrClosed)
}

func errorToBlkErrno(err error) int32 {
	if err == nil {
		return 0
	}
	switch {
	case errors.Is(err, ErrReadOnly):
		return -linuxEROFS
	case errors.Is(err, ErrFenced),
		errors.Is(err, ErrDetached),
		errors.Is(err, disk.ErrStaleEpoch),
		errors.Is(err, disk.ErrClosed),
		errors.Is(err, disk.ErrNotFound):
		return -linuxEIO
	case errors.Is(err, disk.ErrNoSpace):
		return -linuxENOSPC
	case errors.Is(err, disk.ErrInvalid),
		errors.Is(err, disk.ErrInvalidKey),
		errors.Is(err, disk.ErrInvalidValue):
		return -linuxEINVAL
	case errors.Is(err, disk.ErrNotSupported),
		errors.Is(err, disk.ErrDiskKindMismatch):
		return -linuxEOPNOTSUPP
	case errors.Is(err, disk.ErrPerm):
		return -linuxEPERM
	case errors.Is(err, disk.ErrDiskInGC),
		errors.Is(err, disk.ErrDiskInSync),
		errors.Is(err, disk.ErrDiskMounted):
		return -linuxEBUSY
	case errors.Is(err, context.Canceled):
		return -linuxEINTR
	case errors.Is(err, context.DeadlineExceeded):
		return -linuxETIMEDOUT
	default:
		return -linuxEIO
	}
}
