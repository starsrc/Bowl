package uffd

import "errors"

var (
	ErrUnsupportedPlatform       = errors.New("uffd: unsupported platform (linux required)")
	ErrForbiddenUFFDContinue     = errors.New("uffd: UFFDIO_CONTINUE is explicitly forbidden")
	ErrForbiddenUFFDWriteProtect = errors.New("uffd: UFFDIO_WRITEPROTECT is explicitly forbidden")
	ErrInvalidConfig             = errors.New("uffd: invalid pager configuration")
	ErrInvalidRegion             = errors.New("uffd: invalid memory region")
	ErrPeerAuthFailed            = errors.New("uffd: peer credential authentication failed")
	ErrHandshakeFailed           = errors.New("uffd: handshake failed")
	ErrFaultOutOfBounds          = errors.New("uffd: fault address out of registered region bounds")
	ErrUnalignedFault            = errors.New("uffd: fault address is not page-aligned")
	ErrInvalidREAPFile           = errors.New("uffd: invalid reap file")
	ErrMoveUnsupported           = errors.New("uffd: UFFDIO_MOVE unsupported by kernel")
	ErrPageAlreadyMapped         = errors.New("uffd: page already mapped")
	ErrInvalidSnapshotFile       = errors.New("uffd: invalid snapshot backing file")
	ErrPagerClosed               = errors.New("uffd: pager closed")
	ErrBudgetExhausted           = errors.New("uffd: reap prefetch memory budget exhausted")
)
