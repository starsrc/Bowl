package uffd

import (
	"fmt"
	"os"
)

const (
	DefaultPageSize           uint64      = 4096
	DefaultPerVMREAPMaxBytes  uint64      = 64 << 20
	DefaultGlobalREAPMaxBytes uint64      = 256 << 20
	DefaultSocketMode         os.FileMode = 0o600
	DefaultSnapshotFileMode   os.FileMode = 0o600
	DefaultMaxHandshakeBytes              = 1 << 20
	maxPageSizeBytes          uint64      = 1 << 30
)

type Op uint8

const (
	OpUnspecified Op = iota
	OpCopy
	OpZeroPage
	OpMove
	OpContinue
	OpWriteProtect
)

func (o Op) String() string {
	switch o {
	case OpCopy:
		return "UFFDIO_COPY"
	case OpZeroPage:
		return "UFFDIO_ZEROPAGE"
	case OpMove:
		return "UFFDIO_MOVE"
	case OpContinue:
		return "UFFDIO_CONTINUE"
	case OpWriteProtect:
		return "UFFDIO_WRITEPROTECT"
	default:
		return "UFFDIO_UNSPECIFIED"
	}
}

func ValidateOp(op Op) error {
	switch op {
	case OpCopy, OpZeroPage, OpMove:
		return nil
	case OpContinue:
		return ErrForbiddenUFFDContinue
	case OpWriteProtect:
		return ErrForbiddenUFFDWriteProtect
	default:
		return fmt.Errorf("%w: unsupported uffd op %d", ErrInvalidConfig, op)
	}
}

type PeerCredentials struct {
	UID uint32
	GID uint32
	PID int32
}

type PeerPolicy struct {
	UID uint32
	GID uint32
	PID int32
}

func (p PeerPolicy) ValidatePeer(creds PeerCredentials) error {
	if creds.UID != p.UID || creds.GID != p.GID {
		return fmt.Errorf(
			"%w: peer uid=%d gid=%d pid=%d does not match expected uid=%d gid=%d",
			ErrPeerAuthFailed,
			creds.UID,
			creds.GID,
			creds.PID,
			p.UID,
			p.GID,
		)
	}
	if p.PID > 0 && creds.PID != p.PID {
		return fmt.Errorf(
			"%w: peer pid=%d does not match expected pid=%d",
			ErrPeerAuthFailed,
			creds.PID,
			p.PID,
		)
	}
	return nil
}

type FileOwner struct {
	UID uint32
	GID uint32
}

type FileSecurityPolicy struct {
	RequireMode0600 bool
	ExpectedOwner   *FileOwner
}

func StrictHostSnapshotPolicy() FileSecurityPolicy {
	return FileSecurityPolicy{
		RequireMode0600: true,
		ExpectedOwner:   &FileOwner{UID: 0, GID: 0},
	}
}

func isValidPageSize(pageSize uint64) bool {
	if pageSize < DefaultPageSize || pageSize > maxPageSizeBytes {
		return false
	}
	return pageSize&(pageSize-1) == 0
}
