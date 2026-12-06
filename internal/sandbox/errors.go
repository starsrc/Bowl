package sandbox

import (
	"errors"
	"fmt"

	"github.com/starsrc/bowl/internal/computestore"
)

var (
	ErrInvalidOptions             = errors.New("sandbox: invalid manager options")
	ErrInvalidRequest             = errors.New("sandbox: invalid request")
	ErrNotFound                   = errors.New("sandbox: not found")
	ErrAlreadyExists              = errors.New("sandbox: already active")
	ErrNotRunning                 = errors.New("sandbox: not running")
	ErrHibernated                 = errors.New("sandbox: hibernated")
	ErrManagerClosed              = errors.New("sandbox: manager is closed")
	ErrProcWaitLimitReached       = errors.New("sandbox: concurrent proc wait limit reached")
	ErrSnapshotNotFound           = errors.New("sandbox: snapshot not found")
	ErrSnapshotBlocked            = errors.New("sandbox: snapshot deletion blocked")
	ErrRewindRestartRequired      = errors.New("sandbox: rewind requires vm restart")
	ErrThawFailed                 = errors.New("sandbox: guest thaw failed")
	ErrNetworkDisabled            = errors.New("sandbox: network is disabled")
	ErrNetworkUnavailable         = errors.New("sandbox: network is unavailable")
	ErrInvalidNetworkMode         = errors.New("sandbox: invalid network mode")
	ErrNetworkModeToggleForbidden = errors.New("sandbox: cannot toggle network mode between none and egress")
	ErrSecretVaultUnavailable     = errors.New("sandbox: secret vault is not configured")
	ErrSecretNotFound             = errors.New("sandbox: secret not found")
	ErrApprovalNotFound           = errors.New("sandbox: hitl approval not found")
	ErrApprovalAlreadyResolved    = errors.New("sandbox: hitl approval already resolved")
	ErrPreviewNotFound            = errors.New("sandbox: preview route not found")
	ErrPreviewDisabled            = errors.New("sandbox: preview is not configured")
	ErrSandboxNotRunning          = ErrNotRunning
	ErrInstanceUIDMismatch        = errors.New("sandbox: sandbox instance uid mismatch")
)

type SnapshotBlockedError = computestore.SnapshotBlockedError

type RewindRestartRequiredError struct {
	SandboxID       string
	Reason          string
	ConflictingInos []uint64
}

func (e *RewindRestartRequiredError) Error() string {
	if e == nil {
		return ErrRewindRestartRequired.Error()
	}
	if len(e.ConflictingInos) > 0 {
		return fmt.Sprintf("%s: sandbox %s (%s, %d conflicting inodes)", ErrRewindRestartRequired.Error(), e.SandboxID, e.Reason, len(e.ConflictingInos))
	}
	return fmt.Sprintf("%s: sandbox %s (%s)", ErrRewindRestartRequired.Error(), e.SandboxID, e.Reason)
}

func (e *RewindRestartRequiredError) Unwrap() error {
	return ErrRewindRestartRequired
}
