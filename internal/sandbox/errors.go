package sandbox

import (
	"errors"
	"fmt"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
)

var (
	ErrNilContext         = errors.New("sandbox: nil context")
	ErrInvalidInput       = errors.New("sandbox: invalid input")
	ErrNotFound           = errors.New("sandbox: not found")
	ErrAlreadyExists      = errors.New("sandbox: already exists")
	ErrClosed             = errors.New("sandbox: manager closed")
	ErrNotRunning         = errors.New("sandbox: not running")
	ErrVolumeKindMismatch = errors.New("sandbox: volume kind must be rootfs")
	ErrReadOnly           = errors.New("sandbox: read-only sandbox cannot commit")
	ErrPortNotExposed     = errors.New("sandbox: port not exposed")
	ErrIngressHandshake   = errors.New("sandbox: ingress handshake failed")
	ErrUnsupported        = errors.New("sandbox: unsupported operation")
	ErrUpstream           = errors.New("sandbox: runtime error")
)

func wrapSubpackageErr(op string, err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, vmm.ErrVMStopped):
		if errors.Is(err, ErrNotRunning) {
			return err
		}
		return fmt.Errorf("%w: %s: %w", ErrNotRunning, op, err)
	case errors.Is(err, vhostblk.ErrUnsupported),
		errors.Is(err, agentproto.ErrUnsupported):
		if errors.Is(err, ErrUnsupported) {
			return err
		}
		return fmt.Errorf("%w: %s: %w", ErrUnsupported, op, err)
	case errors.Is(err, vmm.ErrAPIFailed),
		errors.Is(err, vmm.ErrHandshakeFailed):
		if errors.Is(err, ErrUpstream) {
			return err
		}
		return fmt.Errorf("%w: %s: %w", ErrUpstream, op, err)
	case errors.Is(err, ingress.ErrInvalidInput),
		errors.Is(err, ingress.ErrForbiddenPort),
		errors.Is(err, vmm.ErrInvalidConfig),
		errors.Is(err, vhostblk.ErrInvalidArgument),
		errors.Is(err, agentproto.ErrInvalidRequest),
		errors.Is(err, agentproto.ErrFrameTooLarge):
		if errors.Is(err, ErrInvalidInput) {
			return err
		}
		return fmt.Errorf("%w: %s: %w", ErrInvalidInput, op, err)
	default:
		return err
	}
}
