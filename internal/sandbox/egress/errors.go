package egress

import "errors"

var (
	ErrNilContext       = errors.New("egress: nil context")
	ErrInvalidInput     = errors.New("egress: invalid input")
	ErrNotFound         = errors.New("egress: not found")
	ErrAlreadyExists    = errors.New("egress: already exists")
	ErrPolicyDenied     = errors.New("egress: policy denied")
	ErrPrivateIPBlocked = errors.New("egress: private IP blocked")
	ErrInvalidMasterKey = errors.New("egress: invalid master key")
	ErrDecryptFailed    = errors.New("egress: decrypt secret failed")
	ErrAlreadyAttached  = errors.New("egress: sandbox already attached")
	ErrNotAttached      = errors.New("egress: sandbox not attached")
	ErrUnsupported      = errors.New("egress: unsupported on this platform")
	ErrClosed           = errors.New("egress: manager closed")
)
