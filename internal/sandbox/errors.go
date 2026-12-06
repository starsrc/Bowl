package sandbox

import "errors"

var (
	ErrInvalidOptions       = errors.New("sandbox: invalid manager options")
	ErrInvalidRequest       = errors.New("sandbox: invalid request")
	ErrNotFound             = errors.New("sandbox: not found")
	ErrAlreadyExists        = errors.New("sandbox: already active")
	ErrNotRunning           = errors.New("sandbox: not running")
	ErrManagerClosed        = errors.New("sandbox: manager is closed")
	ErrProcWaitLimitReached = errors.New("sandbox: concurrent proc wait limit reached")
)
