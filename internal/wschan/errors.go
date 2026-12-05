package wschan

import "errors"

var (
	ErrInvalidAddr       = errors.New("wschan: invalid address")
	ErrInsecureTCPDenied = errors.New("wschan: non-loopback plaintext tcp requires tls or explicit AllowInsecureTCP")
	ErrTLSRequired       = errors.New("wschan: tls config required")
	ErrVsockUnsupported  = errors.New("wschan: vsock transport is only supported on linux")
	ErrAuthFailed        = errors.New("wschan: authentication failed")
	ErrAuthExpired       = errors.New("wschan: capability token expired")
	ErrTokenReplayed     = errors.New("wschan: capability token already used")
	ErrPeerMismatch      = errors.New("wschan: peer identity mismatch")
	ErrAuthDenied        = errors.New("wschan: operation denied by grant")
	ErrForceDenied       = errors.New("wschan: force preemption not authorized by grant")
	ErrProtocol          = errors.New("wschan: protocol error")
	ErrFrameTooLarge     = errors.New("wschan: frame payload exceeds limit")
	ErrNotMounted        = errors.New("wschan: session not mounted")
	ErrAlreadyMounted    = errors.New("wschan: session already mounted")
	ErrSessionClosed     = errors.New("wschan: session closed")
	ErrServerClosed      = errors.New("wschan: server closed")
)
