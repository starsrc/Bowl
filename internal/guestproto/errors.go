package guestproto

import (
	"errors"
	"fmt"
)

var (
	ErrUnprivilegedPort     = errors.New("guestproto: vsock port must be privileged (1..1023)")
	ErrFrameTooLarge        = errors.New("guestproto: frame exceeds max size")
	ErrInvalidFrame         = errors.New("guestproto: invalid frame")
	ErrUnsupportedVersion   = errors.New("guestproto: unsupported protocol version")
	ErrHandshakeFailed      = errors.New("guestproto: hybrid vsock handshake failed")
	ErrWindowExceeded       = errors.New("guestproto: stream flow-control window exceeded")
	ErrStreamClosed         = errors.New("guestproto: stream closed")
	ErrStreamReset          = errors.New("guestproto: stream reset")
	ErrClosed               = errors.New("guestproto: connection closed")
	ErrMethodNotFound       = errors.New("guestproto: method not found")
	ErrControlQueueFull     = errors.New("guestproto: control request queue full")
	ErrProcWaitLimitReached = errors.New("guestproto: concurrent proc wait limit reached")
	ErrInvalidPreviewPort   = errors.New("guestproto: preview port must be between 1 and 65535")
)

type RPCError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}
