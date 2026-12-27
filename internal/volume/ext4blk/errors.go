package ext4blk

import "errors"

var (
	ErrNilContext    = errors.New("ext4blk: nil context")
	ErrInvalidInput  = errors.New("ext4blk: invalid input")
	ErrClosed        = errors.New("ext4blk: closed")
	ErrReadOnly      = errors.New("ext4blk: device is read-only")
	ErrOutOfRange    = errors.New("ext4blk: offset out of range")
	ErrInvalidFormat = errors.New("ext4blk: invalid ext4 format")
	ErrQuotaExceeded = errors.New("ext4blk: quota exceeded")
)
