package vhostblk

import (
	"errors"
	"io"
)

var (
	ErrInvalidArgument = errors.New("vhostblk: invalid argument")
	ErrUnsupported     = errors.New("vhostblk: unsupported operation")
	ErrProtocol        = errors.New("vhostblk: protocol error")
	ErrInvalidMemory   = errors.New("vhostblk: invalid guest memory address")
)

type BlockBackend interface {
	io.ReaderAt
	io.WriterAt
	Flush() error
	Discard(off, length int64) error
	Size() int64
	BlockSize() uint32
	ReadOnly() bool
	ID() string
}

type Server interface {
	io.Closer
	SocketPath() string
}

func closeFDs(fds []int) {
	for _, fd := range fds {
		closeFD(fd)
	}
}
