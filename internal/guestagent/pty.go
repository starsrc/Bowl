package guestagent

import (
	"io"
	"os"
	"sync"
)

const (
	DefaultScrollbackBytes = 64 * 1024
	MaxScrollbackBytes     = 1024 * 1024
)

type PTYPair interface {
	Master() io.ReadWriteCloser
	SlaveFile() *os.File
	Resize(cols, rows uint16) error
	CloseSlave() error
}

type splitSlavePTYPair interface {
	SlaveStdout() *os.File
}

type PTYBackend interface {
	Open(cols, rows uint16) (PTYPair, error)
}

type RingBuffer struct {
	mu   sync.Mutex
	max  int
	data []byte
}

func NewRingBuffer(maxBytes int) *RingBuffer {
	if maxBytes <= 0 {
		maxBytes = DefaultScrollbackBytes
	}
	if maxBytes > MaxScrollbackBytes {
		maxBytes = MaxScrollbackBytes
	}
	return &RingBuffer{
		max:  maxBytes,
		data: make([]byte, 0, min(maxBytes, 4096)),
	}
}

func (r *RingBuffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(p) >= r.max {
		r.data = append(r.data[:0], p[len(p)-r.max:]...)
		return len(p), nil
	}
	overflow := len(r.data) + len(p) - r.max
	if overflow > 0 {
		copy(r.data, r.data[overflow:])
		r.data = r.data[:len(r.data)-overflow]
	}
	r.data = append(r.data, p...)
	return len(p), nil
}

func (r *RingBuffer) Bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]byte, len(r.data))
	copy(out, r.data)
	return out
}

func (r *RingBuffer) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.data)
}
