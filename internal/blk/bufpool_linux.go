//go:build linux

package blk

import (
	"fmt"
	"os"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/disk"
)

func pageAlign(size int) int {
	pageSize := os.Getpagesize()
	if pageSize <= 0 {
		pageSize = 4096
	}
	if size <= 0 {
		return pageSize
	}
	rem := size % pageSize
	if rem == 0 {
		return size
	}
	return size + (pageSize - rem)
}

type mmapBufferPool struct {
	mu         sync.Mutex
	mem        []byte
	queueDepth uint16
	slotSize   int
	closed     bool
}

func newMmapBufferPool(queueDepth uint16, maxIOBufBytes uint32) (*mmapBufferPool, error) {
	if queueDepth == 0 || maxIOBufBytes == 0 {
		return nil, disk.ErrInvalid
	}
	slotSize := pageAlign(int(maxIOBufBytes))
	totalBytes := int(queueDepth) * slotSize
	mem, err := unix.Mmap(-1, 0, totalBytes, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
	if err != nil {
		return nil, fmt.Errorf("mmap io buffer pool: %w", err)
	}
	return &mmapBufferPool{
		mem:        mem,
		queueDepth: queueDepth,
		slotSize:   slotSize,
	}, nil
}

func (p *mmapBufferPool) Slice(tag uint16, length uint32) []byte {
	if p == nil || tag >= p.queueDepth || int(length) > p.slotSize {
		return nil
	}
	start := int(tag) * p.slotSize
	return p.mem[start : start+int(length)]
}

func (p *mmapBufferPool) Addr(tag uint16) uint64 {
	if p == nil || tag >= p.queueDepth || len(p.mem) == 0 {
		return 0
	}
	start := int(tag) * p.slotSize
	return uint64(uintptr(unsafe.Pointer(&p.mem[start])))
}

func (p *mmapBufferPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	if len(p.mem) == 0 {
		return nil
	}
	err := unix.Munmap(p.mem)
	p.mem = nil
	return err
}
