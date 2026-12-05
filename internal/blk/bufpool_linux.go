//go:build linux

package blk

import (
	"fmt"

	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/disk"
)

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
	pool, err := newBufferPoolWithBacking(queueDepth, slotSize, mem, unix.Munmap)
	if err != nil {
		_ = unix.Munmap(mem)
		return nil, err
	}
	return pool, nil
}
