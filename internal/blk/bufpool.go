package blk

import (
	"context"
	"os"
	"sync"
	"unsafe"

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
	unmap      func([]byte) error
	closed     bool
}

func newBufferPoolWithBacking(queueDepth uint16, slotSize int, mem []byte, unmap func([]byte) error) (*mmapBufferPool, error) {
	if queueDepth == 0 || slotSize <= 0 || len(mem) < int(queueDepth)*slotSize {
		return nil, disk.ErrInvalid
	}
	return &mmapBufferPool{
		mem:        mem[:int(queueDepth)*slotSize],
		queueDepth: queueDepth,
		slotSize:   slotSize,
		unmap:      unmap,
	}, nil
}

func (p *mmapBufferPool) Slice(tag uint16, length uint32) []byte {
	if p == nil || tag >= p.queueDepth || int(length) > p.slotSize || len(p.mem) == 0 {
		return nil
	}
	start := int(tag) * p.slotSize
	end := start + int(length)
	if end > len(p.mem) {
		return nil
	}
	return p.mem[start:end]
}

func (p *mmapBufferPool) ClearRange(tag uint16, startOff, endOff uint32) {
	if p == nil || tag >= p.queueDepth || len(p.mem) == 0 || startOff >= endOff {
		return
	}
	start := int(startOff)
	end := min(int(endOff), p.slotSize)
	if start >= end {
		return
	}
	base := int(tag) * p.slotSize
	if base+end > len(p.mem) {
		return
	}
	clear(p.mem[base+start : base+end])
}

func (p *mmapBufferPool) Addr(tag uint16) uint64 {
	if p == nil || tag >= p.queueDepth || len(p.mem) == 0 {
		return 0
	}
	start := int(tag) * p.slotSize
	if start >= len(p.mem) {
		return 0
	}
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
	clear(p.mem)
	var err error
	if p.unmap != nil {
		err = p.unmap(p.mem)
	}
	p.mem = nil
	return err
}

type ublkQueueDispatcher struct {
	pool          *mmapBufferPool
	maxIOBufBytes uint32
	lastReadBytes []uint32
}

func newUblkQueueDispatcher(pool *mmapBufferPool, queueDepth uint16, maxIOBufBytes uint32) *ublkQueueDispatcher {
	return &ublkQueueDispatcher{
		pool:          pool,
		maxIOBufBytes: maxIOBufBytes,
		lastReadBytes: make([]uint32, int(queueDepth)),
	}
}

func (d *ublkQueueDispatcher) AbortTag(tag uint16) {
	if d == nil || d.pool == nil || int(tag) >= len(d.lastReadBytes) {
		return
	}
	if prev := d.lastReadBytes[tag]; prev > 0 {
		d.pool.ClearRange(tag, 0, prev)
		d.lastReadBytes[tag] = 0
	}
}

func (d *ublkQueueDispatcher) Dispatch(ctx context.Context, tag uint16, iod ublksrvIODesc, handler IOHandler) int32 {
	if d == nil || d.pool == nil || int(tag) >= len(d.lastReadBytes) {
		return -linuxEINVAL
	}
	op := uint8(iod.OpFlags & 0xff)
	flags := iod.OpFlags >> 8
	nrBytes := uint64(iod.NrSectors) * disk.RootFSSectorSize
	prevRead := d.lastReadBytes[tag]
	d.lastReadBytes[tag] = 0

	switch op {
	case UblkIOOpRead:
		if prevRead > 0 {
			d.pool.ClearRange(tag, 0, prevRead)
		}
		if nrBytes > uint64(d.maxIOBufBytes) {
			return -linuxEINVAL
		}
		reqBytes := uint32(nrBytes)
		buf := d.pool.Slice(tag, reqBytes)
		res := handler(ctx, IORequest{
			Op:          op,
			Flags:       flags,
			StartSector: iod.StartSector,
			NrSectors:   iod.NrSectors,
			Buf:         buf,
		})
		if res <= 0 {
			if reqBytes > 0 {
				d.pool.ClearRange(tag, 0, reqBytes)
			}
			return res
		}
		readLen := min(uint32(res), reqBytes)
		if readLen < reqBytes {
			d.pool.ClearRange(tag, readLen, reqBytes)
		}
		d.lastReadBytes[tag] = readLen
		return res

	case UblkIOOpWrite:
		if nrBytes > uint64(d.maxIOBufBytes) {
			if prevRead > 0 {
				d.pool.ClearRange(tag, 0, prevRead)
			}
			return -linuxEINVAL
		}
		reqBytes := uint32(nrBytes)
		if prevRead > reqBytes {
			d.pool.ClearRange(tag, reqBytes, prevRead)
		}
		buf := d.pool.Slice(tag, reqBytes)
		res := handler(ctx, IORequest{
			Op:          op,
			Flags:       flags,
			StartSector: iod.StartSector,
			NrSectors:   iod.NrSectors,
			Buf:         buf,
		})
		if reqBytes > 0 {
			d.pool.ClearRange(tag, 0, reqBytes)
		}
		return res

	default:
		if prevRead > 0 {
			d.pool.ClearRange(tag, 0, prevRead)
		}
		return handler(ctx, IORequest{
			Op:          op,
			Flags:       flags,
			StartSector: iod.StartSector,
			NrSectors:   iod.NrSectors,
		})
	}
}
