//go:build linux

package blk

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

type ioUring struct {
	fd         int
	sqRingMem  []byte
	cqRingMem  []byte
	sqesMem    []byte
	singleMmap bool

	sqHead      *uint32
	sqTail      *uint32
	sqMask      uint32
	sqEntries   uint32
	sqFlags     *uint32
	sqArray     []uint32
	sqes        []ioUringSQE128
	sqLocalTail uint32

	cqHead    *uint32
	cqTail    *uint32
	cqMask    uint32
	cqEntries uint32
	cqes      []ioUringCQE

	closeMu sync.Mutex
	closed  bool
}

func setupIOUringFD(entries, flags uint32) (int, ioUringParams, error) {
	var params ioUringParams
	params.Flags = flags | IoringSetupSQE128
	fd, _, errno := unix.Syscall6(
		unix.SYS_IO_URING_SETUP,
		uintptr(entries),
		uintptr(unsafe.Pointer(&params)),
		0, 0, 0, 0,
	)
	runtime.KeepAlive(&params)
	if errno == unix.EINVAL && (params.Flags&IoringSetupCoopTaskrun) != 0 {
		params = ioUringParams{Flags: (flags &^ IoringSetupCoopTaskrun) | IoringSetupSQE128}
		fd, _, errno = unix.Syscall6(
			unix.SYS_IO_URING_SETUP,
			uintptr(entries),
			uintptr(unsafe.Pointer(&params)),
			0, 0, 0, 0,
		)
		runtime.KeepAlive(&params)
	}
	if errno != 0 {
		return -1, ioUringParams{}, fmt.Errorf("io_uring_setup: %w", errno)
	}
	return int(fd), params, nil
}

func newIOUring(entries, flags uint32) (*ioUring, error) {
	if entries == 0 {
		entries = 1
	}
	fd, params, err := setupIOUringFD(entries, flags)
	if err != nil {
		return nil, err
	}

	sqRingSize := int(params.SqOff.Array) + int(params.SqEntries)*4
	cqRingSize := int(params.CqOff.Cqes) + int(params.CqEntries)*int(unsafe.Sizeof(ioUringCQE{}))
	singleMmap := (params.Features & IoringFeatSingleMmap) != 0
	if singleMmap {
		if cqRingSize > sqRingSize {
			sqRingSize = cqRingSize
		}
		cqRingSize = sqRingSize
	}

	sqRingMem, err := unix.Mmap(fd, IoringOffSqRing, sqRingSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_POPULATE)
	if err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("mmap sq ring: %w", err)
	}

	var cqRingMem []byte
	if singleMmap {
		cqRingMem = sqRingMem
	} else {
		cqRingMem, err = unix.Mmap(fd, IoringOffCqRing, cqRingSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_POPULATE)
		if err != nil {
			_ = unix.Munmap(sqRingMem)
			_ = unix.Close(fd)
			return nil, fmt.Errorf("mmap cq ring: %w", err)
		}
	}

	sqesSize := int(params.SqEntries) * int(unsafe.Sizeof(ioUringSQE128{}))
	sqesMem, err := unix.Mmap(fd, IoringOffSqes, sqesSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_POPULATE)
	if err != nil {
		if !singleMmap {
			_ = unix.Munmap(cqRingMem)
		}
		_ = unix.Munmap(sqRingMem)
		_ = unix.Close(fd)
		return nil, fmt.Errorf("mmap sqes: %w", err)
	}

	sqBase := unsafe.Pointer(&sqRingMem[0])
	cqBase := unsafe.Pointer(&cqRingMem[0])

	r := &ioUring{
		fd:         fd,
		sqRingMem:  sqRingMem,
		cqRingMem:  cqRingMem,
		sqesMem:    sqesMem,
		singleMmap: singleMmap,
		sqHead:     (*uint32)(unsafe.Add(sqBase, params.SqOff.Head)),
		sqTail:     (*uint32)(unsafe.Add(sqBase, params.SqOff.Tail)),
		sqMask:     *(*uint32)(unsafe.Add(sqBase, params.SqOff.RingMask)),
		sqEntries:  *(*uint32)(unsafe.Add(sqBase, params.SqOff.RingEntries)),
		sqFlags:    (*uint32)(unsafe.Add(sqBase, params.SqOff.Flags)),
		sqArray:    unsafe.Slice((*uint32)(unsafe.Add(sqBase, params.SqOff.Array)), int(params.SqEntries)),
		sqes:       unsafe.Slice((*ioUringSQE128)(unsafe.Pointer(&sqesMem[0])), int(params.SqEntries)),
		cqHead:     (*uint32)(unsafe.Add(cqBase, params.CqOff.Head)),
		cqTail:     (*uint32)(unsafe.Add(cqBase, params.CqOff.Tail)),
		cqMask:     *(*uint32)(unsafe.Add(cqBase, params.CqOff.RingMask)),
		cqEntries:  *(*uint32)(unsafe.Add(cqBase, params.CqOff.RingEntries)),
		cqes:       unsafe.Slice((*ioUringCQE)(unsafe.Add(cqBase, params.CqOff.Cqes)), int(params.CqEntries)),
	}
	r.sqLocalTail = atomic.LoadUint32(r.sqTail)
	return r, nil
}

func (r *ioUring) GetSQE() (*ioUringSQE128, bool) {
	head := atomic.LoadUint32(r.sqHead)
	if r.sqLocalTail-head >= r.sqEntries {
		return nil, false
	}
	idx := r.sqLocalTail & r.sqMask
	r.sqArray[idx] = idx
	sqe := &r.sqes[idx]
	*sqe = ioUringSQE128{}
	r.sqLocalTail++
	return sqe, true
}

func (r *ioUring) flushSQ() uint32 {
	tail := atomic.LoadUint32(r.sqTail)
	toSubmit := r.sqLocalTail - tail
	if toSubmit > 0 {
		atomic.StoreUint32(r.sqTail, r.sqLocalTail)
	}
	return toSubmit
}

func (r *ioUring) readyCQEs() uint32 {
	head := atomic.LoadUint32(r.cqHead)
	tail := atomic.LoadUint32(r.cqTail)
	return tail - head
}

func (r *ioUring) SubmitAndWait(minComplete uint32) (int, error) {
	toSubmit := r.flushSQ()
	taskrun := (atomic.LoadUint32(r.sqFlags) & IoringSqTaskrun) != 0
	if toSubmit == 0 && !taskrun {
		if minComplete == 0 || r.readyCQEs() >= minComplete {
			return 0, nil
		}
	}

	var enterFlags uint32
	if minComplete > 0 || taskrun {
		enterFlags |= IoringEnterGetevents
	}

	for {
		n, _, errno := unix.Syscall6(
			unix.SYS_IO_URING_ENTER,
			uintptr(r.fd),
			uintptr(toSubmit),
			uintptr(minComplete),
			uintptr(enterFlags),
			0, 0,
		)
		if errno == unix.EINTR {
			if toSubmit == 0 && minComplete > 0 && r.readyCQEs() >= minComplete {
				return 0, nil
			}
			continue
		}
		if errno != 0 {
			return 0, fmt.Errorf("io_uring_enter: %w", errno)
		}
		return int(n), nil
	}
}

func (r *ioUring) DrainCQEs(dst []ioUringCQE) []ioUringCQE {
	dst = dst[:0]
	head := atomic.LoadUint32(r.cqHead)
	tail := atomic.LoadUint32(r.cqTail)
	avail := tail - head
	if avail == 0 {
		return dst
	}
	limit := min(int(avail), cap(dst))
	for i := range limit {
		dst = append(dst, r.cqes[(head+uint32(i))&r.cqMask])
	}
	atomic.StoreUint32(r.cqHead, head+uint32(limit))
	return dst
}

func (r *ioUring) Close() error {
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true

	var errs []error
	if len(r.sqesMem) > 0 {
		if err := unix.Munmap(r.sqesMem); err != nil {
			errs = append(errs, err)
		}
		r.sqesMem = nil
	}
	if !r.singleMmap && len(r.cqRingMem) > 0 {
		if err := unix.Munmap(r.cqRingMem); err != nil {
			errs = append(errs, err)
		}
		r.cqRingMem = nil
	}
	if len(r.sqRingMem) > 0 {
		if err := unix.Munmap(r.sqRingMem); err != nil {
			errs = append(errs, err)
		}
		r.sqRingMem = nil
	}
	if r.fd >= 0 {
		if err := unix.Close(r.fd); err != nil {
			errs = append(errs, err)
		}
		r.fd = -1
	}
	return errors.Join(errs...)
}
