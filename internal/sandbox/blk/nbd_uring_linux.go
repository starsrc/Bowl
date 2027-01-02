//go:build linux

package blk

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	ioUringEntries = 512

	ioUringSetupCoopTaskrun  = 1 << 8
	ioUringSetupTaskrunFlag  = 1 << 9
	ioUringSetupSingleIssuer = 1 << 12
	ioUringSetupDeferTaskrun = 1 << 13
	ioUringSetupNoSQArray    = 1 << 16

	ioUringOffSQRing = 0
	ioUringOffSQEs   = 0x10000000

	ioUringSQTaskrun      = 1 << 2
	ioUringEnterGetEvents = 1 << 0
	ioUringRegisterFiles  = 2

	iosqeFixedFile = 1 << 0

	ioUringOpWritev = 2
	ioUringOpFsync  = 3
	ioUringOpRead   = 22
	ioUringOpWrite  = 23
	ioUringOpSend   = 26
	ioUringOpRecv   = 27

	ioUringFsyncDatasync = 1 << 0

	fixedSockFD  = 0
	fixedDeltaFD = 1

	nbdRingSlots   = 128
	nbdMaxIOBytes  = 2 << 20
	nbdSlotStride  = BlockSize + nbdMaxIOBytes
	nbdRxBufSize   = 256 << 10
	nbdTxSmallCap  = 2 * nbdRingSlots * 16
	nbdBusyPollDur = 2 * time.Millisecond

	uringOpRecvStream  uint32 = 1
	uringOpRecvPayload uint32 = 2
	uringOpDiskRead    uint32 = 3
	uringOpDiskWrite   uint32 = 4
	uringOpDiskFlush   uint32 = 5
	uringOpTx          uint32 = 6
)

type ioUringSQE struct {
	opcode      uint8
	flags       uint8
	ioprio      uint16
	fd          int32
	off         uint64
	addr        uint64
	length      uint32
	opFlags     uint32
	userData    uint64
	bufIndex    uint16
	personality uint16
	spliceFdIn  int32
	addr3       uint64
	pad2        uint64
}

type ioUringCQE struct {
	userData uint64
	res      int32
	flags    uint32
}

type ioSQRingOffsets struct {
	head        uint32
	tail        uint32
	ringMask    uint32
	ringEntries uint32
	flags       uint32
	dropped     uint32
	array       uint32
	resv1       uint32
	userAddr    uint64
}

type ioCQRingOffsets struct {
	head        uint32
	tail        uint32
	ringMask    uint32
	ringEntries uint32
	overflow    uint32
	cqes        uint32
	flags       uint32
	resv1       uint32
	userAddr    uint64
}

type ioUringParams struct {
	sqEntries    uint32
	cqEntries    uint32
	flags        uint32
	sqThreadCPU  uint32
	sqThreadIdle uint32
	features     uint32
	wqFd         uint32
	resv         [3]uint32
	sqOff        ioSQRingOffsets
	cqOff        ioCQRingOffsets
}

type ioRing struct {
	fd      int
	ringMap []byte
	sqesMap []byte

	sqHead      *uint32
	sqTail      *uint32
	sqFlags     *uint32
	sqMask      uint32
	localSQTail uint32
	sqes        []ioUringSQE

	cqHead      *uint32
	cqTail      *uint32
	cqMask      uint32
	localCQHead uint32
	cqes        []ioUringCQE
}

func openIORing(sockFd, deltaFd int) (*ioRing, error) {
	params := ioUringParams{
		flags: ioUringSetupCoopTaskrun |
			ioUringSetupTaskrunFlag |
			ioUringSetupSingleIssuer |
			ioUringSetupDeferTaskrun |
			ioUringSetupNoSQArray,
	}
	r1, _, errno := unix.Syscall(unix.SYS_IO_URING_SETUP, ioUringEntries, uintptr(unsafe.Pointer(&params)), 0)
	if errno != 0 {
		return nil, errno
	}
	ringFd := int(r1)

	files := [2]int32{int32(sockFd), int32(deltaFd)}
	if _, _, errno := unix.Syscall6(
		unix.SYS_IO_URING_REGISTER,
		uintptr(ringFd),
		ioUringRegisterFiles,
		uintptr(unsafe.Pointer(&files[0])),
		uintptr(len(files)),
		0, 0,
	); errno != 0 {
		_ = unix.Close(ringFd)
		return nil, errno
	}

	ringSize := int(params.cqOff.cqes) + int(params.cqEntries)*int(unsafe.Sizeof(ioUringCQE{}))
	ringMap, err := unix.Mmap(ringFd, ioUringOffSQRing, ringSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_POPULATE)
	if err != nil {
		_ = unix.Close(ringFd)
		return nil, err
	}
	sqesSize := int(params.sqEntries) * int(unsafe.Sizeof(ioUringSQE{}))
	sqesMap, err := unix.Mmap(ringFd, ioUringOffSQEs, sqesSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_POPULATE)
	if err != nil {
		_ = unix.Munmap(ringMap)
		_ = unix.Close(ringFd)
		return nil, err
	}

	return &ioRing{
		fd:      ringFd,
		ringMap: ringMap,
		sqesMap: sqesMap,
		sqHead:  (*uint32)(unsafe.Pointer(&ringMap[params.sqOff.head])),
		sqTail:  (*uint32)(unsafe.Pointer(&ringMap[params.sqOff.tail])),
		sqFlags: (*uint32)(unsafe.Pointer(&ringMap[params.sqOff.flags])),
		sqMask:  *(*uint32)(unsafe.Pointer(&ringMap[params.sqOff.ringMask])),
		sqes:    unsafe.Slice((*ioUringSQE)(unsafe.Pointer(&sqesMap[0])), params.sqEntries),
		cqHead:  (*uint32)(unsafe.Pointer(&ringMap[params.cqOff.head])),
		cqTail:  (*uint32)(unsafe.Pointer(&ringMap[params.cqOff.tail])),
		cqMask:  *(*uint32)(unsafe.Pointer(&ringMap[params.cqOff.ringMask])),
		cqes:    unsafe.Slice((*ioUringCQE)(unsafe.Pointer(&ringMap[params.cqOff.cqes])), params.cqEntries),
	}, nil
}

func (r *ioRing) close() {
	_ = unix.Munmap(r.sqesMap)
	_ = unix.Munmap(r.ringMap)
	_ = unix.Close(r.fd)
}

func (r *ioRing) getSQE() *ioUringSQE {
	sqe := &r.sqes[r.localSQTail&r.sqMask]
	r.localSQTail++
	*sqe = ioUringSQE{}
	return sqe
}

func (r *ioRing) hasCQE() bool {
	return r.localCQHead != atomic.LoadUint32(r.cqTail)
}

func (r *ioRing) enter(minComplete uint32) error {
	for {
		toSubmit := r.localSQTail - atomic.LoadUint32(r.sqHead)
		if toSubmit > 0 {
			atomic.StoreUint32(r.sqTail, r.localSQTail)
		}
		_, _, errno := unix.Syscall6(
			unix.SYS_IO_URING_ENTER,
			uintptr(r.fd),
			uintptr(toSubmit),
			uintptr(minComplete),
			ioUringEnterGetEvents,
			0, 0,
		)
		if errno == 0 {
			return nil
		}
		if errno == unix.EINTR || errno == unix.EAGAIN {
			continue
		}
		return errno
	}
}

type nbdSlot struct {
	handle [8]byte
	off    int64
	length int
	done   int
}

type nbdUringConn struct {
	ring     *ioRing
	disk     *COWDisk
	sockFd   int
	hasDelta bool

	slab      []byte
	slots     [nbdRingSlots]nbdSlot
	freeSlots [nbdRingSlots]uint16
	freeCount int

	rxBuf         [nbdRxBufSize]byte
	rxHead        int
	rxTail        int
	rxPayloadSlot int
	recvInFlight  bool
	recvClosed    bool

	diskInFlight int

	txSmall        [2][nbdTxSmallCap]byte
	txSmallPend    int
	txSmallLen     int
	txReadPend     [nbdRingSlots]uint16
	txReadPendN    int
	txActiveSlots  [nbdRingSlots]uint16
	txActiveSlotsN int
	txIovs         [nbdRingSlots + 1]unix.Iovec
	txIovPos       int
	txIovEnd       int
	txInFlight     bool

	fatalErr error
}

func makeUserData(op uint32, slot uint16) uint64 {
	return (uint64(op) << 32) | uint64(slot)
}

func (s *nbdUringConn) slotData(idx uint16, length int) []byte {
	base := int(idx)*nbdSlotStride + BlockSize
	return s.slab[base : base+length]
}

func (s *nbdUringConn) slotReply(idx uint16, dataLen int) []byte {
	base := int(idx)*nbdSlotStride + BlockSize - 16
	return s.slab[base : base+16+dataLen]
}

func (s *nbdUringConn) allocSlot() uint16 {
	s.freeCount--
	return s.freeSlots[s.freeCount]
}

func (s *nbdUringConn) freeSlot(idx uint16) {
	s.freeSlots[s.freeCount] = idx
	s.freeCount++
}

func (s *nbdUringConn) setFatal(err error) {
	if s.fatalErr == nil {
		s.fatalErr = err
	}
	s.recvClosed = true
	s.txSmallLen = 0
	for i := 0; i < s.txReadPendN; i++ {
		s.freeSlot(s.txReadPend[i])
	}
	s.txReadPendN = 0
	if s.recvInFlight || s.txInFlight {
		_ = unix.Shutdown(s.sockFd, unix.SHUT_RDWR)
	}
}

func (s *nbdUringConn) enqueueSmallReply(handle [8]byte, repErr uint32) {
	if s.fatalErr != nil {
		return
	}
	off := s.txSmallLen
	dst := s.txSmall[s.txSmallPend][off : off+16]
	binary.BigEndian.PutUint32(dst[0:4], nbdReplyMagic)
	binary.BigEndian.PutUint32(dst[4:8], repErr)
	copy(dst[8:16], handle[:])
	s.txSmallLen = off + 16
}

func (s *nbdUringConn) enqueueReadReply(idx uint16) {
	if s.fatalErr != nil {
		s.freeSlot(idx)
		return
	}
	hdr := s.slotReply(idx, 0)
	binary.BigEndian.PutUint32(hdr[0:4], nbdReplyMagic)
	binary.BigEndian.PutUint32(hdr[4:8], 0)
	copy(hdr[8:16], s.slots[idx].handle[:])
	s.txReadPend[s.txReadPendN] = idx
	s.txReadPendN++
}

func (s *nbdUringConn) submitRecvPayload(idx uint16) {
	sl := &s.slots[idx]
	dst := s.slotData(idx, sl.length)[sl.done:]
	sqe := s.ring.getSQE()
	sqe.opcode = ioUringOpRecv
	sqe.flags = iosqeFixedFile
	sqe.fd = fixedSockFD
	sqe.addr = uint64(uintptr(unsafe.Pointer(&dst[0])))
	sqe.length = uint32(len(dst))
	sqe.userData = makeUserData(uringOpRecvPayload, idx)
	s.recvInFlight = true
}

func (s *nbdUringConn) submitDiskRW(op uint32, opcode uint8, idx uint16) {
	sl := &s.slots[idx]
	buf := s.slotData(idx, sl.length)[sl.done:]
	sqe := s.ring.getSQE()
	sqe.opcode = opcode
	sqe.flags = iosqeFixedFile
	sqe.fd = fixedDeltaFD
	sqe.off = uint64(sl.off + int64(sl.done))
	sqe.addr = uint64(uintptr(unsafe.Pointer(&buf[0])))
	sqe.length = uint32(len(buf))
	sqe.userData = makeUserData(op, idx)
}

func (s *nbdUringConn) submitDiskFlush(idx uint16) {
	sqe := s.ring.getSQE()
	sqe.opcode = ioUringOpFsync
	sqe.flags = iosqeFixedFile
	sqe.fd = fixedDeltaFD
	sqe.opFlags = ioUringFsyncDatasync
	sqe.userData = makeUserData(uringOpDiskFlush, idx)
}

func (s *nbdUringConn) pumpRecv() {
	for !s.recvClosed && s.fatalErr == nil && s.rxPayloadSlot < 0 {
		if s.rxTail-s.rxHead < 28 {
			break
		}
		hdr := s.rxBuf[s.rxHead : s.rxHead+28]
		if magic := binary.BigEndian.Uint32(hdr[0:4]); magic != nbdRequestMagic {
			s.setFatal(fmt.Errorf("blk: invalid nbd request magic 0x%x", magic))
			return
		}
		cmd := binary.BigEndian.Uint16(hdr[6:8])
		if cmd == nbdCmdDisc {
			s.rxHead += 28
			s.recvClosed = true
			return
		}
		if s.freeCount == 0 {
			return
		}
		if s.txSmallLen+(s.diskInFlight+1)*16 > nbdTxSmallCap {
			s.flushTx()
			if s.txSmallLen+(s.diskInFlight+1)*16 > nbdTxSmallCap {
				return
			}
		}

		handle := [8]byte(hdr[8:16])
		off := int64(binary.BigEndian.Uint64(hdr[16:24]))
		length := int(binary.BigEndian.Uint32(hdr[24:28]))

		switch cmd {
		case nbdCmdRead:
			s.rxHead += 28
			if length == 0 {
				s.enqueueSmallReply(handle, 0)
				continue
			}
			if length > nbdMaxIOBytes {
				s.setFatal(fmt.Errorf("blk: nbd read length %d exceeds %d", length, nbdMaxIOBytes))
				return
			}
			idx := s.allocSlot()
			s.slots[idx] = nbdSlot{handle: handle, off: off, length: length}
			if s.hasDelta && off%BlockSize == 0 && length%BlockSize == 0 && s.disk.allDirty(off, length) {
				s.submitDiskRW(uringOpDiskRead, ioUringOpRead, idx)
				s.diskInFlight++
				continue
			}
			if err := s.disk.ReadAt(s.slotData(idx, length), off); err != nil {
				s.freeSlot(idx)
				s.enqueueSmallReply(handle, nbdErrIO)
				continue
			}
			s.enqueueReadReply(idx)

		case nbdCmdWrite:
			s.rxHead += 28
			if length == 0 {
				s.enqueueSmallReply(handle, 0)
				continue
			}
			if length > nbdMaxIOBytes {
				s.setFatal(fmt.Errorf("blk: nbd write length %d exceeds %d", length, nbdMaxIOBytes))
				return
			}
			avail := s.rxTail - s.rxHead
			if avail >= length {
				payload := s.rxBuf[s.rxHead : s.rxHead+length]
				s.rxHead += length
				if s.hasDelta && off%BlockSize == 0 && length%BlockSize == 0 {
					idx := s.allocSlot()
					s.slots[idx] = nbdSlot{handle: handle, off: off, length: length}
					copy(s.slotData(idx, length), payload)
					s.submitDiskRW(uringOpDiskWrite, ioUringOpWrite, idx)
					s.diskInFlight++
					continue
				}
				if err := s.disk.WriteAt(payload, off); err != nil {
					s.enqueueSmallReply(handle, nbdErrIO)
					continue
				}
				s.enqueueSmallReply(handle, 0)
				continue
			}
			idx := s.allocSlot()
			s.slots[idx] = nbdSlot{handle: handle, off: off, length: length, done: avail}
			if avail > 0 {
				copy(s.slotData(idx, length), s.rxBuf[s.rxHead:s.rxTail])
			}
			s.rxHead = 0
			s.rxTail = 0
			s.rxPayloadSlot = int(idx)
			s.submitRecvPayload(idx)
			return

		case nbdCmdFlush:
			s.rxHead += 28
			if s.hasDelta {
				idx := s.allocSlot()
				s.slots[idx] = nbdSlot{handle: handle}
				s.submitDiskFlush(idx)
				s.diskInFlight++
				continue
			}
			if err := s.disk.Flush(); err != nil {
				s.enqueueSmallReply(handle, nbdErrIO)
				continue
			}
			s.enqueueSmallReply(handle, 0)

		case nbdCmdTrim:
			s.rxHead += 28
			if err := s.disk.Discard(off, int64(length)); err != nil {
				s.enqueueSmallReply(handle, nbdErrIO)
				continue
			}
			s.enqueueSmallReply(handle, 0)

		default:
			s.rxHead += 28
			s.enqueueSmallReply(handle, nbdErrInval)
		}
	}

	if !s.recvInFlight && !s.recvClosed && s.fatalErr == nil && s.rxPayloadSlot < 0 && s.rxTail-s.rxHead < 28 {
		if s.rxHead > 0 {
			s.rxTail = copy(s.rxBuf[:], s.rxBuf[s.rxHead:s.rxTail])
			s.rxHead = 0
		}
		sqe := s.ring.getSQE()
		sqe.opcode = ioUringOpRecv
		sqe.flags = iosqeFixedFile
		sqe.fd = fixedSockFD
		sqe.addr = uint64(uintptr(unsafe.Pointer(&s.rxBuf[s.rxTail])))
		sqe.length = uint32(len(s.rxBuf) - s.rxTail)
		sqe.userData = makeUserData(uringOpRecvStream, 0)
		s.recvInFlight = true
	}
}

func (s *nbdUringConn) flushTx() {
	if s.txInFlight || s.fatalErr != nil {
		return
	}
	smallN := s.txSmallLen
	if smallN == 0 && s.txReadPendN == 0 {
		return
	}
	n := 0
	if smallN > 0 {
		p := s.txSmallPend
		s.txIovs[n] = unix.Iovec{Base: &s.txSmall[p][0], Len: uint64(smallN)}
		n++
		s.txSmallPend = 1 - p
		s.txSmallLen = 0
	}
	s.txActiveSlotsN = s.txReadPendN
	for i := 0; i < s.txReadPendN; i++ {
		idx := s.txReadPend[i]
		s.txActiveSlots[i] = idx
		frame := s.slotReply(idx, s.slots[idx].length)
		s.txIovs[n] = unix.Iovec{Base: &frame[0], Len: uint64(len(frame))}
		n++
	}
	s.txReadPendN = 0
	s.txIovPos = 0
	s.txIovEnd = n
	s.submitTx()
}

func (s *nbdUringConn) submitTx() {
	rem := s.txIovEnd - s.txIovPos
	sqe := s.ring.getSQE()
	sqe.flags = iosqeFixedFile
	sqe.fd = fixedSockFD
	sqe.userData = makeUserData(uringOpTx, 0)
	if rem == 1 {
		iov := &s.txIovs[s.txIovPos]
		sqe.opcode = ioUringOpSend
		sqe.addr = uint64(uintptr(unsafe.Pointer(iov.Base)))
		sqe.length = uint32(iov.Len)
		sqe.opFlags = unix.MSG_NOSIGNAL
	} else {
		sqe.opcode = ioUringOpWritev
		sqe.addr = uint64(uintptr(unsafe.Pointer(&s.txIovs[s.txIovPos])))
		sqe.length = uint32(rem)
	}
	s.txInFlight = true
}

func (s *nbdUringConn) finishTxBatch() {
	s.txInFlight = false
	for i := 0; i < s.txActiveSlotsN; i++ {
		s.freeSlot(s.txActiveSlots[i])
	}
	s.txActiveSlotsN = 0
}

func (s *nbdUringConn) drainCQEs() int {
	r := s.ring
	tail := atomic.LoadUint32(r.cqTail)
	head := r.localCQHead
	if head == tail {
		return 0
	}
	n := 0
	for head != tail {
		cqe := r.cqes[head&r.cqMask]
		head++
		n++
		s.handleCQE(cqe)
	}
	r.localCQHead = head
	atomic.StoreUint32(r.cqHead, head)
	return n
}

func (s *nbdUringConn) handleCQE(cqe ioUringCQE) {
	op := uint32(cqe.userData >> 32)
	idx := uint16(cqe.userData)
	res := cqe.res

	switch op {
	case uringOpRecvStream:
		s.recvInFlight = false
		if s.fatalErr != nil {
			return
		}
		if res > 0 {
			s.rxTail += int(res)
			return
		}
		if res == 0 {
			s.recvClosed = true
			return
		}
		if unix.Errno(-res) == unix.EINTR {
			return
		}
		s.setFatal(unix.Errno(-res))

	case uringOpRecvPayload:
		s.recvInFlight = false
		if s.fatalErr != nil {
			s.rxPayloadSlot = -1
			s.freeSlot(idx)
			return
		}
		sl := &s.slots[idx]
		if res > 0 {
			sl.done += int(res)
			if sl.done < sl.length {
				s.submitRecvPayload(idx)
				return
			}
			s.rxPayloadSlot = -1
			if s.hasDelta && sl.off%BlockSize == 0 && sl.length%BlockSize == 0 {
				sl.done = 0
				s.submitDiskRW(uringOpDiskWrite, ioUringOpWrite, idx)
				s.diskInFlight++
				return
			}
			err := s.disk.WriteAt(s.slotData(idx, sl.length), sl.off)
			handle := sl.handle
			s.freeSlot(idx)
			if err != nil {
				s.enqueueSmallReply(handle, nbdErrIO)
				return
			}
			s.enqueueSmallReply(handle, 0)
			return
		}
		if res < 0 && unix.Errno(-res) == unix.EINTR {
			s.submitRecvPayload(idx)
			return
		}
		s.rxPayloadSlot = -1
		s.freeSlot(idx)
		if res == 0 {
			s.setFatal(io.ErrUnexpectedEOF)
			return
		}
		s.setFatal(unix.Errno(-res))

	case uringOpDiskRead:
		sl := &s.slots[idx]
		if res > 0 {
			sl.done += int(res)
			if sl.done < sl.length {
				s.submitDiskRW(uringOpDiskRead, ioUringOpRead, idx)
				return
			}
			s.diskInFlight--
			s.enqueueReadReply(idx)
			return
		}
		if res < 0 && unix.Errno(-res) == unix.EINTR {
			s.submitDiskRW(uringOpDiskRead, ioUringOpRead, idx)
			return
		}
		s.diskInFlight--
		handle := sl.handle
		s.freeSlot(idx)
		s.enqueueSmallReply(handle, nbdErrIO)

	case uringOpDiskWrite:
		sl := &s.slots[idx]
		if res > 0 {
			sl.done += int(res)
			if sl.done < sl.length {
				s.submitDiskRW(uringOpDiskWrite, ioUringOpWrite, idx)
				return
			}
			s.diskInFlight--
			s.disk.markDirty(sl.off, sl.length)
			handle := sl.handle
			s.freeSlot(idx)
			s.enqueueSmallReply(handle, 0)
			return
		}
		if res < 0 && unix.Errno(-res) == unix.EINTR {
			s.submitDiskRW(uringOpDiskWrite, ioUringOpWrite, idx)
			return
		}
		s.diskInFlight--
		handle := sl.handle
		s.freeSlot(idx)
		s.enqueueSmallReply(handle, nbdErrIO)

	case uringOpDiskFlush:
		if res < 0 && unix.Errno(-res) == unix.EINTR {
			s.submitDiskFlush(idx)
			return
		}
		s.diskInFlight--
		handle := s.slots[idx].handle
		s.freeSlot(idx)
		if res < 0 {
			s.enqueueSmallReply(handle, nbdErrIO)
			return
		}
		s.enqueueSmallReply(handle, 0)

	case uringOpTx:
		if s.fatalErr != nil {
			s.finishTxBatch()
			return
		}
		if res > 0 {
			wrote := uint64(res)
			for s.txIovPos < s.txIovEnd && wrote > 0 {
				iov := &s.txIovs[s.txIovPos]
				if wrote >= iov.Len {
					wrote -= iov.Len
					s.txIovPos++
				} else {
					iov.Base = (*byte)(unsafe.Add(unsafe.Pointer(iov.Base), int(wrote)))
					iov.Len -= wrote
					wrote = 0
				}
			}
			if s.txIovPos < s.txIovEnd {
				s.submitTx()
				return
			}
			s.finishTxBatch()
			return
		}
		if res < 0 && unix.Errno(-res) == unix.EINTR {
			s.submitTx()
			return
		}
		s.finishTxBatch()
		if res < 0 {
			s.setFatal(unix.Errno(-res))
			return
		}
		s.setFatal(io.ErrShortWrite)
	}
}

func serveNBDConn(sock *os.File, disk *COWDisk) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	slab, err := unix.Mmap(-1, 0, nbdRingSlots*nbdSlotStride, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
	if err != nil {
		return err
	}

	sockFd := int(sock.Fd())
	deltaFd := disk.deltaFD()
	ring, err := openIORing(sockFd, deltaFd)
	if err != nil {
		_ = unix.Munmap(slab)
		return err
	}

	s := &nbdUringConn{
		ring:          ring,
		disk:          disk,
		sockFd:        sockFd,
		hasDelta:      deltaFd >= 0,
		slab:          slab,
		freeCount:     nbdRingSlots,
		rxPayloadSlot: -1,
	}
	for i := range nbdRingSlots {
		s.freeSlots[i] = uint16(i)
	}
	defer func() {
		ring.close()
		_ = unix.Munmap(slab)
		runtime.KeepAlive(s)
		runtime.KeepAlive(sock)
		runtime.KeepAlive(disk)
	}()

	wasActive := false
	for {
		s.pumpRecv()
		s.flushTx()

		if s.recvClosed && !s.recvInFlight && s.diskInFlight == 0 && !s.txInFlight &&
			(s.fatalErr != nil || (s.txSmallLen == 0 && s.txReadPendN == 0)) {
			return s.fatalErr
		}

		if (wasActive || ring.hasCQE()) && ring.localSQTail != atomic.LoadUint32(ring.sqHead) {
			if err := ring.enter(0); err != nil {
				return err
			}
		}

		if s.drainCQEs() > 0 {
			wasActive = true
			continue
		}

		if wasActive {
			deadline := time.Now().Add(nbdBusyPollDur)
			for spins := 0; ; spins++ {
				if ring.hasCQE() {
					break
				}
				if atomic.LoadUint32(ring.sqFlags)&ioUringSQTaskrun != 0 {
					if err := ring.enter(0); err != nil {
						return err
					}
					if ring.hasCQE() {
						break
					}
				}
				if spins&1023 == 1023 && time.Now().After(deadline) {
					wasActive = false
					break
				}
			}
			if s.drainCQEs() > 0 {
				continue
			}
		}

		if err := ring.enter(1); err != nil {
			return err
		}
		if s.drainCQEs() > 0 {
			wasActive = true
		}
	}
}
