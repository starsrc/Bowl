//go:build linux

package vhostblk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func encodeMemoryRegion(r vhostUserMemoryRegion) []byte {
	buf := make([]byte, vhostUserMemoryRegionSize)
	binary.LittleEndian.PutUint64(buf[0:8], r.GuestPhysAddr)
	binary.LittleEndian.PutUint64(buf[8:16], r.MemorySize)
	binary.LittleEndian.PutUint64(buf[16:24], r.UserspaceAddr)
	binary.LittleEndian.PutUint64(buf[24:32], r.MmapOffset)
	return buf
}

func encodeVringAddr(a vhostUserVringAddr) []byte {
	buf := make([]byte, vhostUserVringAddrSize)
	binary.LittleEndian.PutUint32(buf[0:4], a.Index)
	binary.LittleEndian.PutUint32(buf[4:8], a.Flags)
	binary.LittleEndian.PutUint64(buf[8:16], a.DescUserAddr)
	binary.LittleEndian.PutUint64(buf[16:24], a.UsedUserAddr)
	binary.LittleEndian.PutUint64(buf[24:32], a.AvailUserAddr)
	binary.LittleEndian.PutUint64(buf[32:40], a.LogGuestAddr)
	return buf
}

func decodeVirtioBlkConfig(b []byte) (virtioBlkConfig, error) {
	if len(b) < virtioBlkConfigSize {
		return virtioBlkConfig{}, fmt.Errorf("%w: short virtio_blk_config: got %d, want >= %d", ErrProtocol, len(b), virtioBlkConfigSize)
	}
	return virtioBlkConfig{
		Capacity:               binary.LittleEndian.Uint64(b[0:8]),
		SizeMax:                binary.LittleEndian.Uint32(b[8:12]),
		SegMax:                 binary.LittleEndian.Uint32(b[12:16]),
		Cylinders:              binary.LittleEndian.Uint16(b[16:18]),
		Heads:                  b[18],
		Sectors:                b[19],
		BlkSize:                binary.LittleEndian.Uint32(b[20:24]),
		PhysicalBlockExp:       b[24],
		AlignmentOffset:        b[25],
		MinIOSize:              binary.LittleEndian.Uint16(b[26:28]),
		OptIOSize:              binary.LittleEndian.Uint32(b[28:32]),
		Writeback:              b[32],
		Unused0:                b[33],
		NumQueues:              binary.LittleEndian.Uint16(b[34:36]),
		MaxDiscardSectors:      binary.LittleEndian.Uint32(b[36:40]),
		MaxDiscardSeg:          binary.LittleEndian.Uint32(b[40:44]),
		DiscardSectorAlignment: binary.LittleEndian.Uint32(b[44:48]),
		MaxWriteZeroesSectors:  binary.LittleEndian.Uint32(b[48:52]),
		MaxWriteZeroesSeg:      binary.LittleEndian.Uint32(b[52:56]),
		WriteZeroesMayUnmap:    b[56],
	}, nil
}

func putBlkHeader(dst []byte, reqType uint32, sector uint64) {
	binary.LittleEndian.PutUint32(dst[0:4], reqType)
	binary.LittleEndian.PutUint32(dst[4:8], 0)
	binary.LittleEndian.PutUint64(dst[8:16], sector)
}

func newEventFD(t testing.TB) int {
	t.Helper()
	fd, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		t.Fatalf("create eventfd: %v", err)
	}
	t.Cleanup(func() {
		closeFD(fd)
	})
	return fd
}

func waitEventFD(fd int, timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	fds := []unix.PollFd{
		{Fd: int32(fd), Events: unix.POLLIN},
	}
	for {
		rem := time.Until(deadline)
		if rem <= 0 {
			return 0, fmt.Errorf("wait eventfd %d timed out after %v: %w", fd, timeout, os.ErrDeadlineExceeded)
		}
		timeoutMs := int(rem.Milliseconds())
		if timeoutMs <= 0 {
			timeoutMs = 1
		}
		fds[0].Revents = 0
		n, err := unix.Poll(fds, timeoutMs)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("poll eventfd %d: %w", fd, err)
		}
		if n == 0 {
			if time.Now().Before(deadline) {
				continue
			}
			return 0, fmt.Errorf("wait eventfd %d timed out after %v: %w", fd, timeout, os.ErrDeadlineExceeded)
		}
		if fds[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return 0, fmt.Errorf("poll eventfd %d: unexpected revents 0x%x", fd, fds[0].Revents)
		}
		var buf [8]byte
		rn, err := unix.Read(fd, buf[:])
		if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("read eventfd %d: %w", fd, err)
		}
		if rn != 8 {
			return 0, fmt.Errorf("read eventfd %d: got %d bytes, want 8: %w", fd, rn, io.ErrUnexpectedEOF)
		}
		return binary.NativeEndian.Uint64(buf[:]), nil
	}
}

func newSharedMemFD(t testing.TB, size uint64) (int, []byte) {
	t.Helper()
	if size == 0 || size > uint64(math.MaxInt) {
		t.Fatalf("invalid shared mem size %d", size)
	}
	fd, err := unix.MemfdCreate("vhostblk-test", unix.MFD_CLOEXEC)
	if err != nil {
		f, err := os.CreateTemp(t.TempDir(), "vhostblk-mem-*")
		if err != nil {
			t.Fatalf("create fallback temp mem file: %v", err)
		}
		_ = os.Remove(f.Name())
		dupFD, err := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
		_ = f.Close()
		if err != nil {
			t.Fatalf("dup fallback temp mem fd: %v", err)
		}
		fd = dupFD
	}
	if err := unix.Ftruncate(fd, int64(size)); err != nil {
		closeFD(fd)
		t.Fatalf("ftruncate shared mem fd to %d: %v", size, err)
	}
	raw, err := unix.Mmap(fd, 0, int(size), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		closeFD(fd)
		t.Fatalf("mmap shared mem fd (size=%d): %v", size, err)
	}
	t.Cleanup(func() {
		if err := unix.Munmap(raw); err != nil {
			t.Errorf("munmap shared mem: %v", err)
		}
		closeFD(fd)
	})
	return fd, raw
}

func startTestServer(t testing.TB, backend BlockBackend, opts ...Option) Server {
	t.Helper()
	sockPath := filepath.Join(t.TempDir(), "vhost.sock")
	srv, err := NewDriver(opts...).Serve(t.Context(), sockPath, backend)
	if err != nil {
		t.Fatalf("Serve(%q): %v", sockPath, err)
	}
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("srv.Close(): %v", err)
		}
	})
	return srv
}

type testMemRegion struct {
	fd   int
	raw  []byte
	gpa  uint64
	hva  uint64
	size uint64
}

type testQueue struct {
	index    uint32
	size     uint16
	region   *testMemRegion
	descOff  uint64
	availOff uint64
	usedOff  uint64
	kickFD   int
	callFD   int
	availIdx uint16
	usedIdx  uint16
	eventIdx bool
	nextDesc uint16
}

func (q *testQueue) descBytes() []byte {
	return q.region.raw[q.descOff : q.descOff+descTableSize(q.size)]
}

func (q *testQueue) availBytes() []byte {
	return q.region.raw[q.availOff : q.availOff+availRingSize(q.size)]
}

func (q *testQueue) usedBytes() []byte {
	return q.region.raw[q.usedOff : q.usedOff+usedRingSize(q.size)]
}

func (q *testQueue) putDesc(idx uint16, addr uint64, length uint32, flags uint16, next uint16) {
	b := q.descBytes()
	off := int(idx) * virtqDescSize
	binary.LittleEndian.PutUint64(b[off:off+8], addr)
	binary.LittleEndian.PutUint32(b[off+8:off+12], length)
	binary.LittleEndian.PutUint16(b[off+12:off+14], flags)
	binary.LittleEndian.PutUint16(b[off+14:off+16], next)
}

func (q *testQueue) allocDesc() uint16 {
	idx := q.nextDesc
	q.nextDesc = (q.nextDesc + 1) % q.size
	return idx
}

func (q *testQueue) pushAvail(head uint16) {
	ab := q.availBytes()
	slot := int(q.availIdx % q.size)
	binary.LittleEndian.PutUint16(ab[4+slot*2:6+slot*2], head)
	q.availIdx++
	writeRingIdx(ab, q.availIdx)
}

func (q *testQueue) setUsedEvent(idx uint16) {
	ab := q.availBytes()
	writeEventIdx(ab, usedEventOffset(q.size), idx)
}

func (q *testQueue) kick() error {
	return signalEventFD(q.kickFD)
}

func (q *testQueue) waitUsed(count int) ([]completedReq, error) {
	ub := q.usedBytes()
	out := make([]completedReq, 0, count)
	for len(out) < count {
		if q.eventIdx {
			q.setUsedEvent(q.usedIdx)
		}
		cur := readRingIdx(ub)
		for q.usedIdx != cur && len(out) < count {
			slot := int(q.usedIdx % q.size)
			off := 4 + slot*8
			id := loadUint32Aligned(ub[off : off+4])
			length := loadUint32Aligned(ub[off+4 : off+8])
			out = append(out, completedReq{head: uint16(id), usedLen: length})
			q.usedIdx++
		}
		if len(out) < count {
			if _, err := waitEventFD(q.callFD, 3*time.Second); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

type testFrontend struct {
	conn *net.UnixConn
}

func newTestFrontend(t testing.TB, socketPath string) *testFrontend {
	t.Helper()
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		t.Fatalf("dial unix %q: %v", socketPath, err)
	}
	fe := &testFrontend{conn: conn}
	t.Cleanup(func() {
		fe.close(t)
	})
	return fe
}

func (f *testFrontend) close(t testing.TB) {
	t.Helper()
	if f.conn != nil {
		if err := f.conn.Close(); err != nil {
			t.Errorf("close frontend unix conn: %v", err)
		}
		f.conn = nil
	}
}

func (f *testFrontend) send(t testing.TB, req uint32, flags uint32, payload []byte, fds []int) {
	t.Helper()
	hdr := vhostUserHeader{
		Request: req,
		Flags:   vhostUserVersion | flags,
		Size:    uint32(len(payload)),
	}
	msg := make([]byte, vhostUserHeaderSize+len(payload))
	hdr.encodeInto(msg[:vhostUserHeaderSize])
	copy(msg[vhostUserHeaderSize:], payload)
	if err := sendUnixMsg(f.conn, msg, fds); err != nil {
		t.Fatalf("send req %d: %v", req, err)
	}
}

func (f *testFrontend) recvReply(t testing.TB, expectedReq uint32) []byte {
	t.Helper()
	hdr, payload, fds, err := readMessage(f.conn)
	closeFDs(fds)
	if err != nil {
		t.Fatalf("recv reply for req %d: %v", expectedReq, err)
	}
	if hdr.Request != expectedReq {
		t.Fatalf("reply request = %d, want %d", hdr.Request, expectedReq)
	}
	if hdr.Flags&vhostUserReplyFlag == 0 {
		t.Fatalf("reply flags = 0x%x, want reply flag 0x%x set", hdr.Flags, vhostUserReplyFlag)
	}
	return payload
}

func (f *testFrontend) recvUint64Reply(t testing.TB, expectedReq uint32) uint64 {
	t.Helper()
	payload := f.recvReply(t, expectedReq)
	if len(payload) != 8 {
		t.Fatalf("reply payload len for req %d = %d, want 8", expectedReq, len(payload))
	}
	return binary.LittleEndian.Uint64(payload)
}

func (f *testFrontend) callUint64(t testing.TB, req uint32) uint64 {
	t.Helper()
	f.send(t, req, 0, nil, nil)
	return f.recvUint64Reply(t, req)
}

func (f *testFrontend) sendUint64(t testing.TB, req uint32, val uint64, needReply bool) uint64 {
	t.Helper()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], val)
	var flags uint32
	if needReply {
		flags = vhostUserNeedReply
	}
	f.send(t, req, flags, buf[:], nil)
	if needReply {
		return f.recvUint64Reply(t, req)
	}
	return 0
}

func (f *testFrontend) sendVringState(t testing.TB, req uint32, idx, num uint32, needReply bool) uint64 {
	t.Helper()
	st := vhostUserVringState{Index: idx, Num: num}
	var flags uint32
	if needReply {
		flags = vhostUserNeedReply
	}
	f.send(t, req, flags, st.encode(), nil)
	if needReply {
		return f.recvUint64Reply(t, req)
	}
	return 0
}

func (f *testFrontend) getVringBase(t testing.TB, idx uint32) uint32 {
	t.Helper()
	st := vhostUserVringState{Index: idx}
	f.send(t, vhostUserGetVringBase, 0, st.encode(), nil)
	payload := f.recvReply(t, vhostUserGetVringBase)
	out, err := decodeVhostUserVringState(payload)
	if err != nil {
		t.Fatalf("decode vring base: %v", err)
	}
	if out.Index != idx {
		t.Fatalf("vring base index = %d, want %d", out.Index, idx)
	}
	return out.Num
}

func (f *testFrontend) getConfig(t testing.TB, offset, size uint32) ([]byte, uint32) {
	t.Helper()
	reqPayload := make([]byte, vhostUserConfigHeaderSize+size)
	binary.LittleEndian.PutUint32(reqPayload[0:4], offset)
	binary.LittleEndian.PutUint32(reqPayload[4:8], size)
	f.send(t, vhostUserGetConfig, 0, reqPayload, nil)
	reply := f.recvReply(t, vhostUserGetConfig)
	if len(reply) < vhostUserConfigHeaderSize {
		t.Fatalf("get_config reply len = %d, want >= %d", len(reply), vhostUserConfigHeaderSize)
	}
	respSize := binary.LittleEndian.Uint32(reply[4:8])
	return reply[vhostUserConfigHeaderSize:], respSize
}

func (f *testFrontend) allocRegion(t testing.TB, gpa, hva, size uint64) *testMemRegion {
	t.Helper()
	fd, raw := newSharedMemFD(t, size)
	return &testMemRegion{
		fd:   fd,
		raw:  raw,
		gpa:  gpa,
		hva:  hva,
		size: size,
	}
}

func (f *testFrontend) setMemTable(t testing.TB, regs []*testMemRegion, needReply bool) uint64 {
	t.Helper()
	payload := make([]byte, 8+len(regs)*vhostUserMemoryRegionSize)
	binary.LittleEndian.PutUint32(payload[0:4], uint32(len(regs)))
	fds := make([]int, len(regs))
	for i, r := range regs {
		spec := vhostUserMemoryRegion{
			GuestPhysAddr: r.gpa,
			MemorySize:    r.size,
			UserspaceAddr: r.hva,
			MmapOffset:    0,
		}
		copy(payload[8+i*vhostUserMemoryRegionSize:], encodeMemoryRegion(spec))
		fds[i] = r.fd
	}
	var flags uint32
	if needReply {
		flags = vhostUserNeedReply
	}
	f.send(t, vhostUserSetMemTable, flags, payload, fds)
	if needReply {
		return f.recvUint64Reply(t, vhostUserSetMemTable)
	}
	return 0
}

func (f *testFrontend) addMemRegion(t testing.TB, r *testMemRegion, needReply bool) uint64 {
	t.Helper()
	payload := make([]byte, vhostUserSingleMemRegSize)
	spec := vhostUserMemoryRegion{
		GuestPhysAddr: r.gpa,
		MemorySize:    r.size,
		UserspaceAddr: r.hva,
		MmapOffset:    0,
	}
	copy(payload[8:], encodeMemoryRegion(spec))
	var flags uint32
	if needReply {
		flags = vhostUserNeedReply
	}
	f.send(t, vhostUserAddMemRegion, flags, payload, []int{r.fd})
	if needReply {
		return f.recvUint64Reply(t, vhostUserAddMemRegion)
	}
	return 0
}

func (f *testFrontend) remMemRegion(t testing.TB, r *testMemRegion, needReply bool) uint64 {
	t.Helper()
	payload := make([]byte, vhostUserSingleMemRegSize)
	spec := vhostUserMemoryRegion{
		GuestPhysAddr: r.gpa,
		MemorySize:    r.size,
		UserspaceAddr: r.hva,
		MmapOffset:    0,
	}
	copy(payload[8:], encodeMemoryRegion(spec))
	var flags uint32
	if needReply {
		flags = vhostUserNeedReply
	}
	f.send(t, vhostUserRemMemRegion, flags, payload, nil)
	if needReply {
		return f.recvUint64Reply(t, vhostUserRemMemRegion)
	}
	return 0
}

func (f *testFrontend) setupQueue(t testing.TB, index uint32, qSize uint16, reg *testMemRegion, baseOff uint64, eventIdx bool, needReply bool) *testQueue {
	t.Helper()
	kickFD := newEventFD(t)
	callFD := newEventFD(t)
	descOff := baseOff
	availOff := descOff + descTableSize(qSize)
	usedOff := (availOff + availRingSize(qSize) + 4095) &^ 4095

	if ack := f.sendVringState(t, vhostUserSetVringNum, index, uint32(qSize), needReply); ack != 0 {
		t.Fatalf("set_vring_num ack = %d, want 0", ack)
	}
	if ack := f.sendVringState(t, vhostUserSetVringBase, index, 0, needReply); ack != 0 {
		t.Fatalf("set_vring_base ack = %d, want 0", ack)
	}
	addr := vhostUserVringAddr{
		Index:         index,
		DescUserAddr:  reg.hva + descOff,
		AvailUserAddr: reg.hva + availOff,
		UsedUserAddr:  reg.hva + usedOff,
	}
	var flags uint32
	if needReply {
		flags = vhostUserNeedReply
	}
	f.send(t, vhostUserSetVringAddr, flags, encodeVringAddr(addr), nil)
	if needReply {
		if ack := f.recvUint64Reply(t, vhostUserSetVringAddr); ack != 0 {
			t.Fatalf("set_vring_addr ack = %d, want 0", ack)
		}
	}

	var fdPayload [8]byte
	binary.LittleEndian.PutUint64(fdPayload[:], uint64(index))
	f.send(t, vhostUserSetVringCall, flags, fdPayload[:], []int{callFD})
	if needReply {
		if ack := f.recvUint64Reply(t, vhostUserSetVringCall); ack != 0 {
			t.Fatalf("set_vring_call ack = %d, want 0", ack)
		}
	}
	f.send(t, vhostUserSetVringKick, flags, fdPayload[:], []int{kickFD})
	if needReply {
		if ack := f.recvUint64Reply(t, vhostUserSetVringKick); ack != 0 {
			t.Fatalf("set_vring_kick ack = %d, want 0", ack)
		}
	}
	if ack := f.sendVringState(t, vhostUserSetVringEnable, index, 1, needReply); ack != 0 {
		t.Fatalf("set_vring_enable ack = %d, want 0", ack)
	}

	return &testQueue{
		index:    index,
		size:     qSize,
		region:   reg,
		descOff:  descOff,
		availOff: availOff,
		usedOff:  usedOff,
		kickFD:   kickFD,
		callFD:   callFD,
		eventIdx: eventIdx,
	}
}
