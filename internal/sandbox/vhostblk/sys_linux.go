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
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

const (
	platformSupported = true
	maxControlFDs     = 64
	scmRightsFDBytes  = 4
)

var immediateDeadline = time.Unix(1, 0)

func mmapRegion(fd int, offset, length uint64) (raw, data []byte, err error) {
	if length == 0 {
		return nil, nil, fmt.Errorf("%w: zero length", ErrInvalidMemory)
	}
	pageSize := uint64(os.Getpagesize())
	alignedOffset := offset &^ (pageSize - 1)
	delta := offset - alignedOffset
	mapLen := delta + length
	if mapLen < length || mapLen > uint64(math.MaxInt) {
		return nil, nil, fmt.Errorf("%w: mmap length overflow", ErrInvalidMemory)
	}
	raw, err = unix.Mmap(fd, int64(alignedOffset), int(mapLen), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, fmt.Errorf("mmap region: %w", err)
	}
	return raw, raw[delta : delta+length : delta+length], nil
}

func munmapRegion(raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	return unix.Munmap(raw)
}

func closeFD(fd int) {
	if fd >= 0 {
		_ = unix.Close(fd)
	}
}

func recvUnixMsg(conn *net.UnixConn, buf []byte) (int, []int, error) {
	oob := make([]byte, unix.CmsgSpace(maxControlFDs*scmRightsFDBytes))
	n, oobn, flags, _, err := conn.ReadMsgUnix(buf, oob)

	var fds []int
	keepFDs := false
	defer func() {
		if !keepFDs {
			closeFDs(fds)
		}
	}()

	if oobn > 0 {
		var parseErr error
		fds, parseErr = parseRightsFDs(oob[:oobn])
		if parseErr != nil {
			if err != nil {
				return 0, nil, err
			}
			return 0, nil, parseErr
		}
	}
	if flags&unix.MSG_CTRUNC != 0 {
		return 0, nil, fmt.Errorf("%w: truncated control message", ErrProtocol)
	}
	if err != nil {
		return 0, nil, err
	}
	if n == 0 && len(buf) > 0 {
		return 0, nil, io.EOF
	}
	keepFDs = true
	return n, fds, nil
}

func parseRightsFDs(oob []byte) ([]int, error) {
	cmsgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return nil, fmt.Errorf("%w: parse cmsg: %v", ErrProtocol, err)
	}
	var fds []int
	for _, cmsg := range cmsgs {
		if cmsg.Header.Level != unix.SOL_SOCKET || cmsg.Header.Type != unix.SCM_RIGHTS {
			continue
		}
		parsed, err := unix.ParseUnixRights(&cmsg)
		if err != nil {
			closeFDs(fds)
			return nil, fmt.Errorf("%w: parse rights: %v", ErrProtocol, err)
		}
		for _, fd := range parsed {
			unix.CloseOnExec(fd)
			fds = append(fds, fd)
		}
	}
	return fds, nil
}

func sendUnixMsg(conn *net.UnixConn, payload []byte, fds []int) error {
	var oob []byte
	if len(fds) > 0 {
		oob = unix.UnixRights(fds...)
	}
	sent := 0
	for sent < len(payload) || (len(payload) == 0 && len(oob) > 0) {
		n, _, err := conn.WriteMsgUnix(payload[sent:], oob, nil)
		if err != nil {
			return err
		}
		oob = nil
		if n == 0 {
			if len(payload) == 0 {
				return nil
			}
			return io.ErrShortWrite
		}
		sent += n
	}
	return nil
}

func signalEventFD(fd int) error {
	if fd < 0 {
		return nil
	}
	var val [8]byte
	binary.NativeEndian.PutUint64(val[:], 1)
	for {
		_, err := unix.Write(fd, val[:])
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.EAGAIN) {
			return nil
		}
		return err
	}
}

type kickWaiter struct {
	kickFile *os.File
	stopped  atomic.Bool

	kickFD int
	stopFD int
}

func openKickFile(kickFD int) *os.File {
	dupFD, err := unix.FcntlInt(uintptr(kickFD), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil
	}
	if err := unix.SetNonblock(dupFD, true); err != nil {
		closeFD(dupFD)
		return nil
	}
	f := os.NewFile(uintptr(dupFD), "vhost-kick")
	if f == nil {
		closeFD(dupFD)
		return nil
	}
	if err := f.SetReadDeadline(time.Time{}); err != nil {
		_ = f.Close()
		return nil
	}
	return f
}

func newKickWaiter(kickFD int) (*kickWaiter, error) {
	if kickFD < 0 {
		return nil, ErrInvalidArgument
	}
	if f := openKickFile(kickFD); f != nil {
		return &kickWaiter{
			kickFile: f,
			kickFD:   -1,
			stopFD:   -1,
		}, nil
	}

	stopFD, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		return nil, fmt.Errorf("create stop eventfd: %w", err)
	}
	return &kickWaiter{
		kickFD: kickFD,
		stopFD: stopFD,
	}, nil
}

func (w *kickWaiter) stop() {
	if w == nil {
		return
	}
	w.stopped.Store(true)
	if w.kickFile != nil {
		_ = w.kickFile.SetReadDeadline(immediateDeadline)
		return
	}
	if w.stopFD >= 0 {
		_ = signalEventFD(w.stopFD)
	}
}

func (w *kickWaiter) close() {
	if w == nil {
		return
	}
	if w.kickFile != nil {
		_ = w.kickFile.Close()
		w.kickFile = nil
	}
	if w.stopFD >= 0 {
		closeFD(w.stopFD)
		w.stopFD = -1
	}
}

func (w *kickWaiter) wait() (kicked, stopped bool, err error) {
	if w == nil || w.stopped.Load() {
		return false, true, nil
	}
	if w.kickFile != nil {
		return w.waitNetpoll()
	}
	return w.waitPoll()
}

func (w *kickWaiter) waitNetpoll() (kicked, stopped bool, err error) {
	var buf [8]byte
	if _, err := w.kickFile.Read(buf[:]); err != nil {
		if w.stopped.Load() || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, os.ErrClosed) {
			return false, true, nil
		}
		return false, true, err
	}
	if w.stopped.Load() {
		return false, true, nil
	}
	return true, false, nil
}

func (w *kickWaiter) waitPoll() (kicked, stopped bool, err error) {
	fds := []unix.PollFd{
		{Fd: int32(w.kickFD), Events: unix.POLLIN},
		{Fd: int32(w.stopFD), Events: unix.POLLIN},
	}
	for {
		n, err := unix.Poll(fds, -1)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return false, false, err
		}
		if n <= 0 {
			continue
		}
		if fds[1].Revents&(unix.POLLIN|unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return false, true, nil
		}
		if fds[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return false, true, nil
		}
		if fds[0].Revents&unix.POLLIN != 0 {
			if err := drainEventFD(w.kickFD); err != nil {
				return false, true, err
			}
			return true, false, nil
		}
	}
}

func drainEventFD(fd int) error {
	var buf [8]byte
	for {
		_, err := unix.Read(fd, buf[:])
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil && !errors.Is(err, unix.EAGAIN) {
			return err
		}
		return nil
	}
}
