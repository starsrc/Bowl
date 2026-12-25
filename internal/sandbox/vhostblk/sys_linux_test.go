//go:build linux

package vhostblk

import (
	"encoding/binary"
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func newEventFD() (int, error) {
	return unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
}

func waitEventFD(fd int, timeoutMs int) (uint64, error) {
	fds := []unix.PollFd{
		{Fd: int32(fd), Events: unix.POLLIN},
	}
	for {
		n, err := unix.Poll(fds, timeoutMs)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if n == 0 {
			return 0, errors.New("vhostblk: eventfd wait timeout")
		}
		var buf [8]byte
		rn, rerr := unix.Read(fd, buf[:])
		if errors.Is(rerr, unix.EINTR) {
			continue
		}
		if rerr != nil {
			return 0, rerr
		}
		if rn != 8 {
			return 0, io.ErrUnexpectedEOF
		}
		return binary.LittleEndian.Uint64(buf[:]), nil
	}
}

func newSharedMemFD(size int) (int, []byte, error) {
	fd, err := unix.MemfdCreate("vhostblk-test", unix.MFD_CLOEXEC)
	if err != nil {
		f, ferr := os.CreateTemp("", "vhostblk-mem-*")
		if ferr != nil {
			return -1, nil, ferr
		}
		_ = os.Remove(f.Name())
		dupFD, derr := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
		_ = f.Close()
		if derr != nil {
			return -1, nil, derr
		}
		fd = dupFD
	}
	if err := unix.Ftruncate(fd, int64(size)); err != nil {
		closeFD(fd)
		return -1, nil, err
	}
	raw, _, err := mmapRegion(fd, 0, uint64(size))
	if err != nil {
		closeFD(fd)
		return -1, nil, err
	}
	return fd, raw, nil
}
