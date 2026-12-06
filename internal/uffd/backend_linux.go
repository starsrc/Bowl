//go:build linux

package uffd

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	uffdioCopyIoctl     uintptr = 0xC028AA03
	uffdioZeroPageIoctl uintptr = 0xC020AA04
	uffdioMoveIoctl     uintptr = 0xC028AA05
	uffdMsgSize                 = 32
)

type uffdioRange struct {
	Start uint64
	Len   uint64
}

type uffdioCopy struct {
	Dst  uint64
	Src  uint64
	Len  uint64
	Mode uint64
	Copy int64
}

type uffdioZeroPage struct {
	Range    uffdioRange
	Mode     uint64
	Zeropage int64
}

type uffdioMove struct {
	Dst  uint64
	Src  uint64
	Len  uint64
	Mode uint64
	Move int64
}

type uffdMsg struct {
	Event     uint8
	Reserved1 uint8
	Reserved2 uint16
	Reserved3 uint32
	Arg       [24]byte
}

func ListenUDS(socketPath string) (Listener, error) {
	return ListenUDSWithOps(socketPath, UDSOps{
		PeerCreds: readLinuxPeerCreds,
		WrapFD:    NewLinuxBackend,
	})
}

func readLinuxPeerCreds(conn *net.UnixConn) (PeerCredentials, error) {
	rawConn, err := conn.SyscallConn()
	if err != nil {
		return PeerCredentials{}, fmt.Errorf("syscall conn: %w", err)
	}
	var (
		ucred    *unix.Ucred
		sockErr  error
		credsOut PeerCredentials
	)
	ctrlErr := rawConn.Control(func(fd uintptr) {
		ucred, sockErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	})
	if ctrlErr != nil {
		return PeerCredentials{}, fmt.Errorf("rawConn control: %w", ctrlErr)
	}
	if sockErr != nil {
		return PeerCredentials{}, fmt.Errorf("getsockopt SO_PEERCRED: %w", sockErr)
	}
	credsOut = PeerCredentials{
		UID: ucred.Uid,
		GID: ucred.Gid,
		PID: ucred.Pid,
	}
	return credsOut, nil
}

type linuxBackend struct {
	opMu   sync.RWMutex
	wakeMu sync.Mutex
	closed atomic.Bool
	fd     int
	wakeR  int
	wakeW  int
}

func NewLinuxBackend(fd int) (Backend, error) {
	if fd < 0 {
		return nil, fmt.Errorf("%w: invalid uffd fd %d", ErrInvalidConfig, fd)
	}
	if err := unix.SetNonblock(fd, true); err != nil {
		return nil, fmt.Errorf("set uffd fd nonblock: %w", err)
	}
	var pipeFDs [2]int
	if err := unix.Pipe2(pipeFDs[:], unix.O_NONBLOCK|unix.O_CLOEXEC); err != nil {
		return nil, fmt.Errorf("create uffd wakeup pipe: %w", err)
	}
	return &linuxBackend{
		fd:    fd,
		wakeR: pipeFDs[0],
		wakeW: pipeFDs[1],
	}, nil
}

func (b *linuxBackend) wake() {
	b.wakeMu.Lock()
	defer b.wakeMu.Unlock()
	if b.wakeW < 0 {
		return
	}
	var one [1]byte
	one[0] = 1
	_, _ = unix.Write(b.wakeW, one[:])
}

func (b *linuxBackend) drainWake() {
	var buf [64]byte
	for {
		n, err := unix.Read(b.wakeR, buf[:])
		if n <= 0 || err != nil {
			return
		}
	}
}

func (b *linuxBackend) ReadEvent(ctx context.Context) (FaultEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	b.opMu.RLock()
	defer b.opMu.RUnlock()

	if b.closed.Load() {
		return FaultEvent{}, ErrPagerClosed
	}

	stopWake := context.AfterFunc(ctx, b.wake)
	defer stopWake()

	var raw [uffdMsgSize]byte
	for {
		if b.closed.Load() {
			return FaultEvent{}, ErrPagerClosed
		}
		if err := ctx.Err(); err != nil {
			return FaultEvent{}, err
		}

		pollFDs := []unix.PollFd{
			{Fd: int32(b.fd), Events: unix.POLLIN},
			{Fd: int32(b.wakeR), Events: unix.POLLIN},
		}
		_, err := unix.Poll(pollFDs, -1)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return FaultEvent{}, fmt.Errorf("poll uffd: %w", err)
		}
		if pollFDs[1].Revents&unix.POLLIN != 0 {
			b.drainWake()
			if b.closed.Load() {
				return FaultEvent{}, ErrPagerClosed
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return FaultEvent{}, ctxErr
			}
		}
		if pollFDs[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return FaultEvent{}, ErrPagerClosed
		}
		if pollFDs[0].Revents&unix.POLLIN == 0 {
			continue
		}

		n, readErr := unix.Read(b.fd, raw[:])
		if readErr != nil {
			if errors.Is(readErr, unix.EINTR) || errors.Is(readErr, unix.EAGAIN) {
				continue
			}
			return FaultEvent{}, fmt.Errorf("read uffd event: %w", readErr)
		}
		if n == 0 {
			return FaultEvent{}, ErrPagerClosed
		}
		if n != uffdMsgSize {
			return FaultEvent{}, fmt.Errorf("%w: short uffd event read %d", ErrHandshakeFailed, n)
		}
		return decodeLinuxUFFDMsg(raw[:]), nil
	}
}

func decodeLinuxUFFDMsg(raw []byte) FaultEvent {
	kind := EventKind(raw[0])
	ev := FaultEvent{Kind: kind}
	if kind == EventPageFault {
		ev.Flags = binary.NativeEndian.Uint64(raw[8:16])
		ev.Address = binary.NativeEndian.Uint64(raw[16:24])
	}
	return ev
}

func (b *linuxBackend) Copy(dst uint64, src []byte) error {
	if len(src) == 0 {
		return fmt.Errorf("%w: empty copy source buffer", ErrInvalidConfig)
	}
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	if b.closed.Load() {
		return ErrPagerClosed
	}

	arg := uffdioCopy{
		Dst: dst,
		Src: uint64(uintptr(unsafe.Pointer(unsafe.SliceData(src)))),
		Len: uint64(len(src)),
	}
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(b.fd), uffdioCopyIoctl, uintptr(unsafe.Pointer(&arg)))
	runtime.KeepAlive(src)
	if errno != 0 {
		if errno == unix.EEXIST {
			return ErrPageAlreadyMapped
		}
		return fmt.Errorf("ioctl UFFDIO_COPY dst=0x%x len=%d: %w", dst, len(src), errno)
	}
	return nil
}

func (b *linuxBackend) ZeroPage(dst, length uint64) error {
	if length == 0 {
		return fmt.Errorf("%w: zero length for UFFDIO_ZEROPAGE", ErrInvalidConfig)
	}
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	if b.closed.Load() {
		return ErrPagerClosed
	}

	arg := uffdioZeroPage{
		Range: uffdioRange{
			Start: dst,
			Len:   length,
		},
	}
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(b.fd), uffdioZeroPageIoctl, uintptr(unsafe.Pointer(&arg)))
	if errno != 0 {
		if errno == unix.EEXIST {
			return ErrPageAlreadyMapped
		}
		return fmt.Errorf("ioctl UFFDIO_ZEROPAGE dst=0x%x len=%d: %w", dst, length, errno)
	}
	return nil
}

func (b *linuxBackend) Move(dst uint64, src []byte) error {
	if len(src) == 0 {
		return fmt.Errorf("%w: empty move source buffer", ErrInvalidConfig)
	}
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	if b.closed.Load() {
		return ErrPagerClosed
	}

	arg := uffdioMove{
		Dst: dst,
		Src: uint64(uintptr(unsafe.Pointer(unsafe.SliceData(src)))),
		Len: uint64(len(src)),
	}
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(b.fd), uffdioMoveIoctl, uintptr(unsafe.Pointer(&arg)))
	runtime.KeepAlive(src)
	if errno != 0 {
		if errno == unix.EEXIST {
			return ErrPageAlreadyMapped
		}
		if errno == unix.ENOSYS || errno == unix.EINVAL {
			return fmt.Errorf("%w: %w", ErrMoveUnsupported, errno)
		}
		return fmt.Errorf("ioctl UFFDIO_MOVE dst=0x%x len=%d: %w", dst, len(src), errno)
	}
	return nil
}

func (b *linuxBackend) Close() error {
	if b == nil {
		return nil
	}
	if b.closed.Swap(true) {
		return nil
	}
	b.wake()

	b.opMu.Lock()
	defer b.opMu.Unlock()

	var errs []error
	b.wakeMu.Lock()
	if b.wakeW >= 0 {
		if err := unix.Close(b.wakeW); err != nil {
			errs = append(errs, err)
		}
		b.wakeW = -1
	}
	b.wakeMu.Unlock()
	if b.fd >= 0 {
		if err := unix.Close(b.fd); err != nil {
			errs = append(errs, err)
		}
		b.fd = -1
	}
	if b.wakeR >= 0 {
		if err := unix.Close(b.wakeR); err != nil {
			errs = append(errs, err)
		}
		b.wakeR = -1
	}
	return errors.Join(errs...)
}

func allocPrivatePage(size uint64) (buf []byte, release func(), err error) {
	if size == 0 {
		return nil, func() {}, fmt.Errorf("%w: private page size must be positive", ErrInvalidConfig)
	}
	buf, err = unix.Mmap(-1, 0, int(size), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
	if err != nil {
		return nil, func() {}, fmt.Errorf("mmap private reap buffer: %w", err)
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			_ = unix.Munmap(buf)
		})
	}
	return buf, release, nil
}
