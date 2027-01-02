//go:build linux

package sandbox

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	uffdEventPagefault  uint8   = 0x12
	uffdMsgSize                 = 32
	uffdioCopyIoctl     uintptr = 0xC028AA03
	uffdioZeroPageIoctl uintptr = 0xC020AA04
	uffdMaxHandshake            = 64 << 10
	uffdMaxWorkers              = 16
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

type uffdPager struct {
	ln        *net.UnixListener
	wakeR     int
	wakeW     int
	cancel    context.CancelFunc
	closer    io.Closer
	closeOnce sync.Once
	closeErr  error
	wg        sync.WaitGroup
}

func startUFFDPager(sockPath string, src memPageSource) (*uffdPager, error) {
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sockPath, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("sandbox: listen uffd %s: %w", sockPath, err)
	}
	var pipeFDs [2]int
	if err := unix.Pipe2(pipeFDs[:], unix.O_NONBLOCK|unix.O_CLOEXEC); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("sandbox: create uffd wake pipe: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	closer, _ := src.(io.Closer)
	p := &uffdPager{
		ln:     ln,
		wakeR:  pipeFDs[0],
		wakeW:  pipeFDs[1],
		cancel: cancel,
		closer: closer,
	}
	p.wg.Go(func() { p.serve(ctx, src) })
	return p, nil
}

func (p *uffdPager) Close() error {
	p.closeOnce.Do(func() {
		p.cancel()
		_ = p.ln.Close()
		one := [1]byte{1}
		_, _ = unix.Write(p.wakeW, one[:])
		p.wg.Wait()
		var closeErr error
		if p.closer != nil {
			closeErr = p.closer.Close()
		}
		p.closeErr = errors.Join(closeErr, unix.Close(p.wakeR), unix.Close(p.wakeW))
	})
	return p.closeErr
}

func (p *uffdPager) serve(ctx context.Context, src memPageSource) {
	conn, err := p.ln.AcceptUnix()
	_ = p.ln.Close()
	if err != nil {
		return
	}
	defer conn.Close()

	stopDeadline := context.AfterFunc(ctx, func() { _ = conn.SetReadDeadline(time.Now()) })
	rc, err := conn.SyscallConn()
	if err != nil {
		stopDeadline()
		return
	}
	payloadBuf := make([]byte, uffdMaxHandshake)
	oobBuf := make([]byte, unix.CmsgSpace(4*4))
	var n, oobn, msgFlags int
	var recvErr error
	readErr := rc.Read(func(fd uintptr) bool {
		n, oobn, msgFlags, _, recvErr = unix.Recvmsg(int(fd), payloadBuf, oobBuf, unix.MSG_CMSG_CLOEXEC)
		return !errors.Is(recvErr, unix.EAGAIN) && !errors.Is(recvErr, unix.EWOULDBLOCK)
	})
	stopDeadline()

	var fds []int
	if cmsgs, parseErr := unix.ParseSocketControlMessage(oobBuf[:oobn]); parseErr == nil {
		for _, cmsg := range cmsgs {
			if rights, rErr := unix.ParseUnixRights(&cmsg); rErr == nil {
				fds = append(fds, rights...)
			}
		}
	}
	if readErr != nil || recvErr != nil || msgFlags&unix.MSG_CTRUNC != 0 || len(fds) != 1 {
		for _, fd := range fds {
			_ = unix.Close(fd)
		}
		return
	}
	uffdFD := fds[0]
	defer unix.Close(uffdFD)

	regions, err := parseUFFDRegions(payloadBuf[:n])
	if err != nil {
		return
	}
	if err := unix.SetNonblock(uffdFD, true); err != nil {
		return
	}

	var faultWG sync.WaitGroup
	defer faultWG.Wait()
	defer p.cancel()

	sem := make(chan struct{}, uffdMaxWorkers)
	var inFlightMu sync.Mutex
	inFlight := make(map[uint64]struct{})

	var msg [uffdMsgSize]byte
	pollFDs := []unix.PollFd{
		{Fd: int32(uffdFD), Events: unix.POLLIN},
		{Fd: int32(p.wakeR), Events: unix.POLLIN},
	}
	for {
		_, err := unix.Poll(pollFDs, -1)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil || pollFDs[1].Revents&unix.POLLIN != 0 || ctx.Err() != nil {
			return
		}
		if pollFDs[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return
		}
		if pollFDs[0].Revents&unix.POLLIN == 0 {
			continue
		}
		for {
			rn, err := unix.Read(uffdFD, msg[:])
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if errors.Is(err, unix.EAGAIN) {
				break
			}
			if err != nil || rn != uffdMsgSize {
				return
			}
			if msg[0] != uffdEventPagefault {
				continue
			}
			faultAddr := binary.NativeEndian.Uint64(msg[16:24])
			pageAddr, fileOff, pageSize, err := resolveUFFDFault(regions, faultAddr)
			if err != nil {
				return
			}

			inFlightMu.Lock()
			_, dup := inFlight[pageAddr]
			if !dup {
				inFlight[pageAddr] = struct{}{}
			}
			inFlightMu.Unlock()
			if dup {
				continue
			}

			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			faultWG.Go(func() {
				defer func() {
					inFlightMu.Lock()
					delete(inFlight, pageAddr)
					inFlightMu.Unlock()
					<-sem
				}()
				if !resolvePage(ctx, uffdFD, src, pageAddr, fileOff, pageSize) {
					p.cancel()
					one := [1]byte{1}
					_, _ = unix.Write(p.wakeW, one[:])
				}
			})
		}
	}
}

func resolvePage(ctx context.Context, uffdFD int, src memPageSource, pageAddr uint64, fileOff int64, pageSize uint64) bool {
	pageBuf := make([]byte, pageSize)
	nonZero, err := src.ReadMemPage(ctx, pageBuf, fileOff)
	if err != nil {
		return false
	}
	if nonZero || pageSize != 4096 {
		var pin runtime.Pinner
		pin.Pin(unsafe.SliceData(pageBuf))
		defer pin.Unpin()
		dst := pageAddr
		src := uint64(uintptr(unsafe.Pointer(unsafe.SliceData(pageBuf))))
		rem := pageSize
		for rem > 0 {
			arg := uffdioCopy{Dst: dst, Src: src, Len: rem}
			_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(uffdFD), uffdioCopyIoctl, uintptr(unsafe.Pointer(&arg)))
			if errno == unix.EEXIST || errno == unix.ESRCH {
				return true
			}
			if errno == unix.EAGAIN || errno == unix.EINTR {
				if errno == unix.EAGAIN && arg.Copy > 0 && uint64(arg.Copy) < rem {
					copied := uint64(arg.Copy)
					dst += copied
					src += copied
					rem -= copied
				}
				if ctx.Err() != nil {
					return false
				}
				runtime.Gosched()
				continue
			}
			return errno == 0 && arg.Copy == int64(rem)
		}
		return true
	}
	for {
		arg := uffdioZeroPage{
			Range: uffdioRange{Start: pageAddr, Len: pageSize},
		}
		_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(uffdFD), uffdioZeroPageIoctl, uintptr(unsafe.Pointer(&arg)))
		if errno == unix.EEXIST || errno == unix.ESRCH {
			return true
		}
		if errno == unix.EAGAIN || errno == unix.EINTR {
			if ctx.Err() != nil {
				return false
			}
			runtime.Gosched()
			continue
		}
		return errno == 0 && arg.Zeropage == int64(pageSize)
	}
}
