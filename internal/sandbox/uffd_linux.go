//go:build linux

package sandbox

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"time"
	"unsafe"

	"github.com/starsrc/bowl/internal/env"
	"golang.org/x/sys/unix"
)

const (
	uffdEventPagefault  uint8   = 0x12
	uffdMsgSize                 = 32
	uffdioCopyIoctl     uintptr = 0xC028AA03
	uffdioZeroPageIoctl uintptr = 0xC020AA04
	uffdMaxHandshake            = 64 << 10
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
	ln     *net.UnixListener
	wakeR  int
	wakeW  int
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func startUFFDPager(sockPath string, snap *env.GoldenSnapshot) (*uffdPager, error) {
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
	p := &uffdPager{
		ln:     ln,
		wakeR:  pipeFDs[0],
		wakeW:  pipeFDs[1],
		cancel: cancel,
	}
	p.wg.Go(func() { p.serve(ctx, snap) })
	return p, nil
}

func (p *uffdPager) Close() error {
	p.cancel()
	_ = p.ln.Close()
	one := [1]byte{1}
	_, _ = unix.Write(p.wakeW, one[:])
	p.wg.Wait()
	return errors.Join(unix.Close(p.wakeR), unix.Close(p.wakeW))
}

func (p *uffdPager) serve(ctx context.Context, snap *env.GoldenSnapshot) {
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
	var n, oobn int
	var recvErr error
	readErr := rc.Read(func(fd uintptr) bool {
		n, oobn, _, _, recvErr = unix.Recvmsg(int(fd), payloadBuf, oobBuf, unix.MSG_CMSG_CLOEXEC)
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
	if readErr != nil || recvErr != nil || len(fds) != 1 {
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

	var msg [uffdMsgSize]byte
	var pageBuf []byte
	pollFDs := []unix.PollFd{
		{Fd: int32(uffdFD), Events: unix.POLLIN},
		{Fd: int32(p.wakeR), Events: unix.POLLIN},
	}
	for {
		_, err := unix.Poll(pollFDs, -1)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil || pollFDs[1].Revents&unix.POLLIN != 0 {
			return
		}
		if pollFDs[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return
		}
		if pollFDs[0].Revents&unix.POLLIN == 0 {
			continue
		}
		rn, err := unix.Read(uffdFD, msg[:])
		if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
			continue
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
		if uint64(len(pageBuf)) != pageSize {
			pageBuf = make([]byte, pageSize)
		}
		nonZero, err := snap.ReadMemPage(ctx, pageBuf, fileOff)
		if err != nil {
			return
		}
		if nonZero {
			arg := uffdioCopy{
				Dst: pageAddr,
				Src: uint64(uintptr(unsafe.Pointer(unsafe.SliceData(pageBuf)))),
				Len: pageSize,
			}
			for {
				_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(uffdFD), uffdioCopyIoctl, uintptr(unsafe.Pointer(&arg)))
				runtime.KeepAlive(pageBuf)
				if errno == unix.EAGAIN || errno == unix.EINTR {
					continue
				}
				if errno != 0 && errno != unix.EEXIST {
					return
				}
				break
			}
		} else {
			arg := uffdioZeroPage{
				Range: uffdioRange{Start: pageAddr, Len: pageSize},
			}
			for {
				_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(uffdFD), uffdioZeroPageIoctl, uintptr(unsafe.Pointer(&arg)))
				if errno == unix.EAGAIN || errno == unix.EINTR {
					continue
				}
				if errno != 0 && errno != unix.EEXIST {
					return
				}
				break
			}
		}
	}
}
