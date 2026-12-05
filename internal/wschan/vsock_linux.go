//go:build linux

package wschan

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	vsockCIDAny   uint32 = unix.VMADDR_CID_ANY
	vsockCIDLocal uint32 = unix.VMADDR_CID_LOCAL
	vsockCIDHost  uint32 = unix.VMADDR_CID_HOST
)

type vsockAddr struct {
	cid  uint32
	port uint32
}

func (a vsockAddr) Network() string {
	return "vsock"
}

func (a vsockAddr) String() string {
	return "vsock://" + strconv.FormatUint(uint64(a.cid), 10) + ":" + strconv.FormatUint(uint64(a.port), 10)
}

type vsockConn struct {
	file         *os.File
	local        vsockAddr
	remote       vsockAddr
	hasRemoteCID bool
	once         sync.Once
}

var (
	_ net.Conn             = (*vsockConn)(nil)
	_ peerIdentityProvider = (*vsockConn)(nil)
)

func (c *vsockConn) PeerIdentity() (PeerIdentity, error) {
	if !c.hasRemoteCID {
		return PeerIdentity{}, ErrPeerMismatch
	}
	return PeerIdentity{
		HasCID: true,
		CID:    c.remote.cid,
	}, nil
}

func (c *vsockConn) Read(b []byte) (int, error) {
	return c.file.Read(b)
}

func (c *vsockConn) Write(b []byte) (int, error) {
	return c.file.Write(b)
}

func (c *vsockConn) Close() error {
	var err error
	c.once.Do(func() {
		err = c.file.Close()
	})
	return err
}

func (c *vsockConn) LocalAddr() net.Addr {
	return c.local
}

func (c *vsockConn) RemoteAddr() net.Addr {
	return c.remote
}

func (c *vsockConn) SetDeadline(t time.Time) error {
	return c.file.SetDeadline(t)
}

func (c *vsockConn) SetReadDeadline(t time.Time) error {
	return c.file.SetReadDeadline(t)
}

func (c *vsockConn) SetWriteDeadline(t time.Time) error {
	return c.file.SetWriteDeadline(t)
}

func getsocknameVsock(fd int, fallback vsockAddr) vsockAddr {
	gotSA, err := unix.Getsockname(fd)
	if err != nil {
		return fallback
	}
	vm, ok := gotSA.(*unix.SockaddrVM)
	if !ok {
		return fallback
	}
	return vsockAddr{cid: vm.CID, port: vm.Port}
}

type vsockListener struct {
	file *os.File
	addr vsockAddr
	once sync.Once
}

func listenVsock(cid, port uint32) (net.Listener, error) {
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("vsock socket: %w", err)
	}
	sa := &unix.SockaddrVM{CID: cid, Port: port}
	if err := unix.Bind(fd, sa); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("vsock bind: %w", err)
	}
	if err := unix.Listen(fd, unix.SOMAXCONN); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("vsock listen: %w", err)
	}
	localAddr := getsocknameVsock(fd, vsockAddr{cid: cid, port: port})
	return &vsockListener{
		file: os.NewFile(uintptr(fd), "vsock-listener"),
		addr: localAddr,
	}, nil
}

func (l *vsockListener) Accept() (net.Conn, error) {
	rawConn, err := l.file.SyscallConn()
	if err != nil {
		return nil, err
	}
	var (
		nfd       int
		peerSA    unix.Sockaddr
		acceptErr error
	)
	readErr := rawConn.Read(func(fd uintptr) bool {
		connFD, sa, err := unix.Accept4(int(fd), unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EINTR) {
			return false
		}
		nfd = connFD
		peerSA = sa
		acceptErr = err
		return true
	})
	if readErr != nil {
		return nil, readErr
	}
	if acceptErr != nil {
		return nil, acceptErr
	}
	localAddr := getsocknameVsock(nfd, l.addr)
	var (
		remoteAddr   vsockAddr
		hasRemoteCID bool
	)
	if vm, ok := peerSA.(*unix.SockaddrVM); ok {
		remoteAddr = vsockAddr{cid: vm.CID, port: vm.Port}
		hasRemoteCID = true
	} else if peerName, err := unix.Getpeername(nfd); err == nil {
		if vm, ok := peerName.(*unix.SockaddrVM); ok {
			remoteAddr = vsockAddr{cid: vm.CID, port: vm.Port}
			hasRemoteCID = true
		}
	}
	return &vsockConn{
		file:         os.NewFile(uintptr(nfd), "vsock-conn"),
		local:        localAddr,
		remote:       remoteAddr,
		hasRemoteCID: hasRemoteCID,
	}, nil
}

func (l *vsockListener) Close() error {
	var err error
	l.once.Do(func() {
		err = l.file.Close()
	})
	return err
}

func (l *vsockListener) Addr() net.Addr {
	return l.addr
}

func dialVsock(ctx context.Context, cid, port uint32) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("vsock socket: %w", err)
	}
	file := os.NewFile(uintptr(fd), "vsock-dial")
	closeFile := true
	defer func() {
		if closeFile {
			_ = file.Close()
		}
	}()

	if deadline, ok := ctx.Deadline(); ok {
		_ = file.SetWriteDeadline(deadline)
	}
	stopCancel := context.AfterFunc(ctx, func() {
		_ = file.SetWriteDeadline(time.Now())
	})
	defer stopCancel()

	err = unix.Connect(fd, &unix.SockaddrVM{CID: cid, Port: port})
	if err != nil && !errors.Is(err, unix.EINPROGRESS) {
		return nil, fmt.Errorf("vsock connect: %w", err)
	}
	if errors.Is(err, unix.EINPROGRESS) {
		rawConn, scErr := file.SyscallConn()
		if scErr != nil {
			return nil, scErr
		}
		waited := false
		var soErr int
		var optErr error
		writeErr := rawConn.Write(func(curFD uintptr) bool {
			if !waited {
				waited = true
				return false
			}
			soErr, optErr = unix.GetsockoptInt(int(curFD), unix.SOL_SOCKET, unix.SO_ERROR)
			return true
		})
		if writeErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, writeErr
		}
		if optErr != nil {
			return nil, optErr
		}
		if soErr != 0 {
			return nil, fmt.Errorf("vsock connect: %w", unix.Errno(soErr))
		}
	}
	_ = file.SetWriteDeadline(time.Time{})
	localAddr := getsocknameVsock(fd, vsockAddr{})
	closeFile = false
	return &vsockConn{
		file:         file,
		local:        localAddr,
		remote:       vsockAddr{cid: cid, port: port},
		hasRemoteCID: true,
	}, nil
}
