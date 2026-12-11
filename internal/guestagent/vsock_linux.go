//go:build linux

package guestagent

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/guestproto"
)

type vsockAddr struct {
	cid  uint32
	port uint32
}

func (a vsockAddr) Network() string { return "vsock" }

func (a vsockAddr) String() string {
	return "vsock://" + strconv.FormatUint(uint64(a.cid), 10) + ":" + strconv.FormatUint(uint64(a.port), 10)
}

type vsockConn struct {
	file   *os.File
	local  vsockAddr
	remote vsockAddr
	once   sync.Once
}

func (c *vsockConn) Read(b []byte) (int, error)         { return c.file.Read(b) }
func (c *vsockConn) Write(b []byte) (int, error)        { return c.file.Write(b) }
func (c *vsockConn) LocalAddr() net.Addr                { return c.local }
func (c *vsockConn) RemoteAddr() net.Addr               { return c.remote }
func (c *vsockConn) SetDeadline(t time.Time) error      { return c.file.SetDeadline(t) }
func (c *vsockConn) SetReadDeadline(t time.Time) error  { return c.file.SetReadDeadline(t) }
func (c *vsockConn) SetWriteDeadline(t time.Time) error { return c.file.SetWriteDeadline(t) }

func (c *vsockConn) Close() error {
	var err error
	c.once.Do(func() {
		err = c.file.Close()
	})
	return err
}

type vsockListener struct {
	file *os.File
	addr vsockAddr
	once sync.Once
}

func ListenPrivilegedVsock(port uint32) (net.Listener, error) {
	if err := guestproto.ValidatePrivilegedPort(port); err != nil {
		return nil, err
	}
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("vsock socket: %w", err)
	}
	sa := &unix.SockaddrVM{CID: unix.VMADDR_CID_ANY, Port: port}
	if err := unix.Bind(fd, sa); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("vsock bind port %d: %w", port, err)
	}
	if err := unix.Listen(fd, unix.SOMAXCONN); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("vsock listen port %d: %w", port, err)
	}
	return &vsockListener{
		file: os.NewFile(uintptr(fd), "guestagent-vsock"),
		addr: vsockAddr{cid: unix.VMADDR_CID_ANY, port: port},
	}, nil
}

func (l *vsockListener) Accept() (net.Conn, error) {
	return acceptHostOnly(l.acceptRaw)
}

func (l *vsockListener) acceptRaw() (acceptedConn net.Conn, peerCID uint32, hasPeer bool, retErr error) {
	rawConn, err := l.file.SyscallConn()
	if err != nil {
		return nil, 0, false, err
	}
	var (
		nfd       int
		peerSA    unix.Sockaddr
		acceptErr error
	)
	readErr := rawConn.Read(func(fd uintptr) bool {
		connFD, sa, aErr := unix.Accept4(int(fd), unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
		if errors.Is(aErr, unix.EAGAIN) || errors.Is(aErr, unix.EWOULDBLOCK) || errors.Is(aErr, unix.EINTR) {
			return false
		}
		nfd = connFD
		peerSA = sa
		acceptErr = aErr
		return true
	})
	if readErr != nil {
		return nil, 0, false, readErr
	}
	if acceptErr != nil {
		return nil, 0, false, acceptErr
	}
	vm, ok := peerSA.(*unix.SockaddrVM)
	if !ok {
		_ = unix.Close(nfd)
		return nil, 0, false, nil
	}
	remote := vsockAddr{cid: vm.CID, port: vm.Port}
	conn := &vsockConn{
		file:   os.NewFile(uintptr(nfd), "guestagent-vsock-conn"),
		local:  l.addr,
		remote: remote,
	}
	return conn, vm.CID, true, nil
}

func (l *vsockListener) Close() error {
	var err error
	l.once.Do(func() {
		err = l.file.Close()
	})
	return err
}

func (l *vsockListener) Addr() net.Addr { return l.addr }
