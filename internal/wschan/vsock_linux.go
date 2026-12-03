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
	localCID := cid
	localPort := port
	if gotSA, err := unix.Getsockname(fd); err == nil {
		if vm, ok := gotSA.(*unix.SockaddrVM); ok {
			localCID = vm.CID
			localPort = vm.Port
		}
	}
	return &vsockListener{
		file: os.NewFile(uintptr(fd), "vsock-listener"),
		addr: vsockAddr{cid: localCID, port: localPort},
	}, nil
}

func (l *vsockListener) Accept() (net.Conn, error) {
	rawConn, err := l.file.SyscallConn()
	if err != nil {
		return nil, err
	}
	var (
		nfd       int
		acceptErr error
	)
	readErr := rawConn.Read(func(fd uintptr) bool {
		connFD, _, err := unix.Accept4(int(fd), unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EINTR) {
			return false
		}
		nfd = connFD
		acceptErr = err
		return true
	})
	if readErr != nil {
		return nil, readErr
	}
	if acceptErr != nil {
		return nil, acceptErr
	}
	connFile := os.NewFile(uintptr(nfd), "vsock-conn")
	defer func() { _ = connFile.Close() }()
	return net.FileConn(connFile)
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
	defer func() { _ = file.Close() }()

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
		var soErr int
		var optErr error
		writeErr := rawConn.Write(func(curFD uintptr) bool {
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
	return net.FileConn(file)
}
