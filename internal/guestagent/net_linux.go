//go:build linux

package guestagent

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

type linuxNetBootstrapOps struct{}

func defaultNetBootstrapOps() NetBootstrapOps {
	return linuxNetBootstrapOps{}
}

func openNetlinkRouteSocket() (int, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_ROUTE)
	if err != nil {
		return -1, err
	}
	sa := &unix.SockaddrNetlink{Family: unix.AF_NETLINK}
	if err := unix.Bind(fd, sa); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

func (linuxNetBootstrapOps) LookupInterfaceIndex(name string) (int, error) {
	fd, err := openNetlinkRouteSocket()
	if err != nil {
		return 0, fmt.Errorf("open netlink route socket: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()

	req := BuildGetLinkByNameNetlinkMessage(name, 1)
	if err := unix.Sendto(fd, req, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return 0, fmt.Errorf("send netlink getlink: %w", err)
	}

	buf := make([]byte, 4096)
	n, _, err := unix.Recvfrom(fd, buf, 0)
	if err != nil {
		return 0, fmt.Errorf("recv netlink getlink: %w", err)
	}

	ifIndex, errCode, err := ParseNetlinkLinkIndex(buf[:n])
	if err != nil {
		return 0, err
	}
	if errCode != 0 {
		errno := unix.Errno(-errCode)
		if errno == unix.ENODEV {
			return 0, ErrInterfaceNotFound
		}
		return 0, errno
	}
	return ifIndex, nil
}

func (linuxNetBootstrapOps) SendNetlink(req []byte) error {
	fd, err := openNetlinkRouteSocket()
	if err != nil {
		return fmt.Errorf("open netlink route socket: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()

	if err := unix.Sendto(fd, req, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return fmt.Errorf("send netlink message: %w", err)
	}

	buf := make([]byte, 4096)
	n, _, err := unix.Recvfrom(fd, buf, 0)
	if err != nil {
		return fmt.Errorf("recv netlink ack: %w", err)
	}

	code, err := ParseNetlinkAck(buf[:n])
	if err != nil {
		return err
	}
	if code == 0 || code == -int32(unix.EEXIST) {
		return nil
	}
	return unix.Errno(-code)
}

func (linuxNetBootstrapOps) WriteResolvConf(path string, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, content, 0o644)
}
