//go:build unix

package bowlvs

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func dupClearCloexec(fd int, name string) (*os.File, error) {
	if fd < 0 {
		return nil, fmt.Errorf("%w: closed pre-bound descriptor %s", ErrInvalidConfig, name)
	}
	dupFD, err := unix.Dup(fd)
	if err != nil {
		return nil, fmt.Errorf("dup %s: %w", name, err)
	}
	if _, err := unix.FcntlInt(uintptr(dupFD), unix.F_SETFD, 0); err != nil {
		_ = unix.Close(dupFD)
		return nil, fmt.Errorf("clear cloexec %s: %w", name, err)
	}
	return os.NewFile(uintptr(dupFD), name), nil
}

func (p *PreBoundSockets) ExtraFiles() ([]*os.File, error) {
	specs := []struct {
		fd   int
		name string
	}{
		{fd: p.TCPv4FD, name: "bowlvs-tcp4-tproxy"},
		{fd: p.TCPv6FD, name: "bowlvs-tcp6-tproxy"},
		{fd: p.UDPv4DNSFD, name: "bowlvs-udp4-dns"},
		{fd: p.UDPv6DNSFD, name: "bowlvs-udp6-dns"},
	}

	files := make([]*os.File, 0, len(specs))
	for _, s := range specs {
		f, err := dupClearCloexec(s.fd, s.name)
		if err != nil {
			for _, open := range files {
				_ = open.Close()
			}
			return nil, err
		}
		files = append(files, f)
	}
	return files, nil
}

func (p *PreBoundSockets) Close() error {
	var errs []error
	closeOne := func(fd *int) {
		if *fd >= 0 {
			if err := unix.Close(*fd); err != nil && !errors.Is(err, unix.EBADF) {
				errs = append(errs, err)
			}
			*fd = -1
		}
	}
	closeOne(&p.TCPv4FD)
	closeOne(&p.TCPv6FD)
	closeOne(&p.UDPv4DNSFD)
	closeOne(&p.UDPv6DNSFD)
	return errors.Join(errs...)
}
