//go:build !linux

package vhostblk

import "net"

const platformSupported = false

func mmapRegion(fd int, offset, length uint64) (raw, data []byte, err error) {
	return nil, nil, ErrUnsupported
}

func munmapRegion(raw []byte) error {
	return nil
}

func closeFD(fd int) {}

func recvUnixMsg(conn *net.UnixConn, buf []byte) (int, []int, error) {
	return 0, nil, ErrUnsupported
}

func sendUnixMsg(conn *net.UnixConn, payload []byte, fds []int) error {
	return ErrUnsupported
}

func signalEventFD(fd int) error {
	return ErrUnsupported
}

type kickWaiter struct{}

func newKickWaiter(kickFD int) (*kickWaiter, error) {
	return nil, ErrUnsupported
}

func (*kickWaiter) stop() {}

func (*kickWaiter) close() {}

func (*kickWaiter) wait() (kicked, stopped bool, err error) {
	return false, true, ErrUnsupported
}
