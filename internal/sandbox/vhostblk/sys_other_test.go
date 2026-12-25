//go:build !linux

package vhostblk

func newEventFD() (int, error) {
	return -1, ErrUnsupported
}

func waitEventFD(fd int, timeoutMs int) (uint64, error) {
	return 0, ErrUnsupported
}

func newSharedMemFD(size int) (int, []byte, error) {
	return -1, nil, ErrUnsupported
}
