//go:build !linux

package uffd

import "fmt"

func ListenUDS(socketPath string) (Listener, error) {
	_ = socketPath
	return nil, fmt.Errorf("%w: userfaultfd listener requires linux", ErrUnsupportedPlatform)
}

func allocPrivatePage(size uint64) (buf []byte, release func(), err error) {
	if size == 0 {
		return nil, func() {}, fmt.Errorf("%w: private page size must be positive", ErrInvalidConfig)
	}
	return make([]byte, size), func() {}, nil
}
