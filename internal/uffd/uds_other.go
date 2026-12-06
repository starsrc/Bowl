//go:build !linux && !darwin

package uffd

import (
	"context"
	"fmt"
	"net"
)

func readHandshakeMessage(ctx context.Context, conn *net.UnixConn) (payload []byte, uffdFD int, err error) {
	_ = ctx
	_ = conn
	return nil, -1, fmt.Errorf("%w: uds SCM_RIGHTS handshake requires unix", ErrUnsupportedPlatform)
}

func closeFD(fd int) {
	_ = fd
}
