//go:build !linux

package wschan

import (
	"context"
	"net"
)

const (
	vsockCIDAny   uint32 = 0xffffffff
	vsockCIDLocal uint32 = 1
	vsockCIDHost  uint32 = 2
)

func listenVsock(_, _ uint32) (net.Listener, error) {
	return nil, ErrVsockUnsupported
}

func dialVsock(_ context.Context, _, _ uint32) (net.Conn, error) {
	return nil, ErrVsockUnsupported
}
