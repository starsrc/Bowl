//go:build !linux

package guestagent

import (
	"net"

	"github.com/starsrc/bowl/internal/guestproto"
)

func ListenPrivilegedVsock(port uint32) (net.Listener, error) {
	if err := guestproto.ValidatePrivilegedPort(port); err != nil {
		return nil, err
	}
	return nil, ErrUnsupportedOS
}
