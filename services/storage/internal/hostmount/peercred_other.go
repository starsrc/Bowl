//go:build !linux && !darwin

package hostmount

import (
	"errors"
	"net"
)

var errPeerCredUnsupported = errors.New("unix peer credentials unsupported on this platform")

func readUnixPeerCred(_ *net.UnixConn) (peerCred, error) {
	return peerCred{}, errPeerCredUnsupported
}
