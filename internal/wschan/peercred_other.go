//go:build !linux && !darwin

package wschan

import "net"

func unixPeerIdentity(_ *net.UnixConn) (PeerIdentity, error) {
	return PeerIdentity{}, nil
}
