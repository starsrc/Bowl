package guestagent

import (
	"fmt"
	"net"
)

func validateHostVsockCID(cid uint32) error {
	if cid != VMAddrCIDHost {
		return fmt.Errorf("%w: got cid=%d", ErrUnauthorizedVsockPeer, cid)
	}
	return nil
}

func acceptHostOnly(acceptFn func() (conn net.Conn, cid uint32, hasCID bool, err error)) (net.Conn, error) {
	for {
		conn, cid, hasCID, err := acceptFn()
		if err != nil {
			return nil, err
		}
		if !hasCID || validateHostVsockCID(cid) != nil {
			if conn != nil {
				_ = conn.Close()
			}
			continue
		}
		return conn, nil
	}
}
