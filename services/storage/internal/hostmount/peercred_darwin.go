//go:build darwin

package hostmount

import (
	"net"

	"golang.org/x/sys/unix"
)

func readUnixPeerCred(conn *net.UnixConn) (peerCred, error) {
	rawConn, err := conn.SyscallConn()
	if err != nil {
		return peerCred{}, err
	}
	var (
		cred    peerCred
		sockErr error
	)
	ctrlErr := rawConn.Control(func(fd uintptr) {
		xucred, gErr := unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
		if gErr != nil {
			sockErr = gErr
			return
		}
		cred = peerCred{
			UID: xucred.Uid,
		}
		if len(xucred.Groups) > 0 {
			cred.GID = xucred.Groups[0]
		}
	})
	if ctrlErr != nil {
		return peerCred{}, ctrlErr
	}
	if sockErr != nil {
		return peerCred{}, sockErr
	}
	return cred, nil
}
