//go:build linux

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
		ucred, gErr := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if gErr != nil {
			sockErr = gErr
			return
		}
		cred = peerCred{
			UID: ucred.Uid,
			GID: ucred.Gid,
			PID: ucred.Pid,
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
