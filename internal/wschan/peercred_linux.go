//go:build linux

package wschan

import (
	"fmt"
	"net"

	"golang.org/x/sys/unix"
)

func unixPeerIdentity(uc *net.UnixConn) (PeerIdentity, error) {
	if uc == nil {
		return PeerIdentity{}, ErrPeerMismatch
	}
	rawConn, err := uc.SyscallConn()
	if err != nil {
		return PeerIdentity{}, fmt.Errorf("%w: %w", ErrPeerMismatch, err)
	}
	var (
		ucred  *unix.Ucred
		optErr error
	)
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		ucred, optErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); ctrlErr != nil {
		return PeerIdentity{}, fmt.Errorf("%w: %w", ErrPeerMismatch, ctrlErr)
	}
	if optErr != nil || ucred == nil {
		return PeerIdentity{}, fmt.Errorf("%w: %w", ErrPeerMismatch, optErr)
	}
	return PeerIdentity{
		HasUID: true,
		UID:    ucred.Uid,
		HasPID: ucred.Pid > 0,
		PID:    ucred.Pid,
	}, nil
}
