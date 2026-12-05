//go:build darwin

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
		xucred *unix.Xucred
		uidErr error
		pid    int
		pidErr error
	)
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		xucred, uidErr = unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
		pid, pidErr = unix.GetsockoptInt(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERPID)
	}); ctrlErr != nil {
		return PeerIdentity{}, fmt.Errorf("%w: %w", ErrPeerMismatch, ctrlErr)
	}
	if uidErr != nil || xucred == nil {
		return PeerIdentity{}, fmt.Errorf("%w: %w", ErrPeerMismatch, uidErr)
	}
	id := PeerIdentity{
		HasUID: true,
		UID:    xucred.Uid,
	}
	if pidErr == nil && pid > 0 {
		id.HasPID = true
		id.PID = int32(pid)
	}
	return id, nil
}
