//go:build linux || darwin

package uffd

import (
	"context"
	"fmt"
	"net"
	"time"

	"golang.org/x/sys/unix"
)

func readHandshakeMessage(ctx context.Context, conn *net.UnixConn) (payload []byte, uffdFD int, err error) {
	deadline := time.Now().Add(defaultHandshakeTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if setErr := conn.SetReadDeadline(deadline); setErr != nil {
		return nil, -1, fmt.Errorf("%w: set handshake read deadline: %w", ErrHandshakeFailed, setErr)
	}
	stopWake := context.AfterFunc(ctx, func() {
		_ = conn.SetReadDeadline(time.Now())
	})
	defer stopWake()

	payloadBuf := make([]byte, DefaultMaxHandshakeBytes)
	oobBuf := make([]byte, unix.CmsgSpace(4*8))
	n, oobn, flags, _, err := conn.ReadMsgUnix(payloadBuf, oobBuf)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, -1, ctxErr
		}
		return nil, -1, fmt.Errorf("%w: read uffd handshake message: %w", ErrHandshakeFailed, err)
	}
	if flags&unix.MSG_TRUNC != 0 {
		closeAllRights(oobBuf[:oobn])
		return nil, -1, fmt.Errorf("%w: handshake payload truncated", ErrHandshakeFailed)
	}
	if flags&unix.MSG_CTRUNC != 0 {
		closeAllRights(oobBuf[:oobn])
		return nil, -1, fmt.Errorf("%w: handshake ancillary control message truncated", ErrHandshakeFailed)
	}

	cmsgs, err := unix.ParseSocketControlMessage(oobBuf[:oobn])
	if err != nil {
		return nil, -1, fmt.Errorf("%w: parse socket control message: %w", ErrHandshakeFailed, err)
	}

	var fds []int
	for _, cmsg := range cmsgs {
		rights, parseErr := unix.ParseUnixRights(&cmsg)
		if parseErr != nil {
			continue
		}
		fds = append(fds, rights...)
	}

	if len(fds) != 1 {
		for _, fd := range fds {
			_ = unix.Close(fd)
		}
		return nil, -1, fmt.Errorf("%w: expected exactly 1 uffd fd via SCM_RIGHTS, got %d", ErrHandshakeFailed, len(fds))
	}

	return payloadBuf[:n], fds[0], nil
}

func closeAllRights(oob []byte) {
	cmsgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return
	}
	for _, cmsg := range cmsgs {
		rights, parseErr := unix.ParseUnixRights(&cmsg)
		if parseErr != nil {
			continue
		}
		for _, fd := range rights {
			_ = unix.Close(fd)
		}
	}
}

func closeFD(fd int) {
	if fd >= 0 {
		_ = unix.Close(fd)
	}
}
