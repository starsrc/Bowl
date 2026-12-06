package uffd

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

type stubBackend struct {
	fd     int
	closed bool
}

func (b *stubBackend) ReadEvent(ctx context.Context) (FaultEvent, error) {
	<-ctx.Done()
	return FaultEvent{}, ctx.Err()
}

func (b *stubBackend) Copy(dst uint64, src []byte) error {
	_ = dst
	_ = src
	return nil
}

func (b *stubBackend) ZeroPage(dst, length uint64) error {
	_ = dst
	_ = length
	return nil
}

func (b *stubBackend) Move(dst uint64, src []byte) error {
	_ = dst
	_ = src
	return nil
}

func (b *stubBackend) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	if b.fd >= 0 {
		return unix.Close(b.fd)
	}
	return nil
}

func TestC6Step42_ExecuteOp_EnforcesBanOnContinueAndWriteProtect(t *testing.T) {
	b := &stubBackend{fd: -1}
	require.ErrorIs(t, ExecuteOp(b, OpContinue, 4096, nil, 4096), ErrForbiddenUFFDContinue)
	require.ErrorIs(t, ExecuteOp(b, OpWriteProtect, 4096, nil, 4096), ErrForbiddenUFFDWriteProtect)
	require.NoError(t, ExecuteOp(b, OpCopy, 4096, make([]byte, 4096), 4096))
	require.NoError(t, ExecuteOp(b, OpZeroPage, 4096, nil, 4096))
	require.NoError(t, ExecuteOp(b, OpMove, 4096, make([]byte, 4096), 4096))
}

func TestC6Step42_UDSHandshake_Enforces0600SocketModePeerCredsAndSCMRightsJSON(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "uffd-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "u.sock")

	injectedCreds := PeerCredentials{UID: 100001, GID: 100001, PID: 5555}
	ln, err := ListenUDSWithOps(sockPath, UDSOps{
		PeerCreds: func(_ *net.UnixConn) (PeerCredentials, error) {
			return injectedCreds, nil
		},
		WrapFD: func(fd int) (Backend, error) {
			return &stubBackend{fd: fd}, nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ln.Close()) })

	info, err := os.Stat(sockPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() {
		conn, dialErr := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
		if dialErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = conn.Write([]byte(`[]`))
	}()

	_, err = ln.Accept(ctx, PeerPolicy{UID: 100002, GID: 100001})
	require.ErrorIs(t, err, ErrPeerAuthFailed)

	pipeFDs := make([]int, 2)
	require.NoError(t, unix.Pipe(pipeFDs))
	defer func() {
		_ = unix.Close(pipeFDs[0])
		_ = unix.Close(pipeFDs[1])
	}()

	payload := []byte(`[{"base_host_virt_addr": 1073741824, "size": 8192, "offset": 0, "page_size_kib": 4}]`)
	sendErrCh := make(chan error, 1)
	go func() {
		conn, dialErr := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
		if dialErr != nil {
			sendErrCh <- dialErr
			return
		}
		defer func() { _ = conn.Close() }()
		oob := unix.UnixRights(pipeFDs[0])
		_, _, writeErr := conn.WriteMsgUnix(payload, oob, nil)
		sendErrCh <- writeErr
	}()

	res, err := ln.Accept(ctx, PeerPolicy{UID: 100001, GID: 100001, PID: 5555})
	require.NoError(t, err)
	require.NoError(t, <-sendErrCh)
	require.Equal(t, injectedCreds, res.Peer)
	require.NotNil(t, res.Backend)
	t.Cleanup(func() { require.NoError(t, res.Backend.Close()) })

	fileOff, pageSize, err := res.Regions.ResolveFault(1073741824 + 4096)
	require.NoError(t, err)
	require.Equal(t, uint64(4096), fileOff)
	require.Equal(t, uint64(4096), pageSize)

	require.NoError(t, ln.Close())
	_, statErr := os.Stat(sockPath)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestC6Step42_UDSHandshake_RejectsMissingOrMultipleSCMRightsFDsAndMalformedJSON(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "uffd-err-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "u.sock")

	policy := PeerPolicy{UID: 100001, GID: 100001}
	ln, err := ListenUDSWithOps(sockPath, UDSOps{
		PeerCreds: func(_ *net.UnixConn) (PeerCredentials, error) {
			return PeerCredentials{UID: 100001, GID: 100001, PID: 77}, nil
		},
		WrapFD: func(fd int) (Backend, error) {
			return &stubBackend{fd: fd}, nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ln.Close()) })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() {
		conn, dialErr := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
		if dialErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _, _ = conn.WriteMsgUnix([]byte(`[{"base_host_virt_addr": 4096, "size": 4096, "offset": 0, "page_size_kib": 4}]`), nil, nil)
	}()
	_, err = ln.Accept(ctx, policy)
	require.ErrorIs(t, err, ErrHandshakeFailed)

	pipeFDs := make([]int, 2)
	require.NoError(t, unix.Pipe(pipeFDs))
	defer func() {
		_ = unix.Close(pipeFDs[0])
		_ = unix.Close(pipeFDs[1])
	}()

	go func() {
		conn, dialErr := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
		if dialErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		oob := unix.UnixRights(pipeFDs[0], pipeFDs[1])
		_, _, _ = conn.WriteMsgUnix([]byte(`[{"base_host_virt_addr": 4096, "size": 4096, "offset": 0, "page_size_kib": 4}]`), oob, nil)
	}()
	_, err = ln.Accept(ctx, policy)
	require.ErrorIs(t, err, ErrHandshakeFailed)

	go func() {
		conn, dialErr := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
		if dialErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		oob := unix.UnixRights(pipeFDs[0])
		_, _, _ = conn.WriteMsgUnix([]byte(`not-json`), oob, nil)
	}()
	_, err = ln.Accept(ctx, policy)
	require.ErrorIs(t, err, ErrHandshakeFailed)
}
