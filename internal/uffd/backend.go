package uffd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

type EventKind uint8

const (
	EventPageFault EventKind = 0x12
	EventFork      EventKind = 0x13
	EventRemap     EventKind = 0x14
	EventRemove    EventKind = 0x15
	EventUnmap     EventKind = 0x16
)

const defaultHandshakeTimeout = 10 * time.Second

type FaultEvent struct {
	Kind    EventKind
	Address uint64
	Flags   uint64
}

type Backend interface {
	ReadEvent(ctx context.Context) (FaultEvent, error)
	Copy(dst uint64, src []byte) error
	ZeroPage(dst uint64, length uint64) error
	Move(dst uint64, src []byte) error
	Close() error
}

func ExecuteOp(backend Backend, op Op, dst uint64, src []byte, length uint64) error {
	if err := ValidateOp(op); err != nil {
		return err
	}
	if backend == nil {
		return fmt.Errorf("%w: nil uffd backend", ErrInvalidConfig)
	}
	switch op {
	case OpCopy:
		return backend.Copy(dst, src)
	case OpZeroPage:
		return backend.ZeroPage(dst, length)
	case OpMove:
		return backend.Move(dst, src)
	default:
		return fmt.Errorf("%w: unsupported op %s", ErrInvalidConfig, op)
	}
}

type HandshakeResult struct {
	Backend Backend
	Regions *RegionTable
	Peer    PeerCredentials
}

type Listener interface {
	Accept(ctx context.Context, policy PeerPolicy) (HandshakeResult, error)
	Close() error
}

type UDSOps struct {
	PeerCreds func(conn *net.UnixConn) (PeerCredentials, error)
	WrapFD    func(fd int) (Backend, error)
}

type udsListener struct {
	path   string
	ln     *net.UnixListener
	ops    UDSOps
	mu     sync.Mutex
	closed bool
}

func ListenUDSWithOps(socketPath string, ops UDSOps) (Listener, error) {
	trimmed := strings.TrimSpace(socketPath)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return nil, fmt.Errorf("%w: empty or invalid uffd socket path", ErrInvalidConfig)
	}
	if ops.PeerCreds == nil || ops.WrapFD == nil {
		return nil, fmt.Errorf("%w: uds ops require PeerCreds and WrapFD", ErrInvalidConfig)
	}

	if err := os.Remove(trimmed); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("remove stale uffd socket %q: %w", trimmed, err)
	}

	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: trimmed, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("listen uffd uds %q: %w", trimmed, err)
	}
	ln.SetUnlinkOnClose(false)

	if err = os.Chmod(trimmed, DefaultSocketMode); err != nil {
		_ = ln.Close()
		_ = os.Remove(trimmed)
		return nil, fmt.Errorf("chmod uffd uds %q to %04o: %w", trimmed, DefaultSocketMode, err)
	}

	return &udsListener{
		path: trimmed,
		ln:   ln,
		ops:  ops,
	}, nil
}

func (l *udsListener) Accept(ctx context.Context, policy PeerPolicy) (HandshakeResult, error) {
	if l == nil || l.ln == nil {
		return HandshakeResult{}, ErrPagerClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return HandshakeResult{}, err
	}

	stopWake := context.AfterFunc(ctx, func() {
		_ = l.ln.SetDeadline(time.Now())
	})
	defer func() {
		stopWake()
		_ = l.ln.SetDeadline(time.Time{})
	}()

	conn, err := l.ln.AcceptUnix()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return HandshakeResult{}, ctxErr
		}
		l.mu.Lock()
		closed := l.closed
		l.mu.Unlock()
		if closed {
			return HandshakeResult{}, ErrPagerClosed
		}
		return HandshakeResult{}, fmt.Errorf("%w: accept uffd uds: %w", ErrHandshakeFailed, err)
	}
	defer func() { _ = conn.Close() }()

	creds, err := l.ops.PeerCreds(conn)
	if err != nil {
		return HandshakeResult{}, fmt.Errorf("%w: read peer credentials: %w", ErrPeerAuthFailed, err)
	}
	if authErr := policy.ValidatePeer(creds); authErr != nil {
		return HandshakeResult{}, authErr
	}

	payload, uffdFD, err := readHandshakeMessage(ctx, conn)
	if err != nil {
		return HandshakeResult{}, err
	}

	regions, err := ParseMemoryRegions(payload)
	if err != nil {
		closeFD(uffdFD)
		return HandshakeResult{}, fmt.Errorf("%w: %w", ErrHandshakeFailed, err)
	}

	backend, err := l.ops.WrapFD(uffdFD)
	if err != nil {
		closeFD(uffdFD)
		return HandshakeResult{}, fmt.Errorf("%w: wrap uffd fd: %w", ErrHandshakeFailed, err)
	}

	return HandshakeResult{
		Backend: backend,
		Regions: regions,
		Peer:    creds,
	}, nil
}

func (l *udsListener) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	ln := l.ln
	path := l.path
	l.mu.Unlock()

	var errs []error
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, err)
		}
	}
	if path != "" {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
