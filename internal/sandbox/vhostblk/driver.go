package vhostblk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"
)

const (
	DefaultNumQueues    uint32 = 1
	DefaultMaxQueueSize uint16 = 256

	defaultSocketMode  os.FileMode = 0o600
	maxGlobalIOWorkers             = 1024
)

type driverConfig struct {
	numQueues          uint32
	maxQueueSize       uint16
	iopsPerSec         int64
	bytesPerSec        int64
	socketMode         os.FileMode
	socketGID          int
	hasSocketGID       bool
	logger             *slog.Logger
	slowBlockThreshold time.Duration
}

func (c driverConfig) normalized() driverConfig {
	if c.numQueues == 0 {
		c.numQueues = DefaultNumQueues
	}
	if c.maxQueueSize == 0 || c.maxQueueSize&(c.maxQueueSize-1) != 0 {
		c.maxQueueSize = DefaultMaxQueueSize
	}
	if c.socketMode == 0 {
		c.socketMode = defaultSocketMode
	}
	if c.logger == nil {
		c.logger = slog.New(slog.DiscardHandler)
	}
	return c
}

type Option func(*driverConfig)

func WithNumQueues(n uint32) Option {
	return func(cfg *driverConfig) {
		if n > 0 {
			cfg.numQueues = n
		}
	}
}

func WithMaxQueueSize(n uint16) Option {
	return func(cfg *driverConfig) {
		if n > 0 && n&(n-1) == 0 {
			cfg.maxQueueSize = n
		}
	}
}

func WithRateLimit(iopsPerSec, bytesPerSec int64) Option {
	return func(cfg *driverConfig) {
		if iopsPerSec >= 0 {
			cfg.iopsPerSec = iopsPerSec
		}
		if bytesPerSec >= 0 {
			cfg.bytesPerSec = bytesPerSec
		}
	}
}

func WithSocketMode(mode os.FileMode) Option {
	return func(cfg *driverConfig) {
		if mode.Perm() != 0 {
			cfg.socketMode = mode.Perm()
		}
	}
}

func WithSocketGID(gid int) Option {
	return func(cfg *driverConfig) {
		if gid >= 0 {
			cfg.socketGID = gid
			cfg.hasSocketGID = true
		}
	}
}

func WithLogger(logger *slog.Logger) Option {
	return func(cfg *driverConfig) {
		if logger != nil {
			cfg.logger = logger
		}
	}
}

func WithSlowBlockThreshold(d time.Duration) Option {
	return func(cfg *driverConfig) {
		if d >= 0 {
			cfg.slowBlockThreshold = d
		}
	}
}

type Driver struct {
	cfg   driverConfig
	ioSem chan struct{}
	stats driverStats
}

func NewDriver(opts ...Option) *Driver {
	cfg := driverConfig{
		numQueues:    DefaultNumQueues,
		maxQueueSize: DefaultMaxQueueSize,
		socketMode:   defaultSocketMode,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg = cfg.normalized()
	return &Driver{
		cfg:   cfg,
		ioSem: make(chan struct{}, maxGlobalIOWorkers),
	}
}

func (d *Driver) Stats() Stats {
	return d.stats.snapshot()
}

func (d *Driver) Serve(ctx context.Context, socketPath string, backend BlockBackend) (Server, error) {
	if !platformSupported {
		return nil, ErrUnsupported
	}
	if err := validateServeArgs(ctx, socketPath, backend); err != nil {
		return nil, err
	}
	cfg := d.cfg.normalized()
	ln, err := listenUnixSocket(socketPath, cfg)
	if err != nil {
		return nil, err
	}

	srvCtx, cancel := context.WithCancel(ctx)
	s := &udsServer{
		socketPath: socketPath,
		backend:    backend,
		cfg:        cfg,
		ioSem:      d.ioSem,
		stats:      &d.stats,
		ln:         ln,
		cancel:     cancel,
		done:       make(chan struct{}),
	}
	s.wg.Add(1)
	go s.acceptLoop(srvCtx)

	s.mu.Lock()
	s.stopAfter = context.AfterFunc(ctx, func() {
		_ = s.Close()
	})
	s.mu.Unlock()
	return s, nil
}

func validateServeArgs(ctx context.Context, socketPath string, backend BlockBackend) error {
	if socketPath == "" || backend == nil || backend.Size() < 0 {
		return ErrInvalidArgument
	}
	return ctx.Err()
}

func listenUnixSocket(socketPath string, cfg driverConfig) (*net.UnixListener, error) {
	fi, err := os.Lstat(socketPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("stat socket %s: %w", socketPath, err)
	}
	if err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%w: path exists and is not a socket", ErrInvalidArgument)
		}
		if err := os.Remove(socketPath); err != nil {
			return nil, fmt.Errorf("remove stale socket %s: %w", socketPath, err)
		}
	}

	addr := &net.UnixAddr{Name: socketPath, Net: "unix"}
	ln, err := net.ListenUnix("unix", addr)
	if err != nil {
		return nil, fmt.Errorf("listen unix %s: %w", socketPath, err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = ln.Close()
			_ = os.Remove(socketPath)
		}
	}()

	if err := os.Chmod(socketPath, cfg.socketMode); err != nil {
		return nil, fmt.Errorf("chmod socket %s: %w", socketPath, err)
	}
	if cfg.hasSocketGID {
		if err := os.Chown(socketPath, -1, cfg.socketGID); err != nil {
			return nil, fmt.Errorf("chown socket %s: %w", socketPath, err)
		}
	}
	committed = true
	return ln, nil
}

type udsServer struct {
	socketPath string
	backend    BlockBackend
	cfg        driverConfig
	ioSem      chan struct{}
	stats      *driverStats
	ln         *net.UnixListener
	cancel     context.CancelFunc

	mu         sync.Mutex
	closed     bool
	activeConn *net.UnixConn
	stopAfter  func() bool

	closeOnce sync.Once
	done      chan struct{}
	wg        sync.WaitGroup
}

var _ Server = (*udsServer)(nil)

func (s *udsServer) SocketPath() string {
	return s.socketPath
}

func (s *udsServer) Close() error {
	var err error
	s.closeOnce.Do(func() {
		defer close(s.done)
		s.mu.Lock()
		s.closed = true
		conn := s.activeConn
		stopAfter := s.stopAfter
		s.mu.Unlock()

		if stopAfter != nil {
			stopAfter()
		}
		s.cancel()
		err = s.ln.Close()
		if conn != nil {
			_ = conn.Close()
		}
		s.wg.Wait()
		if rmErr := os.Remove(s.socketPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) && err == nil {
			err = rmErr
		}
	})
	<-s.done
	return err
}

func (s *udsServer) acceptLoop(ctx context.Context) {
	defer s.wg.Done()
	for {
		conn, err := s.ln.AcceptUnix()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.activeConn = conn
		s.mu.Unlock()

		s.serveConn(ctx, conn)

		s.mu.Lock()
		if s.activeConn == conn {
			s.activeConn = nil
		}
		s.mu.Unlock()
		_ = conn.Close()
	}
}

func (s *udsServer) serveConn(ctx context.Context, conn *net.UnixConn) {
	sess := newSession(conn, s.backend, s.cfg, s.ioSem, s.stats)
	defer sess.close()
	for {
		if ctx.Err() != nil {
			return
		}
		hdr, payload, fds, err := readMessage(conn)
		if err != nil {
			return
		}
		if err := sess.handleMessage(hdr, payload, fds); err != nil {
			return
		}
	}
}
