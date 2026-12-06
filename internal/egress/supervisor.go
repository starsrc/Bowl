package egress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/starsrc/bowl/internal/bowlvs"
)

const (
	defaultSupervisorInitialBackoff  = 100 * time.Millisecond
	defaultSupervisorMaxBackoff      = 5 * time.Second
	defaultSupervisorShutdownTimeout = 5 * time.Second
	defaultSupervisorResyncTimeout   = 5 * time.Second
)

type ChildProcess interface {
	PID() int
	Wait() error
	SignalStop() error
	Kill() error
}

type SupervisorConfig struct {
	BinaryPath          string
	Args                []string
	Env                 []string
	EgressUID           uint32
	EgressGID           uint32
	PreBoundSockets     bowlvs.PreBoundSockets
	InitialBackoff      time.Duration
	MaxBackoff          time.Duration
	ShutdownTimeout     time.Duration
	Stderr              io.Writer
	Logger              *slog.Logger
	CA                  *MITMCA
	OnCanaryLeak        func(CanaryLeakEvent)
	OnHITLRequest       func(context.Context, HITLRequest) (HITLDecision, error)
	SpawnFunc           func(ctx context.Context) (ChildProcess, net.Conn, error)
	SpawnWithEventsFunc func(ctx context.Context) (ChildProcess, net.Conn, net.Conn, error)
}

type Supervisor struct {
	cfg SupervisorConfig

	mu           sync.Mutex
	started      bool
	closed       bool
	child        ChildProcess
	client       *IPCClient
	eventCancel  context.CancelFunc
	eventConn    net.Conn
	childPID     atomic.Int64
	restartCount atomic.Uint64

	slotMu sync.Mutex
	slots  map[string]*SlotBinding

	stopCh     chan struct{}
	monitorEnd chan struct{}
	closeOnce  sync.Once
}

func NewSupervisor(cfg SupervisorConfig) (*Supervisor, error) {
	if cfg.InitialBackoff <= 0 {
		cfg.InitialBackoff = defaultSupervisorInitialBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultSupervisorMaxBackoff
	}
	if cfg.MaxBackoff < cfg.InitialBackoff {
		cfg.MaxBackoff = cfg.InitialBackoff
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = defaultSupervisorShutdownTimeout
	}
	if len(cfg.Args) == 0 {
		cfg.Args = []string{"egress"}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.SpawnFunc == nil && cfg.SpawnWithEventsFunc == nil {
		if cfg.EgressUID == 0 || cfg.EgressGID == 0 {
			return nil, fmt.Errorf("%w: egress uid/gid must be non-zero", ErrInvalidConfig)
		}
	}
	return &Supervisor{
		cfg:        cfg,
		slots:      make(map[string]*SlotBinding),
		stopCh:     make(chan struct{}),
		monitorEnd: make(chan struct{}),
	}, nil
}

func (s *Supervisor) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrSupervisorClosed
	}
	if s.started {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	proc, client, evCancel, evConn, err := s.spawnAndSync(ctx)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		if evCancel != nil {
			evCancel()
		}
		if evConn != nil {
			_ = evConn.Close()
		}
		_ = client.Close()
		_ = proc.Kill()
		_ = proc.Wait()
		return ErrSupervisorClosed
	}
	s.started = true
	s.child = proc
	s.client = client
	s.eventCancel = evCancel
	s.eventConn = evConn
	s.childPID.Store(int64(proc.PID()))
	s.mu.Unlock()

	go s.monitorLoop(proc)
	return nil
}

func (s *Supervisor) spawnAndSync(ctx context.Context) (ChildProcess, *IPCClient, context.CancelFunc, net.Conn, error) {
	var (
		proc      ChildProcess
		ipcConn   net.Conn
		eventConn net.Conn
		err       error
	)
	switch {
	case s.cfg.SpawnWithEventsFunc != nil:
		proc, ipcConn, eventConn, err = s.cfg.SpawnWithEventsFunc(ctx)
	case s.cfg.SpawnFunc != nil:
		proc, ipcConn, err = s.cfg.SpawnFunc(ctx)
	default:
		proc, ipcConn, eventConn, err = spawnPlatformChild(ctx, s.cfg)
	}
	if err != nil {
		return nil, nil, nil, nil, err
	}

	var eventCancel context.CancelFunc
	if eventConn != nil {
		var eventCtx context.Context
		eventCtx, eventCancel = context.WithCancel(context.Background())
		evSrv := NewEventServer(EventServerOptions{
			OnCanaryLeak:  s.cfg.OnCanaryLeak,
			OnHITLRequest: s.cfg.OnHITLRequest,
			Logger:        s.cfg.Logger,
		})
		go func() {
			if evErr := evSrv.ServeConn(eventCtx, eventConn); evErr != nil {
				s.cfg.Logger.Debug("egress event channel closed with error", "error", evErr)
			}
		}()
	}

	cleanupOnErr := func() {
		if eventCancel != nil {
			eventCancel()
		}
		if eventConn != nil {
			_ = eventConn.Close()
		}
	}

	client := NewIPCClient(ipcConn)
	syncCtx, cancel := context.WithTimeout(ctx, defaultSupervisorResyncTimeout)
	defer cancel()

	if s.cfg.CA != nil {
		certPEM := s.cfg.CA.CertPEM()
		keyPEM := s.cfg.CA.KeyPEM()
		setCAErr := client.SetCA(syncCtx, certPEM, keyPEM)
		clear(keyPEM)
		if setCAErr != nil {
			cleanupOnErr()
			_ = client.Close()
			_ = proc.Kill()
			_ = proc.Wait()
			return nil, nil, nil, nil, fmt.Errorf("initial egress set_ca failed: %w", setCAErr)
		}
	}

	snapshot := s.snapshotBindings()
	if err := client.ResyncSlots(syncCtx, snapshot); err != nil {
		cleanupOnErr()
		_ = client.Close()
		_ = proc.Kill()
		_ = proc.Wait()
		return nil, nil, nil, nil, fmt.Errorf("initial egress resync failed: %w", err)
	}
	return proc, client, eventCancel, eventConn, nil
}

func (s *Supervisor) monitorLoop(proc ChildProcess) {
	defer close(s.monitorEnd)

	cur := proc
	backoff := s.cfg.InitialBackoff

	for {
		waitErr := cur.Wait()

		select {
		case <-s.stopCh:
			return
		default:
		}

		s.cfg.Logger.Warn("egress child exited unexpectedly; scheduling restart", "pid", cur.PID(), "error", waitErr, "backoff", backoff)

		s.mu.Lock()
		if s.client != nil {
			_ = s.client.Close()
			s.client = nil
		}
		if s.eventCancel != nil {
			s.eventCancel()
			s.eventCancel = nil
		}
		if s.eventConn != nil {
			_ = s.eventConn.Close()
			s.eventConn = nil
		}
		s.child = nil
		s.childPID.Store(0)
		s.mu.Unlock()

		for {
			timer := time.NewTimer(backoff)
			select {
			case <-s.stopCh:
				timer.Stop()
				return
			case <-timer.C:
			}

			nextProc, nextClient, nextEvCancel, nextEvConn, err := s.spawnAndSync(context.Background())
			if err != nil {
				s.cfg.Logger.Error("egress child restart failed", "error", err, "next_backoff", min(backoff*2, s.cfg.MaxBackoff))
				backoff = min(backoff*2, s.cfg.MaxBackoff)
				continue
			}

			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				if nextEvCancel != nil {
					nextEvCancel()
				}
				if nextEvConn != nil {
					_ = nextEvConn.Close()
				}
				_ = nextClient.Close()
				_ = nextProc.Kill()
				_ = nextProc.Wait()
				return
			}
			s.child = nextProc
			s.client = nextClient
			s.eventCancel = nextEvCancel
			s.eventConn = nextEvConn
			s.childPID.Store(int64(nextProc.PID()))
			s.mu.Unlock()

			s.restartCount.Add(1)
			backoff = s.cfg.InitialBackoff
			cur = nextProc
			break
		}
	}
}

func (s *Supervisor) ChildPID() int {
	return int(s.childPID.Load())
}

func (s *Supervisor) RestartCount() uint64 {
	return s.restartCount.Load()
}

func bindingKey(ipv4, ipv6, uid string) string {
	if v := strings.TrimSpace(ipv4); v != "" {
		return "v4:" + v
	}
	if v := strings.TrimSpace(ipv6); v != "" {
		return "v6:" + v
	}
	return "uid:" + strings.TrimSpace(uid)
}

func (s *Supervisor) snapshotBindings() []SlotBinding {
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	out := make([]SlotBinding, 0, len(s.slots))
	for _, b := range s.slots {
		out = append(out, cloneSlotBinding(*b))
	}
	return out
}

func cloneSlotBinding(b SlotBinding) SlotBinding {
	b.Secrets = cloneSecretBindings(b.Secrets)
	b.HITLRules = cloneHITLRules(b.HITLRules)
	return b
}

func (s *Supervisor) activeClient() (*IPCClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrSupervisorClosed
	}
	if s.client == nil {
		return nil, ErrIPCClosed
	}
	return s.client, nil
}

func (s *Supervisor) UpsertSlot(ctx context.Context, binding SlotBinding) error {
	client, err := s.activeClient()
	if err != nil {
		return err
	}
	if err := client.UpsertSlot(ctx, binding); err != nil {
		return err
	}
	s.slotMu.Lock()
	bCopy := cloneSlotBinding(binding)
	k := bindingKey(binding.SlotIPv4, binding.SlotIPv6, binding.SandboxInstanceUID)
	if prev, ok := s.slots[k]; ok {
		zeroizeSecretBindings(prev.Secrets)
	}
	s.slots[k] = &bCopy
	s.slotMu.Unlock()
	return nil
}

func (s *Supervisor) BatchUpsertSlots(ctx context.Context, bindings []SlotBinding) error {
	client, err := s.activeClient()
	if err != nil {
		return err
	}
	if err := client.BatchUpsertSlots(ctx, bindings); err != nil {
		return err
	}
	s.slotMu.Lock()
	for i := range bindings {
		bCopy := cloneSlotBinding(bindings[i])
		k := bindingKey(bCopy.SlotIPv4, bCopy.SlotIPv6, bCopy.SandboxInstanceUID)
		if prev, ok := s.slots[k]; ok {
			zeroizeSecretBindings(prev.Secrets)
		}
		s.slots[k] = &bCopy
	}
	s.slotMu.Unlock()
	return nil
}

func (s *Supervisor) DeregisterSlot(ctx context.Context, req DeregisterSlotRequest) error {
	client, err := s.activeClient()
	if err != nil {
		return err
	}
	if err := client.DeregisterSlot(ctx, req); err != nil {
		return err
	}
	s.slotMu.Lock()
	key := bindingKey(req.SlotIPv4, req.SlotIPv6, req.SandboxInstanceUID)
	if existing, ok := s.slots[key]; ok {
		zeroizeSecretBindings(existing.Secrets)
		delete(s.slots, key)
	}
	for k, existing := range s.slots {
		if (req.SlotIPv4 != "" && existing.SlotIPv4 == req.SlotIPv4) ||
			(req.SlotIPv6 != "" && existing.SlotIPv6 == req.SlotIPv6) {
			zeroizeSecretBindings(existing.Secrets)
			delete(s.slots, k)
		}
	}
	s.slotMu.Unlock()
	return nil
}

func (s *Supervisor) GetDenialStats(ctx context.Context, sandboxInstanceUID string) ([]DenialStats, error) {
	client, err := s.activeClient()
	if err != nil {
		return nil, err
	}
	return client.GetDenialStats(ctx, sandboxInstanceUID)
}

func (s *Supervisor) Close(ctx context.Context) error {
	var (
		wasStarted  bool
		proc        ChildProcess
		client      *IPCClient
		eventCancel context.CancelFunc
		eventConn   net.Conn
	)
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		wasStarted = s.started
		proc = s.child
		client = s.client
		eventCancel = s.eventCancel
		eventConn = s.eventConn
		s.child = nil
		s.client = nil
		s.eventCancel = nil
		s.eventConn = nil
		s.childPID.Store(0)
		s.mu.Unlock()
		close(s.stopCh)
	})

	if !wasStarted {
		return nil
	}

	var errs []error
	if eventCancel != nil {
		eventCancel()
	}
	if eventConn != nil {
		if err := eventConn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, err)
		}
	}
	if client != nil {
		if err := client.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if proc != nil {
		_ = proc.SignalStop()
	}

	timeout := s.cfg.ShutdownTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if rem := time.Until(deadline); rem > 0 && rem < timeout {
			timeout = rem
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-s.monitorEnd:
	case <-timer.C:
		if proc != nil {
			_ = proc.Kill()
		}
		<-s.monitorEnd
	case <-ctx.Done():
		if proc != nil {
			_ = proc.Kill()
		}
		<-s.monitorEnd
		errs = append(errs, ctx.Err())
	}
	return errors.Join(errs...)
}
