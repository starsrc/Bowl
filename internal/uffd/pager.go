package uffd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
)

type Config struct {
	SocketPath         string
	Listener           Listener
	PeerPolicy         PeerPolicy
	Layers             *LayerChain
	REAPRecorder       *REAPRecorder
	REAPOffsets        []uint64
	SeedREAPOffsets    []uint64
	InheritREAPOffsets bool
	REAPPath           string
	PerVMREAPMaxBytes  uint64
	GlobalBudget       *GlobalBudget
	PrefetchOp         Op
	DemandOp           Op
	MaxInvalidFaults   int
	Logger             *slog.Logger
	OnPanic            func(recovered any)
	OnPrefetchComplete func(Stats)
}

type Stats struct {
	DemandFaults          uint64
	DemandCopyOps         uint64
	DemandZeroOps         uint64
	PrefetchPages         uint64
	PrefetchMoveOps       uint64
	PrefetchCopyOps       uint64
	PrefetchZeroOps       uint64
	MoveFallbacks         uint64
	AlreadyMapped         uint64
	RejectedFaults        uint64
	RecoveredPanics       uint64
	PrefetchedBytes       uint64
	SeededREAPOffsets     uint64
	PrefetchLeaseReleased bool
}

type atomicStats struct {
	demandFaults          atomic.Uint64
	demandCopyOps         atomic.Uint64
	demandZeroOps         atomic.Uint64
	prefetchPages         atomic.Uint64
	prefetchMoveOps       atomic.Uint64
	prefetchCopyOps       atomic.Uint64
	prefetchZeroOps       atomic.Uint64
	moveFallbacks         atomic.Uint64
	alreadyMapped         atomic.Uint64
	rejectedFaults        atomic.Uint64
	recoveredPanics       atomic.Uint64
	prefetchedBytes       atomic.Uint64
	seededREAPOffsets     atomic.Uint64
	prefetchLeaseReleased atomic.Bool
}

func (s *atomicStats) snapshot() Stats {
	return Stats{
		DemandFaults:          s.demandFaults.Load(),
		DemandCopyOps:         s.demandCopyOps.Load(),
		DemandZeroOps:         s.demandZeroOps.Load(),
		PrefetchPages:         s.prefetchPages.Load(),
		PrefetchMoveOps:       s.prefetchMoveOps.Load(),
		PrefetchCopyOps:       s.prefetchCopyOps.Load(),
		PrefetchZeroOps:       s.prefetchZeroOps.Load(),
		MoveFallbacks:         s.moveFallbacks.Load(),
		AlreadyMapped:         s.alreadyMapped.Load(),
		RejectedFaults:        s.rejectedFaults.Load(),
		RecoveredPanics:       s.recoveredPanics.Load(),
		PrefetchedBytes:       s.prefetchedBytes.Load(),
		SeededREAPOffsets:     s.seededREAPOffsets.Load(),
		PrefetchLeaseReleased: s.prefetchLeaseReleased.Load(),
	}
}

type demandPriorityGate struct {
	mu     sync.Mutex
	active int
	zeroCh chan struct{}
}

func (g *demandPriorityGate) Enter() {
	g.mu.Lock()
	if g.active == 0 {
		g.zeroCh = make(chan struct{})
	}
	g.active++
	g.mu.Unlock()
}

func (g *demandPriorityGate) Leave() {
	g.mu.Lock()
	if g.active > 0 {
		g.active--
		if g.active == 0 && g.zeroCh != nil {
			close(g.zeroCh)
			g.zeroCh = nil
		}
	}
	g.mu.Unlock()
}

func (g *demandPriorityGate) WaitIfDemandActive(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		g.mu.Lock()
		ch := g.zeroCh
		g.mu.Unlock()
		if ch == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

type Pager struct {
	cfg             Config
	logger          *slog.Logger
	demandOp        Op
	prefetchOp      Op
	perVMMaxBytes   uint64
	reapOffsets     []uint64
	allocPrivate    func(size uint64) ([]byte, func(), error)
	moveUnsupported atomic.Bool

	mu       sync.Mutex
	started  bool
	closed   bool
	listener Listener
	backend  Backend
	lease    *BudgetLease
	cancel   context.CancelFunc
	runErr   error

	resolvedMu sync.Mutex
	resolved   map[uint64]struct{}

	stats            atomicStats
	prefetchDoneOnce sync.Once
	done             chan struct{}
}

func NewPager(cfg Config) (*Pager, error) {
	if cfg.Layers == nil {
		return nil, fmt.Errorf("%w: snapshot layer chain is required", ErrInvalidConfig)
	}
	if cfg.Listener == nil && strings.TrimSpace(cfg.SocketPath) == "" {
		return nil, fmt.Errorf("%w: either Listener or SocketPath is required", ErrInvalidConfig)
	}

	demandOp := cfg.DemandOp
	if demandOp == OpUnspecified {
		demandOp = OpCopy
	}
	if err := ValidateOp(demandOp); err != nil {
		return nil, err
	}
	if demandOp != OpCopy {
		return nil, fmt.Errorf("%w: demand faults only allow UFFDIO_COPY/UFFDIO_ZEROPAGE, got %s", ErrInvalidConfig, demandOp)
	}

	prefetchOp := cfg.PrefetchOp
	if prefetchOp == OpUnspecified {
		prefetchOp = OpMove
	}
	if err := ValidateOp(prefetchOp); err != nil {
		return nil, err
	}
	if prefetchOp != OpMove && prefetchOp != OpCopy {
		return nil, fmt.Errorf("%w: reap prefetch only allows UFFDIO_MOVE or UFFDIO_COPY, got %s", ErrInvalidConfig, prefetchOp)
	}

	perVMMaxBytes := cfg.PerVMREAPMaxBytes
	if perVMMaxBytes == 0 {
		perVMMaxBytes = DefaultPerVMREAPMaxBytes
	}

	reapOffsets := slices.Clone(cfg.REAPOffsets)
	if len(reapOffsets) == 0 && strings.TrimSpace(cfg.REAPPath) != "" {
		_, loaded, err := LoadREAPFile(cfg.REAPPath, perVMMaxBytes)
		if err != nil {
			return nil, err
		}
		reapOffsets = loaded
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	p := &Pager{
		cfg:           cfg,
		logger:        logger,
		demandOp:      demandOp,
		prefetchOp:    prefetchOp,
		perVMMaxBytes: perVMMaxBytes,
		reapOffsets:   reapOffsets,
		allocPrivate:  allocPrivatePage,
		listener:      cfg.Listener,
		resolved:      make(map[uint64]struct{}),
		done:          make(chan struct{}),
	}

	if cfg.REAPRecorder != nil {
		if len(cfg.SeedREAPOffsets) > 0 {
			cfg.REAPRecorder.SeedOffsets(cfg.SeedREAPOffsets)
		}
		if cfg.InheritREAPOffsets && len(reapOffsets) > 0 {
			cfg.REAPRecorder.SeedOffsets(reapOffsets)
		}
		p.stats.seededREAPOffsets.Store(uint64(cfg.REAPRecorder.SeededCount()))
	}

	return p, nil
}

func (p *Pager) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrPagerClosed
	}
	if p.started {
		p.mu.Unlock()
		return fmt.Errorf("%w: pager already started", ErrInvalidConfig)
	}

	ln := p.listener
	if ln == nil {
		var err error
		ln, err = ListenUDS(p.cfg.SocketPath)
		if err != nil {
			p.mu.Unlock()
			return err
		}
		p.listener = ln
	}

	runCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	p.lease = p.newLease()
	p.started = true
	p.mu.Unlock()

	go p.run(runCtx, ln)
	return nil
}

func (p *Pager) newLease() *BudgetLease {
	if p.cfg.GlobalBudget != nil {
		return p.cfg.GlobalBudget.NewVMLease(p.perVMMaxBytes)
	}
	return &BudgetLease{limit: p.perVMMaxBytes}
}

func (p *Pager) Done() <-chan struct{} {
	return p.done
}

func (p *Pager) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.runErr
}

func (p *Pager) Stats() Stats {
	return p.stats.snapshot()
}

func (p *Pager) Close() error {
	p.mu.Lock()
	p.closed = true
	started := p.started
	cancel := p.cancel
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	var errs []error
	if err := p.closeListener(); err != nil {
		errs = append(errs, err)
	}
	if err := p.closeBackend(); err != nil {
		errs = append(errs, err)
	}

	if started {
		<-p.done
	}

	p.releaseLease()
	return errors.Join(errs...)
}

func (p *Pager) setErr(err error) {
	if err == nil {
		return
	}
	p.mu.Lock()
	if p.runErr == nil {
		p.runErr = err
	}
	p.mu.Unlock()
}

func (p *Pager) closeListener() error {
	p.mu.Lock()
	ln := p.listener
	p.listener = nil
	p.mu.Unlock()
	if ln == nil {
		return nil
	}
	return ln.Close()
}

func (p *Pager) closeBackend() error {
	p.mu.Lock()
	b := p.backend
	p.backend = nil
	p.mu.Unlock()
	if b == nil {
		return nil
	}
	return b.Close()
}

func (p *Pager) releaseLease() {
	p.mu.Lock()
	lease := p.lease
	p.mu.Unlock()
	if lease != nil {
		lease.Release()
		p.stats.prefetchLeaseReleased.Store(true)
	}
}

func (p *Pager) completePrefetch() {
	p.releaseLease()
	p.prefetchDoneOnce.Do(func() {
		if p.cfg.OnPrefetchComplete != nil {
			func() {
				defer func() {
					_ = recover()
				}()
				p.cfg.OnPrefetchComplete(p.stats.snapshot())
			}()
		}
	})
}

func (p *Pager) triggerStop() {
	p.mu.Lock()
	cancel := p.cancel
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	_ = p.closeListener()
	_ = p.closeBackend()
}

func (p *Pager) handlePanic(role string, recovered any) {
	p.stats.recoveredPanics.Add(1)
	p.setErr(fmt.Errorf("uffd %s goroutine panic: %v", role, recovered))
	p.logger.Error("recovered uffd goroutine panic", "role", role, "panic", recovered)
	if p.cfg.OnPanic != nil {
		func() {
			defer func() {
				_ = recover()
			}()
			p.cfg.OnPanic(recovered)
		}()
	}
	p.triggerStop()
}

func (p *Pager) markPageResolved(fileOffset uint64) {
	p.resolvedMu.Lock()
	p.resolved[fileOffset] = struct{}{}
	p.resolvedMu.Unlock()
}

func (p *Pager) isPageResolved(fileOffset uint64) bool {
	p.resolvedMu.Lock()
	_, ok := p.resolved[fileOffset]
	p.resolvedMu.Unlock()
	return ok
}

func (p *Pager) run(ctx context.Context, ln Listener) {
	var childWG sync.WaitGroup
	stopWake := context.AfterFunc(ctx, func() {
		_ = p.closeListener()
		_ = p.closeBackend()
	})

	defer func() {
		if r := recover(); r != nil {
			p.handlePanic("pager", r)
		}
		stopWake()
		p.triggerStop()
		childWG.Wait()
		_ = p.closeBackend()
		_ = p.closeListener()
		p.releaseLease()
		close(p.done)
	}()

	res, err := ln.Accept(ctx, p.cfg.PeerPolicy)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, ErrPagerClosed) {
			p.setErr(err)
		}
		return
	}

	p.mu.Lock()
	if p.closed || ctx.Err() != nil {
		p.mu.Unlock()
		_ = res.Backend.Close()
		return
	}
	p.backend = res.Backend
	p.mu.Unlock()

	_ = p.closeListener()

	gate := &demandPriorityGate{}
	demandCh := make(chan FaultEvent, 256)

	childWG.Go(func() {
		defer close(demandCh)
		defer func() {
			if r := recover(); r != nil {
				p.handlePanic("event-reader", r)
			}
		}()
		p.runEventReader(ctx, res.Backend, gate, demandCh)
	})

	childWG.Go(func() {
		defer func() {
			if r := recover(); r != nil {
				p.handlePanic("demand-worker", r)
			}
		}()
		p.runDemandWorker(ctx, res.Backend, res.Regions, gate, demandCh)
	})

	if len(p.reapOffsets) > 0 {
		childWG.Go(func() {
			defer p.completePrefetch()
			defer func() {
				if r := recover(); r != nil {
					p.handlePanic("reap-prefetch", r)
				}
			}()
			p.runREAPPrefetch(ctx, res.Backend, res.Regions, gate)
		})
	} else {
		p.completePrefetch()
	}

	childWG.Wait()
}

func (p *Pager) runEventReader(ctx context.Context, backend Backend, gate *demandPriorityGate, demandCh chan<- FaultEvent) {
	for {
		ev, err := backend.ReadEvent(ctx)
		if err != nil {
			if !errors.Is(err, context.Canceled) && !errors.Is(err, ErrPagerClosed) {
				p.setErr(err)
			}
			p.triggerStop()
			return
		}
		if ev.Kind != EventPageFault {
			continue
		}
		gate.Enter()
		select {
		case demandCh <- ev:
		case <-ctx.Done():
			gate.Leave()
			return
		}
	}
}

func (p *Pager) runDemandWorker(ctx context.Context, backend Backend, regions *RegionTable, gate *demandPriorityGate, demandCh <-chan FaultEvent) {
	var buf []byte
	for ev := range demandCh {
		err := p.handleSingleDemandFault(ctx, backend, regions, gate, ev, &buf)
		if err != nil {
			if !errors.Is(err, context.Canceled) && !errors.Is(err, ErrPagerClosed) {
				p.setErr(err)
			}
			p.triggerStop()
			for range demandCh {
				gate.Leave()
			}
			return
		}
	}
}

func (p *Pager) handleSingleDemandFault(
	ctx context.Context,
	backend Backend,
	regions *RegionTable,
	gate *demandPriorityGate,
	ev FaultEvent,
	bufPtr *[]byte,
) error {
	defer gate.Leave()

	if err := ctx.Err(); err != nil {
		return err
	}

	fileOffset, pageSize, err := regions.ResolveFault(ev.Address)
	if err != nil {
		if errors.Is(err, ErrFaultOutOfBounds) || errors.Is(err, ErrUnalignedFault) {
			rejected := p.stats.rejectedFaults.Add(1)
			p.logger.Warn("rejected invalid uffd page fault", "addr", ev.Address, "err", err)
			if p.cfg.MaxInvalidFaults > 0 && rejected >= uint64(p.cfg.MaxInvalidFaults) {
				return fmt.Errorf("%w: exceeded max invalid faults (%d)", err, p.cfg.MaxInvalidFaults)
			}
			return nil
		}
		return err
	}

	if uint64(len(*bufPtr)) != pageSize {
		*bufPtr = make([]byte, pageSize)
	}
	buf := *bufPtr

	isZero, err := p.cfg.Layers.ReadPage(fileOffset, buf)
	if err != nil {
		return fmt.Errorf("read demand page offset=%d: %w", fileOffset, err)
	}

	if p.cfg.REAPRecorder != nil {
		p.cfg.REAPRecorder.Record(fileOffset)
	}

	if isZero {
		err = ExecuteOp(backend, OpZeroPage, ev.Address, nil, pageSize)
	} else {
		err = ExecuteOp(backend, p.demandOp, ev.Address, buf, pageSize)
	}
	if err != nil {
		if errors.Is(err, ErrPageAlreadyMapped) {
			p.stats.alreadyMapped.Add(1)
			p.markPageResolved(fileOffset)
			p.stats.demandFaults.Add(1)
			return nil
		}
		return err
	}

	p.markPageResolved(fileOffset)
	p.stats.demandFaults.Add(1)
	if isZero {
		p.stats.demandZeroOps.Add(1)
	} else {
		p.stats.demandCopyOps.Add(1)
	}
	return nil
}

func (p *Pager) runREAPPrefetch(ctx context.Context, backend Backend, regions *RegionTable, gate *demandPriorityGate) {
	p.mu.Lock()
	lease := p.lease
	p.mu.Unlock()

	for _, fileOffset := range p.reapOffsets {
		if err := gate.WaitIfDemandActive(ctx); err != nil {
			return
		}
		hostAddr, pageSize, ok := regions.HostAddrForFileOffset(fileOffset)
		if !ok {
			continue
		}
		if p.isPageResolved(fileOffset) {
			continue
		}
		if stop := p.prefetchPage(ctx, backend, gate, lease, fileOffset, hostAddr, pageSize); stop {
			return
		}
	}
}

func (p *Pager) prefetchPage(
	ctx context.Context,
	backend Backend,
	gate *demandPriorityGate,
	lease *BudgetLease,
	fileOffset, hostAddr, pageSize uint64,
) bool {
	if lease != nil && !lease.Acquire(pageSize) {
		return true
	}

	committed := false
	defer func() {
		if !committed {
			lease.Refund(pageSize)
		}
	}()

	privBuf, freeBuf, err := p.allocPrivate(pageSize)
	if err != nil {
		p.setErr(err)
		return true
	}
	defer freeBuf()

	isZero, readErr := p.readPrefetchPage(fileOffset, privBuf)
	if readErr != nil {
		if !errors.Is(readErr, context.Canceled) {
			p.logger.Warn("reap prefetch read error", "offset", fileOffset, "err", readErr)
		}
		return false
	}

	if err = gate.WaitIfDemandActive(ctx); err != nil {
		return true
	}
	if p.isPageResolved(fileOffset) {
		return false
	}

	installErr := p.installPrefetchPage(backend, hostAddr, pageSize, privBuf, isZero)
	if installErr != nil {
		if errors.Is(installErr, ErrPageAlreadyMapped) {
			p.stats.alreadyMapped.Add(1)
			p.markPageResolved(fileOffset)
			return false
		}
		if errors.Is(installErr, context.Canceled) || errors.Is(installErr, ErrPagerClosed) {
			return true
		}
		p.logger.Warn("reap prefetch install error", "addr", hostAddr, "err", installErr)
		return false
	}

	committed = true
	p.markPageResolved(fileOffset)
	p.stats.prefetchPages.Add(1)
	p.stats.prefetchedBytes.Add(pageSize)
	return false
}

func (p *Pager) readPrefetchPage(fileOffset uint64, buf []byte) (bool, error) {
	return p.cfg.Layers.ReadPage(fileOffset, buf)
}

func (p *Pager) installPrefetchPage(backend Backend, hostAddr, pageSize uint64, privBuf []byte, isZero bool) error {
	if isZero {
		if err := ExecuteOp(backend, OpZeroPage, hostAddr, nil, pageSize); err != nil {
			return err
		}
		p.stats.prefetchZeroOps.Add(1)
		return nil
	}

	if p.prefetchOp == OpMove && !p.moveUnsupported.Load() {
		err := ExecuteOp(backend, OpMove, hostAddr, privBuf, pageSize)
		if err == nil {
			p.stats.prefetchMoveOps.Add(1)
			return nil
		}
		if !isMoveUnsupportedError(err) {
			return err
		}
		if !p.moveUnsupported.Swap(true) {
			p.stats.moveFallbacks.Add(1)
		}
	}

	if err := ExecuteOp(backend, OpCopy, hostAddr, privBuf, pageSize); err != nil {
		return err
	}
	p.stats.prefetchCopyOps.Add(1)
	return nil
}

func isMoveUnsupportedError(err error) bool {
	return errors.Is(err, ErrMoveUnsupported) ||
		errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.EINVAL)
}
