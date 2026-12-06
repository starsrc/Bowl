package uffd

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type recordedOp struct {
	op     Op
	dst    uint64
	length uint64
	data   []byte
}

type fakeBackend struct {
	mu          sync.Mutex
	events      chan FaultEvent
	closedCh    chan struct{}
	closed      atomic.Bool
	ops         []recordedOp
	mapped      map[uint64]recordedOp
	moveErr     error
	moveCalls   atomic.Int64
	onOp        func(op Op, dst uint64)
	opNotifyCh  chan recordedOp
	panicOnCopy bool
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		events:     make(chan FaultEvent, 64),
		closedCh:   make(chan struct{}),
		mapped:     make(map[uint64]recordedOp),
		opNotifyCh: make(chan recordedOp, 128),
	}
}

func (b *fakeBackend) pushFault(addr uint64) {
	b.events <- FaultEvent{Kind: EventPageFault, Address: addr}
}

func (b *fakeBackend) ReadEvent(ctx context.Context) (FaultEvent, error) {
	select {
	case <-ctx.Done():
		return FaultEvent{}, ctx.Err()
	case <-b.closedCh:
		return FaultEvent{}, ErrPagerClosed
	case ev := <-b.events:
		return ev, nil
	}
}

func (b *fakeBackend) Copy(dst uint64, src []byte) error {
	if b.panicOnCopy {
		panic("injected backend copy panic")
	}
	if b.onOp != nil {
		b.onOp(OpCopy, dst)
	}
	return b.record(OpCopy, dst, uint64(len(src)), src)
}

func (b *fakeBackend) ZeroPage(dst, length uint64) error {
	if b.onOp != nil {
		b.onOp(OpZeroPage, dst)
	}
	return b.record(OpZeroPage, dst, length, nil)
}

func (b *fakeBackend) Move(dst uint64, src []byte) error {
	b.moveCalls.Add(1)
	if b.onOp != nil {
		b.onOp(OpMove, dst)
	}
	if b.moveErr != nil {
		return b.moveErr
	}
	return b.record(OpMove, dst, uint64(len(src)), src)
}

func (b *fakeBackend) record(op Op, dst, length uint64, src []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.mapped[dst]; exists {
		return ErrPageAlreadyMapped
	}
	var copied []byte
	if len(src) > 0 {
		copied = append([]byte(nil), src...)
	}
	rec := recordedOp{op: op, dst: dst, length: length, data: copied}
	b.ops = append(b.ops, rec)
	b.mapped[dst] = rec
	select {
	case b.opNotifyCh <- rec:
	default:
	}
	return nil
}

func (b *fakeBackend) Close() error {
	if !b.closed.Swap(true) {
		close(b.closedCh)
	}
	return nil
}

func (b *fakeBackend) Ops() []recordedOp {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]recordedOp, len(b.ops))
	copy(out, b.ops)
	return out
}

func (b *fakeBackend) Mapped(dst uint64) (recordedOp, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.mapped[dst]
	return rec, ok
}

type fakeListener struct {
	res      HandshakeResult
	acceptCh chan struct{}
	closed   atomic.Bool
	block    bool
	blockCh  chan struct{}
}

func newFakeListener(backend Backend, regions *RegionTable) *fakeListener {
	return &fakeListener{
		res: HandshakeResult{
			Backend: backend,
			Regions: regions,
			Peer:    PeerCredentials{UID: 100001, GID: 100001, PID: 101},
		},
		acceptCh: make(chan struct{}),
		blockCh:  make(chan struct{}),
	}
}

func (l *fakeListener) Accept(ctx context.Context, policy PeerPolicy) (HandshakeResult, error) {
	if l.block {
		select {
		case <-ctx.Done():
			return HandshakeResult{}, ctx.Err()
		case <-l.blockCh:
			return HandshakeResult{}, ErrPagerClosed
		}
	}
	if err := policy.ValidatePeer(l.res.Peer); err != nil {
		return HandshakeResult{}, err
	}
	return l.res, nil
}

func (l *fakeListener) Close() error {
	if !l.closed.Swap(true) {
		close(l.blockCh)
	}
	return nil
}

type panickingLayer struct{}

func (panickingLayer) ReadPage(offset uint64, buf []byte) (bool, error) {
	_ = offset
	_ = buf
	panic("injected layer panic")
}

func (panickingLayer) Close() error {
	return nil
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	require.Fail(t, msg)
}

func TestC6Step42_Pager_RejectsForbiddenUFFDIOContinueAndWriteProtectConfig(t *testing.T) {
	base := NewFullMemoryLayer(make([]byte, 4096))
	chain, err := NewLayerChain(base)
	require.NoError(t, err)
	table, err := NewRegionTable([]MemoryRegion{{BaseHostVirtAddr: 0x40000000, Size: 4096, Offset: 0, PageSizeKiB: 4}})
	require.NoError(t, err)

	_, err = NewPager(Config{
		Listener:   newFakeListener(newFakeBackend(), table),
		Layers:     chain,
		PrefetchOp: OpContinue,
	})
	require.ErrorIs(t, err, ErrForbiddenUFFDContinue)

	_, err = NewPager(Config{
		Listener: newFakeListener(newFakeBackend(), table),
		Layers:   chain,
		DemandOp: OpContinue,
	})
	require.ErrorIs(t, err, ErrForbiddenUFFDContinue)

	_, err = NewPager(Config{
		Listener:   newFakeListener(newFakeBackend(), table),
		Layers:     chain,
		PrefetchOp: OpWriteProtect,
	})
	require.ErrorIs(t, err, ErrForbiddenUFFDWriteProtect)

	_, err = NewPager(Config{
		Listener: newFakeListener(newFakeBackend(), table),
		Layers:   chain,
		DemandOp: OpMove,
	})
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestC6Step42_Pager_ServesM0PlusDiffDemandFaultsRecordsREAPAndRejectsInvalidFaults(t *testing.T) {
	const baseAddr uint64 = 0x40000000
	baseBytes := make([]byte, 4*4096)
	copy(baseBytes[0:4], "M0P0")
	copy(baseBytes[4096:4100], "M0P1")
	copy(baseBytes[8192:8196], "M0P2")

	diffLayer := NewDiffMemoryLayer(map[uint64][]byte{
		4096: makePageWithPrefix(4096, "DIFF"),
		8192: make([]byte, 4096),
	}, 4096)
	chain, err := NewLayerChain(diffLayer, NewFullMemoryLayer(baseBytes))
	require.NoError(t, err)

	table, err := NewRegionTable([]MemoryRegion{{BaseHostVirtAddr: baseAddr, Size: 4 * 4096, Offset: 0, PageSizeKiB: 4}})
	require.NoError(t, err)

	backend := newFakeBackend()
	ln := newFakeListener(backend, table)
	rec, err := NewREAPRecorder(4096, 64*4096)
	require.NoError(t, err)

	pager, err := NewPager(Config{
		Listener:     ln,
		PeerPolicy:   PeerPolicy{UID: 100001, GID: 100001, PID: 101},
		Layers:       chain,
		REAPRecorder: rec,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, pager.Start(ctx))
	t.Cleanup(func() { require.NoError(t, pager.Close()) })

	backend.pushFault(baseAddr - 4096)
	backend.pushFault(baseAddr + 7)
	backend.pushFault(baseAddr + 0)
	backend.pushFault(baseAddr + 4096)
	backend.pushFault(baseAddr + 8192)
	backend.pushFault(baseAddr + 12288)

	waitForCondition(t, 2*time.Second, func() bool {
		return pager.Stats().DemandFaults >= 4 && pager.Stats().RejectedFaults >= 2
	}, "expected 4 valid demand faults and 2 rejected faults")

	op0, ok := backend.Mapped(baseAddr + 0)
	require.True(t, ok)
	require.Equal(t, OpCopy, op0.op)
	require.Equal(t, "M0P0", string(op0.data[:4]))

	op1, ok := backend.Mapped(baseAddr + 4096)
	require.True(t, ok)
	require.Equal(t, OpCopy, op1.op)
	require.Equal(t, "DIFF", string(op1.data[:4]))

	op2, ok := backend.Mapped(baseAddr + 8192)
	require.True(t, ok)
	require.Equal(t, OpZeroPage, op2.op)

	op3, ok := backend.Mapped(baseAddr + 12288)
	require.True(t, ok)
	require.Equal(t, OpZeroPage, op3.op)

	require.Equal(t, []uint64{0, 4096, 8192, 12288}, rec.Offsets())
	require.NoError(t, pager.Close())
	require.True(t, backend.closed.Load())
	require.True(t, ln.closed.Load())
}

func TestC6Step42_Pager_REAPUsesMoveAndAutoFallsBackToCopyOnENOSYSOrEINVAL(t *testing.T) {
	const baseAddr uint64 = 0x50000000
	baseBytes := make([]byte, 4*4096)
	copy(baseBytes[0:4], "PG00")
	copy(baseBytes[4096:4100], "PG01")
	copy(baseBytes[8192:8196], "PG02")

	for _, tc := range []struct {
		name    string
		moveErr error
	}{
		{name: "ENOSYS", moveErr: syscall.ENOSYS},
		{name: "EINVAL", moveErr: syscall.EINVAL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain, err := NewLayerChain(NewFullMemoryLayer(baseBytes))
			require.NoError(t, err)
			table, err := NewRegionTable([]MemoryRegion{{BaseHostVirtAddr: baseAddr, Size: 4 * 4096, Offset: 0, PageSizeKiB: 4}})
			require.NoError(t, err)

			backend := newFakeBackend()
			backend.moveErr = tc.moveErr
			ln := newFakeListener(backend, table)

			pager, err := NewPager(Config{
				Listener:    ln,
				PeerPolicy:  PeerPolicy{UID: 100001, GID: 100001},
				Layers:      chain,
				REAPOffsets: []uint64{0, 4096, 8192, 12288},
			})
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, pager.Start(ctx))
			t.Cleanup(func() { require.NoError(t, pager.Close()) })

			waitForCondition(t, 2*time.Second, func() bool {
				return pager.Stats().PrefetchPages == 4
			}, "expected all 4 REAP pages prefetched")

			stats := pager.Stats()
			require.Equal(t, uint64(1), stats.MoveFallbacks)
			require.Equal(t, int64(1), backend.moveCalls.Load())
			require.Equal(t, uint64(3), stats.PrefetchCopyOps)
			require.Equal(t, uint64(1), stats.PrefetchZeroOps)

			for _, off := range []uint64{0, 4096, 8192} {
				op, ok := backend.Mapped(baseAddr + off)
				require.True(t, ok)
				require.Equal(t, OpCopy, op.op)
			}
			opZero, ok := backend.Mapped(baseAddr + 12288)
			require.True(t, ok)
			require.Equal(t, OpZeroPage, opZero.op)
		})
	}
}

func TestC6Step42_Pager_DemandFaultsStrictlyPreemptREAPPrefetchAndEnforceDualBudget(t *testing.T) {
	const baseAddr uint64 = 0x60000000
	baseBytes := make([]byte, 16*4096)
	for i := range 16 {
		copy(baseBytes[i*4096:i*4096+4], "DATA")
	}
	chain, err := NewLayerChain(NewFullMemoryLayer(baseBytes))
	require.NoError(t, err)
	table, err := NewRegionTable([]MemoryRegion{{BaseHostVirtAddr: baseAddr, Size: 16 * 4096, Offset: 0, PageSizeKiB: 4}})
	require.NoError(t, err)

	firstPrefetchEntered := make(chan struct{})
	releaseFirstPrefetch := make(chan struct{})
	lastPrefetchEntered := make(chan struct{})
	releaseLastPrefetch := make(chan struct{})
	var firstOnce sync.Once
	var lastOnce sync.Once

	backend := newFakeBackend()
	backend.onOp = func(op Op, dst uint64) {
		if op == OpMove && dst == baseAddr {
			firstOnce.Do(func() {
				close(firstPrefetchEntered)
				<-releaseFirstPrefetch
			})
		}
		if op == OpMove && dst == baseAddr+4*4096 {
			lastOnce.Do(func() {
				close(lastPrefetchEntered)
				<-releaseLastPrefetch
			})
		}
	}

	global := NewGlobalBudget(12 * 4096)
	pager, err := NewPager(Config{
		Listener:          newFakeListener(backend, table),
		PeerPolicy:        PeerPolicy{UID: 100001, GID: 100001},
		Layers:            chain,
		REAPOffsets:       []uint64{0, 4096, 8192, 12288, 16384},
		PerVMREAPMaxBytes: 5 * 4096,
		GlobalBudget:      global,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, pager.Start(ctx))
	t.Cleanup(func() { require.NoError(t, pager.Close()) })

	select {
	case <-firstPrefetchEntered:
	case <-time.After(2 * time.Second):
		require.Fail(t, "REAP prefetcher never started first page")
	}

	demandAddrs := []uint64{baseAddr + 10*4096, baseAddr + 11*4096, baseAddr + 12*4096}
	for _, addr := range demandAddrs {
		backend.pushFault(addr)
	}

	waitForCondition(t, 2*time.Second, func() bool {
		return pager.Stats().DemandFaults == 3
	}, "demand faults must resolve without waiting on blocked REAP prefetch")

	close(releaseFirstPrefetch)

	select {
	case <-lastPrefetchEntered:
	case <-time.After(2 * time.Second):
		require.Fail(t, "REAP prefetcher never reached fifth page")
	}

	ops := backend.Ops()
	lastDemandIdx := -1
	secondPrefetchIdx := -1
	for i, op := range ops {
		if op.op == OpCopy && (op.dst == demandAddrs[0] || op.dst == demandAddrs[1] || op.dst == demandAddrs[2]) {
			lastDemandIdx = i
		}
		if op.op == OpMove && op.dst == baseAddr+4096 && secondPrefetchIdx == -1 {
			secondPrefetchIdx = i
		}
	}
	require.GreaterOrEqual(t, lastDemandIdx, 0)
	require.Greater(t, secondPrefetchIdx, lastDemandIdx)
	require.Equal(t, uint64(5*4096), global.Used())

	backend2 := newFakeBackend()
	pager2, err := NewPager(Config{
		Listener:          newFakeListener(backend2, table),
		PeerPolicy:        PeerPolicy{UID: 100001, GID: 100001},
		Layers:            chain,
		REAPOffsets:       []uint64{0, 4096, 8192, 12288, 16384, 20480, 24576, 28672, 32768},
		PerVMREAPMaxBytes: 9 * 4096,
		GlobalBudget:      global,
	})
	require.NoError(t, err)
	require.NoError(t, pager2.Start(ctx))
	t.Cleanup(func() { require.NoError(t, pager2.Close()) })

	waitForCondition(t, 2*time.Second, func() bool {
		st := pager2.Stats()
		return st.PrefetchPages == 7 && st.PrefetchLeaseReleased
	}, "second VM REAP prefetch should stop cleanly at global budget limit and release its lease")

	require.Equal(t, uint64(5*4096), global.Used())

	backend2.pushFault(baseAddr + 15*4096)
	waitForCondition(t, 2*time.Second, func() bool {
		return pager2.Stats().DemandFaults == 1
	}, "demand faults must still succeed when REAP budget is exhausted")

	close(releaseLastPrefetch)
	waitForCondition(t, 2*time.Second, func() bool {
		st := pager.Stats()
		return st.PrefetchPages == 5 && st.PrefetchLeaseReleased
	}, "first VM REAP prefetch should finish and immediately release its lease before Close")

	require.Equal(t, uint64(0), global.Used())
	require.NoError(t, pager.Close())
	require.NoError(t, pager2.Close())
	require.Equal(t, uint64(0), global.Used())
}

func TestC6Step42_Pager_IsolatesPanicsInDemandAndPrefetchAndCleansUpFDsAndBudget(t *testing.T) {
	const baseAddr uint64 = 0x70000000
	table, err := NewRegionTable([]MemoryRegion{{BaseHostVirtAddr: baseAddr, Size: 8192, Offset: 0, PageSizeKiB: 4}})
	require.NoError(t, err)

	panicChain, err := NewLayerChain(panickingLayer{})
	require.NoError(t, err)

	var panicCount atomic.Int64
	var privatePageAllocated atomic.Int64
	var privatePageReleased atomic.Int64
	global := NewGlobalBudget(64 * 4096)
	backend := newFakeBackend()
	ln := newFakeListener(backend, table)

	pager, err := NewPager(Config{
		Listener:          ln,
		PeerPolicy:        PeerPolicy{UID: 100001, GID: 100001},
		Layers:            panicChain,
		REAPOffsets:       []uint64{0},
		PerVMREAPMaxBytes: 4 * 4096,
		GlobalBudget:      global,
		OnPanic: func(_ any) {
			panicCount.Add(1)
		},
	})
	require.NoError(t, err)
	pager.allocPrivate = func(size uint64) ([]byte, func(), error) {
		privatePageAllocated.Add(1)
		return make([]byte, size), func() {
			privatePageReleased.Add(1)
		}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, pager.Start(ctx))

	waitForCondition(t, 2*time.Second, func() bool {
		return privatePageAllocated.Load() >= 1
	}, "expected REAP prefetcher to allocate private page before panic")

	backend.pushFault(baseAddr + 4096)

	select {
	case <-pager.Done():
	case <-time.After(2 * time.Second):
		require.Fail(t, "pager did not exit after recovered panic")
	}

	require.GreaterOrEqual(t, panicCount.Load(), int64(1))
	require.GreaterOrEqual(t, pager.Stats().RecoveredPanics, uint64(1))
	require.Equal(t, privatePageAllocated.Load(), privatePageReleased.Load())
	require.NoError(t, pager.Close())
	require.True(t, backend.closed.Load())
	require.True(t, ln.closed.Load())
	require.Equal(t, uint64(0), global.Used())
	require.True(t, pager.Err() != nil && !errors.Is(pager.Err(), context.DeadlineExceeded))
}

func TestC6Step42_Pager_SavesREAPAndRestoresAcrossASLRShiftAndShutsDownOnFaultStormOrCancel(t *testing.T) {
	baseBytes := make([]byte, 4*4096)
	copy(baseBytes[0:4], "P000")
	copy(baseBytes[4096:4100], "P001")
	copy(baseBytes[8192:8196], "P002")

	chain, err := NewLayerChain(NewFullMemoryLayer(baseBytes))
	require.NoError(t, err)

	vm1Table, err := NewRegionTable([]MemoryRegion{{BaseHostVirtAddr: 0x40000000, Size: 4 * 4096, Offset: 0, PageSizeKiB: 4}})
	require.NoError(t, err)
	rec, err := NewREAPRecorder(4096, DefaultPerVMREAPMaxBytes)
	require.NoError(t, err)

	backend1 := newFakeBackend()
	pager1, err := NewPager(Config{
		Listener:     newFakeListener(backend1, vm1Table),
		PeerPolicy:   PeerPolicy{UID: 100001, GID: 100001},
		Layers:       chain,
		REAPRecorder: rec,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, pager1.Start(ctx))
	backend1.pushFault(0x40000000 + 8192)
	backend1.pushFault(0x40000000 + 0)
	waitForCondition(t, 2*time.Second, func() bool {
		return pager1.Stats().DemandFaults == 2
	}, "vm1 should serve 2 demand faults")
	require.NoError(t, pager1.Close())

	reapPath := t.TempDir() + "/vm1.reap"
	require.NoError(t, rec.SaveFile(reapPath))

	vm2Table, err := NewRegionTable([]MemoryRegion{{BaseHostVirtAddr: 0x90000000, Size: 4 * 4096, Offset: 0, PageSizeKiB: 4}})
	require.NoError(t, err)
	backend2 := newFakeBackend()
	global := NewGlobalBudget(64 * 4096)
	pager2, err := NewPager(Config{
		Listener:         newFakeListener(backend2, vm2Table),
		PeerPolicy:       PeerPolicy{UID: 100001, GID: 100001},
		Layers:           chain,
		REAPPath:         reapPath,
		GlobalBudget:     global,
		MaxInvalidFaults: 3,
	})
	require.NoError(t, err)
	require.NoError(t, pager2.Start(ctx))

	waitForCondition(t, 2*time.Second, func() bool {
		return pager2.Stats().PrefetchPages == 2
	}, "vm2 should prefetch 2 pages from saved .reap file across ASLR base shift")

	ops := backend2.Ops()
	require.Len(t, ops, 2)
	require.Equal(t, OpMove, ops[0].op)
	require.Equal(t, uint64(0x90000000+8192), ops[0].dst)
	require.Equal(t, "P002", string(ops[0].data[:4]))
	require.Equal(t, OpMove, ops[1].op)
	require.Equal(t, uint64(0x90000000+0), ops[1].dst)
	require.Equal(t, "P000", string(ops[1].data[:4]))

	backend2.pushFault(0x1000)
	backend2.pushFault(0x2000)
	backend2.pushFault(0x3000)

	select {
	case <-pager2.Done():
	case <-time.After(2 * time.Second):
		require.Fail(t, "pager2 should terminate cleanly after exceeding MaxInvalidFaults")
	}
	require.ErrorIs(t, pager2.Err(), ErrFaultOutOfBounds)
	require.NoError(t, pager2.Close())
	require.Equal(t, uint64(0), global.Used())

	blockingLn := newFakeListener(newFakeBackend(), vm2Table)
	blockingLn.block = true
	pager3, err := NewPager(Config{
		Listener:     blockingLn,
		PeerPolicy:   PeerPolicy{UID: 100001, GID: 100001},
		Layers:       chain,
		GlobalBudget: global,
	})
	require.NoError(t, err)
	require.NoError(t, pager3.Start(ctx))
	require.NoError(t, pager3.Close())
	require.True(t, blockingLn.closed.Load())
	require.Equal(t, uint64(0), global.Used())
}
