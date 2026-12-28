package sandbox

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/vmm/vmmtest"
	"github.com/starsrc/bowl/internal/volume"
)

type fakeBlockFlusher struct {
	fakeBlockSnapshotter
	dirtyBytes  atomic.Int64
	flushCalls  atomic.Int32
	flushErr    error
	onFlush     func(ctx context.Context, snap *volume.BlockSnapshot) error
}

func (f *fakeBlockFlusher) ActiveDirtyBytes() int64 {
	return f.dirtyBytes.Load()
}

func (f *fakeBlockFlusher) FlushSnapshot(ctx context.Context, snap *volume.BlockSnapshot) error {
	f.flushCalls.Add(1)
	if f.onFlush != nil {
		return f.onFlush(ctx, snap)
	}
	return f.flushErr
}

func TestAutoFlushHungFreezeTimesOutReleasesCommitMuAndMarksInstance(t *testing.T) {
	freezeStarted := make(chan struct{})
	releaseFreeze := make(chan struct{})
	t.Cleanup(func() { close(releaseFreeze) })

	var thawCalls atomic.Int32
	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnFreeze: func(ctx context.Context, _ *vmmtest.FakeVM, _ agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			select {
			case <-freezeStarted:
			default:
				close(freezeStarted)
			}
			select {
			case <-releaseFreeze:
			case <-ctx.Done():
			}
			return agentproto.FreezeResponse{}, errors.New("freeze hung")
		},
		OnThaw: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			thawCalls.Add(1)
			return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
		},
	})
	mgr := newTestManager(t, ManagerOptions{
		VMM:                      drv,
		BlockFlushThresholdBytes: 1024,
	})
	mgr.liveFreezeRPCTimeout = 60 * time.Millisecond

	sb, err := mgr.Create(t.Context(), CreateOptions{
		ID:       "sb-auto-freeze-hang",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	mgr.mu.RLock()
	inst := mgr.sandboxes[sb.ID]
	mgr.mu.RUnlock()

	flusher := &fakeBlockFlusher{}
	flusher.dirtyBytes.Store(4096)

	start := time.Now()
	attempted, err := mgr.tryAutoFlushWith(context.Background(), inst, flusher)
	elapsed := time.Since(start)

	if !attempted {
		t.Fatal("attempted = false, want true")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("tryAutoFlushWith() err = %v, want %v", err, context.DeadlineExceeded)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("tryAutoFlushWith() took %s, expected prompt timeout", elapsed)
	}
	if got := thawCalls.Load(); got != 0 {
		t.Errorf("fallback Thaw calls = %d, want 0", got)
	}
	if !inst.freezeTimedOut.Load() {
		t.Errorf("inst.freezeTimedOut = false, want true")
	}
	if !inst.commitMu.TryLock() {
		t.Fatal("inst.commitMu remained locked after timed-out tryAutoFlush")
	}
	inst.commitMu.Unlock()
	if got := mgr.FlushStats().AutoFlushErrors; got != 1 {
		t.Errorf("AutoFlushErrors = %d, want 1", got)
	}
}

func TestHungCommitActiveMountTimesOutWithoutDeadlockingDestroy(t *testing.T) {
	freezeStarted := make(chan struct{})
	releaseFreeze := make(chan struct{})
	t.Cleanup(func() { close(releaseFreeze) })

	var thawCalls atomic.Int32
	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnFreeze: func(ctx context.Context, _ *vmmtest.FakeVM, _ agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			select {
			case <-freezeStarted:
			default:
				close(freezeStarted)
			}
			select {
			case <-releaseFreeze:
			case <-ctx.Done():
			}
			return agentproto.FreezeResponse{}, errors.New("freeze hung")
		},
		OnThaw: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			thawCalls.Add(1)
			return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
		},
	})
	mgr := newTestManager(t, ManagerOptions{VMM: drv})
	mgr.liveFreezeRPCTimeout = 80 * time.Millisecond

	sb, err := mgr.Create(t.Context(), CreateOptions{
		ID:       "sb-commit-destroy-race",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	commitErrCh := make(chan error, 1)
	go func() {
		_, cErr := mgr.CommitActiveMount(context.Background(), sb.ID, CommitOptions{})
		commitErrCh <- cErr
	}()

	select {
	case <-freezeStarted:
	case <-time.After(time.Second):
		t.Fatal("OnFreeze was not invoked")
	}

	destroyErrCh := make(chan error, 1)
	go func() {
		destroyErrCh <- mgr.Destroy(context.Background(), sb.ID)
	}()

	select {
	case cErr := <-commitErrCh:
		if !errors.Is(cErr, context.DeadlineExceeded) {
			t.Fatalf("CommitActiveMount() err = %v, want %v", cErr, context.DeadlineExceeded)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CommitActiveMount deadlocked instead of timing out")
	}

	select {
	case dErr := <-destroyErrCh:
		if dErr != nil {
			t.Fatalf("Destroy() err = %v, want nil", dErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Destroy deadlocked waiting for hung CommitActiveMount")
	}

	if got := thawCalls.Load(); got != 0 {
		t.Errorf("fallback Thaw calls = %d, want 0", got)
	}
}

func TestShutdownSnapshotSkipsFreezeAfterFreezeTimeoutAndResetsOnSuccess(t *testing.T) {
	var freezeCalls atomic.Int32
	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnFreeze: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			freezeCalls.Add(1)
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
	})
	mgr := newTestManager(t, ManagerOptions{VMM: drv})

	sb, err := mgr.Create(t.Context(), CreateOptions{
		ID:       "sb-skip-shutdown-freeze",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	mgr.mu.RLock()
	inst := mgr.sandboxes[sb.ID]
	mgr.mu.RUnlock()

	inst.freezeTimedOut.Store(true)
	fakeBlk := &fakeBlockSnapshotter{snap: &volume.BlockSnapshot{}}

	snap, err := mgr.shutdownSnapshot(inst, fakeBlk)
	if err != nil {
		t.Fatalf("shutdownSnapshot() err = %v, want nil", err)
	}
	if snap != nil {
		t.Fatalf("shutdownSnapshot() snap = %v, want nil when skipped", snap)
	}
	if got := freezeCalls.Load(); got != 0 {
		t.Errorf("Freeze calls during skipped shutdown = %d, want 0", got)
	}
	if got := mgr.FlushStats().ShutdownFlushSkipped; got != 1 {
		t.Errorf("ShutdownFlushSkipped = %d, want 1", got)
	}

	snap, err = mgr.quiesceAndSnapshotForInstance(t.Context(), inst, fakeBlk, liveFreezeTimeout)
	if err != nil {
		t.Fatalf("quiesceAndSnapshotForInstance() err = %v", err)
	}
	if snap == nil {
		t.Fatal("quiesceAndSnapshotForInstance() snap = nil, want non-nil")
	}
	if inst.freezeTimedOut.Load() {
		t.Errorf("inst.freezeTimedOut = true after successful quiesce, want false")
	}
}

func TestAutoFlushBackoffInterval(t *testing.T) {
	base := 10 * time.Second
	cases := []struct {
		failures int
		want     time.Duration
	}{
		{-1, 10 * time.Second},
		{0, 10 * time.Second},
		{1, 20 * time.Second},
		{2, 40 * time.Second},
		{3, 80 * time.Second},
		{4, 160 * time.Second},
		{5, 160 * time.Second},
		{20, 160 * time.Second},
	}
	for _, tc := range cases {
		if got := autoFlushBackoffInterval(base, tc.failures); got != tc.want {
			t.Errorf("autoFlushBackoffInterval(%s, %d) = %s, want %s", base, tc.failures, got, tc.want)
		}
	}
	if got := autoFlushBackoffInterval(0, 3); got != 0 {
		t.Errorf("autoFlushBackoffInterval(0, 3) = %s, want 0", got)
	}
	if got := autoFlushBackoffInterval(time.Duration(math.MaxInt64/2+1), 2); got != time.Duration(math.MaxInt64) {
		t.Errorf("autoFlushBackoffInterval(overflow) = %d, want MaxInt64", got)
	}
}

func TestAutoFlushLoopExponentialBackoffAndResetOnSuccess(t *testing.T) {
	var (
		mu         sync.Mutex
		attemptTs  []time.Time
		attemptNum int
	)
	var flushHasDeadline atomic.Bool
	doneSignal := make(chan struct{})

	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnFreeze: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			mu.Lock()
			attemptNum++
			n := attemptNum
			attemptTs = append(attemptTs, time.Now())
			mu.Unlock()
			if n <= 2 {
				return agentproto.FreezeResponse{}, errors.New("busy")
			}
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
	})
	mgr := newTestManager(t, ManagerOptions{
		VMM:                      drv,
		BlockFlushThresholdBytes: 1024,
		BlockFlushMinInterval:    40 * time.Millisecond,
	})
	mgr.autoFlushSnapshotTimeout = 500 * time.Millisecond

	sb, err := mgr.Create(t.Context(), CreateOptions{
		ID:       "sb-backoff",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	mgr.mu.RLock()
	inst := mgr.sandboxes[sb.ID]
	mgr.mu.RUnlock()

	flusher := &fakeBlockFlusher{}
	flusher.snap = &volume.BlockSnapshot{}
	flusher.dirtyBytes.Store(4096)
	flusher.onFlush = func(ctx context.Context, _ *volume.BlockSnapshot) error {
		if _, ok := ctx.Deadline(); ok {
			flushHasDeadline.Store(true)
		}
		if flusher.flushCalls.Load() >= 2 {
			flusher.dirtyBytes.Store(0)
			select {
			case <-doneSignal:
			default:
				close(doneSignal)
			}
		}
		return nil
	}

	inst.flushNotify = make(chan struct{}, 1)
	loopCtx, loopCancel := context.WithCancel(t.Context())
	loopDone := make(chan struct{})
	go mgr.autoFlushLoopWith(loopCtx, loopDone, inst, flusher)
	t.Cleanup(func() {
		loopCancel()
		<-loopDone
	})

	inst.flushNotify <- struct{}{}

	select {
	case <-doneSignal:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for backoff and recovery cycles")
	}

	loopCancel()
	<-loopDone

	mu.Lock()
	ts := append([]time.Time(nil), attemptTs...)
	mu.Unlock()
	if len(ts) < 4 {
		t.Fatalf("got %d attempts, want >= 4", len(ts))
	}
	gapFail1 := ts[1].Sub(ts[0])
	gapFail2 := ts[2].Sub(ts[1])
	gapAfterSuccess := ts[3].Sub(ts[2])

	if gapFail2 <= gapFail1 {
		t.Errorf("expected exponential backoff: gapFail1=%s gapFail2=%s", gapFail1, gapFail2)
	}
	if gapAfterSuccess >= gapFail2 {
		t.Errorf("expected backoff reset after success: gapFail2=%s gapAfterSuccess=%s", gapFail2, gapAfterSuccess)
	}
	if !flushHasDeadline.Load() {
		t.Errorf("FlushSnapshot ctx did not carry a deadline")
	}
}
