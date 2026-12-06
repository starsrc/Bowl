package sandbox

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/firecracker"
)

type fakeNetworkController struct {
	mu             sync.Mutex
	netnsPath      string
	healthErr      error
	allocateErr    error
	batchErr       error
	releaseErr     error
	nextSlot       uint64
	activeSlots    map[string]NetworkAllocation
	allocated      []NetworkAllocation
	released       []NetworkAllocation
	batchCalls     [][]NetworkAllocation
	denialStats    map[uuid.UUID]NetworkDenialStats
	cleanedOrphans []string
}

func newFakeNetworkController(netnsPath string) *fakeNetworkController {
	return &fakeNetworkController{
		netnsPath:   netnsPath,
		activeSlots: make(map[string]NetworkAllocation),
		denialStats: make(map[uuid.UUID]NetworkDenialStats),
	}
}

func (f *fakeNetworkController) NetNSPath() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.netnsPath
}

func (f *fakeNetworkController) Healthy() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.healthErr
}

func (f *fakeNetworkController) SetHealthErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.healthErr = err
}

func (f *fakeNetworkController) Allocate(_ context.Context, req NetworkAllocateRequest) (NetworkAllocation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.allocateErr != nil {
		return NetworkAllocation{}, f.allocateErr
	}
	f.nextSlot++
	idx := f.nextSlot
	alloc := NetworkAllocation{
		SandboxInstanceUID: req.SandboxInstanceUID,
		TapName:            fmt.Sprintf("bwl-%04x", idx),
		SlotIPv4:           fmt.Sprintf("100.64.0.%d", idx+1),
		SlotIPv6:           fmt.Sprintf("fd00:b001:64::%x", idx+1),
		GuestMAC:           fmt.Sprintf("02:b0:01:00:00:%02x", idx&0xff),
		Generation:         idx,
		EgressPolicy:       req.EgressPolicy.Clone(),
	}
	f.activeSlots[alloc.TapName] = alloc
	f.allocated = append(f.allocated, alloc)
	return alloc, nil
}

func (f *fakeNetworkController) BatchRegister(_ context.Context, allocs []NetworkAllocation) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.batchErr != nil {
		return f.batchErr
	}
	cp := make([]NetworkAllocation, len(allocs))
	copy(cp, allocs)
	f.batchCalls = append(f.batchCalls, cp)
	return nil
}

func (f *fakeNetworkController) Release(_ context.Context, alloc NetworkAllocation) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.releaseErr != nil {
		return f.releaseErr
	}
	delete(f.activeSlots, alloc.TapName)
	f.released = append(f.released, alloc)
	return nil
}

func (f *fakeNetworkController) GetDenialStats(_ context.Context, uid uuid.UUID) (NetworkDenialStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.denialStats[uid]
	if !ok {
		return NetworkDenialStats{}, nil
	}
	return *st.Clone(), nil
}

func (f *fakeNetworkController) CleanOrphanTAP(_ context.Context, tapName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.activeSlots, tapName)
	f.cleanedOrphans = append(f.cleanedOrphans, tapName)
	return nil
}

func (f *fakeNetworkController) activeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.activeSlots)
}

func c8ManagerOpts(h *sandboxTestHarness, netCtrl NetworkController) ManagerOptions {
	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	opts.Network = netCtrl
	return opts
}

func TestC8Step63_CreateSandbox_DefaultNoneRejectsPolicyAndFailsClosedWhenDisabledOrUnhealthy(t *testing.T) {
	ctx := context.Background()

	hDisabled := newSandboxHarness(t)
	_, rtDisabled := newC7RuntimeHarness(t, hDisabled)
	var launchedSpecs []firecracker.VMSpec
	origLauncher := rtDisabled.launcher
	rtDisabled.launcher = vmLauncherFunc(func(lCtx context.Context, spec firecracker.VMSpec) (vmHandle, error) {
		launchedSpecs = append(launchedSpecs, spec)
		return origLauncher.Start(lCtx, spec)
	})
	mgrDisabled, err := newManagerWithRuntime(c8ManagerOpts(hDisabled, nil), rtDisabled)
	require.NoError(t, err)
	defer func() { _ = mgrDisabled.StopAll(context.Background()) }()

	info, err := mgrDisabled.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID: "sb-default-none",
	})
	require.NoError(t, err)
	require.Equal(t, NetworkModeNone, info.NetworkMode)
	require.Empty(t, info.TapName)
	require.Empty(t, info.SlotIPv4)
	require.Len(t, launchedSpecs, 1)
	require.Nil(t, launchedSpecs[0].NetworkInterface)
	require.Empty(t, launchedSpecs[0].NetNSPath)

	_, err = mgrDisabled.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-none-with-policy",
		NetworkMode: NetworkModeNone,
		EgressPolicy: &EgressPolicy{
			DefaultDeny: true,
		},
	})
	require.ErrorIs(t, err, ErrInvalidRequest)

	_, err = mgrDisabled.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-bad-mode",
		NetworkMode: NetworkMode("host"),
	})
	require.ErrorIs(t, err, ErrInvalidNetworkMode)

	_, err = mgrDisabled.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-egress-disabled",
		NetworkMode: NetworkModeEgress,
	})
	require.ErrorIs(t, err, ErrNetworkDisabled)
	_, gErr := mgrDisabled.GetSandbox(ctx, "sb-egress-disabled")
	require.ErrorIs(t, gErr, ErrNotFound)

	hUnhealthy := newSandboxHarness(t)
	_, rtUnhealthy := newC7RuntimeHarness(t, hUnhealthy)
	netCtrl := newFakeNetworkController("/var/run/netns/bowl-data")
	netCtrl.SetHealthErr(errors.New("egress child offline"))
	mgrUnhealthy, err := newManagerWithRuntime(c8ManagerOpts(hUnhealthy, netCtrl), rtUnhealthy)
	require.NoError(t, err)
	defer func() { _ = mgrUnhealthy.StopAll(context.Background()) }()

	_, err = mgrUnhealthy.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-egress-unhealthy",
		NetworkMode: NetworkModeEgress,
	})
	require.ErrorIs(t, err, ErrNetworkUnavailable)
	require.Zero(t, netCtrl.activeCount())
}

func TestC8Step63_CreateSandbox_EgressPersistsBeforeVMStartWiresEth0ExposesDenialsAndRollsBackOnStartFailure(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	_, rt := newC7RuntimeHarness(t, h)
	netCtrl := newFakeNetworkController("/var/run/netns/bowl-data")

	var (
		mu              sync.Mutex
		launchedSpec    firecracker.VMSpec
		persistedBefore computestore.SandboxRecord
		failLaunch      bool
	)
	origLauncher := rt.launcher
	rt.launcher = vmLauncherFunc(func(lCtx context.Context, spec firecracker.VMSpec) (vmHandle, error) {
		mu.Lock()
		launchedSpec = spec
		shouldFail := failLaunch
		mu.Unlock()
		rec, gErr := h.store.GetBySandboxID(lCtx, spec.VMID)
		require.NoError(t, gErr)
		mu.Lock()
		persistedBefore = rec
		mu.Unlock()
		if shouldFail {
			return nil, errors.New("simulated firecracker start failure")
		}
		return origLauncher.Start(lCtx, spec)
	})

	mgr, err := newManagerWithRuntime(c8ManagerOpts(h, netCtrl), rt)
	require.NoError(t, err)
	defer func() { _ = mgr.StopAll(context.Background()) }()

	policy := &EgressPolicy{
		DefaultDeny:    true,
		AllowedDomains: []string{"api.openai.com"},
		AllowedPorts:   []uint16{443},
	}
	created, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:    "sb-egress-ok",
		NetworkMode:  NetworkModeEgress,
		EgressPolicy: policy,
	})
	require.NoError(t, err)
	require.Equal(t, NetworkModeEgress, created.NetworkMode)
	require.Equal(t, "bwl-0001", created.TapName)
	require.Equal(t, "100.64.0.2", created.SlotIPv4)
	require.Equal(t, "fd00:b001:64::2", created.SlotIPv6)
	require.Equal(t, policy, created.EgressPolicy)

	require.Equal(t, "bwl-0001", persistedBefore.TapName)
	require.Equal(t, "100.64.0.2", persistedBefore.SlotIPv4)
	require.Equal(t, uint64(1), persistedBefore.NetworkGeneration)

	require.NotNil(t, launchedSpec.NetworkInterface)
	require.Equal(t, firecracker.DefaultNetworkIfaceID, launchedSpec.NetworkInterface.IfaceID)
	require.Equal(t, "bwl-0001", launchedSpec.NetworkInterface.HostDevName)
	require.Equal(t, "02:b0:01:00:00:01", launchedSpec.NetworkInterface.GuestMAC)
	require.Equal(t, "/var/run/netns/bowl-data", launchedSpec.NetNSPath)

	netCtrl.mu.Lock()
	require.Len(t, netCtrl.batchCalls, 1)
	require.Len(t, netCtrl.batchCalls[0], 1)
	denialTime := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	netCtrl.denialStats[created.SandboxInstanceUID] = NetworkDenialStats{
		LastReason: "ssrf",
		LastTarget: "169.254.169.254:80",
		LastAt:     denialTime,
		Counts:     map[string]uint64{"ssrf": 2},
	}
	netCtrl.mu.Unlock()

	got, err := mgr.GetSandbox(ctx, "sb-egress-ok")
	require.NoError(t, err)
	require.NotNil(t, got.NetworkDenials)
	require.Equal(t, "ssrf", got.NetworkDenials.LastReason)
	require.Equal(t, "169.254.169.254:80", got.NetworkDenials.LastTarget)
	require.Equal(t, denialTime, got.NetworkDenials.LastAt)
	require.Equal(t, uint64(2), got.NetworkDenials.Counts["ssrf"])

	mu.Lock()
	failLaunch = true
	mu.Unlock()
	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-egress-rollback",
		NetworkMode: NetworkModeEgress,
	})
	require.Error(t, err)
	require.Equal(t, 1, netCtrl.activeCount())
}

func TestC8Step63_ForkSandbox_InheritsSnapshotAfterParentDeleteParallelBatchRegisterRejectsToggleAndParallelRollback(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)
	netCtrl := newFakeNetworkController("/var/run/netns/bowl-data")

	mgr, err := newManagerWithRuntime(c8ManagerOpts(h, netCtrl), rt)
	require.NoError(t, err)
	defer func() { _ = mgr.StopAll(context.Background()) }()

	parentPolicy := &EgressPolicy{
		DefaultDeny:    true,
		AllowedDomains: []string{"github.com"},
		AllowedPorts:   []uint16{443},
	}
	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:    "sb-parent-egress",
		NetworkMode:  NetworkModeEgress,
		EgressPolicy: parentPolicy,
	})
	require.NoError(t, err)

	snap, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID: "sb-parent-egress",
	})
	require.NoError(t, err)
	require.Equal(t, NetworkModeEgress, snap.NetworkMode)
	require.Equal(t, parentPolicy, snap.EgressPolicy)

	require.NoError(t, mgr.DeleteSandbox(ctx, DeleteSandboxRequest{SandboxID: "sb-parent-egress"}))
	require.Zero(t, netCtrl.activeCount())

	_, err = mgr.ForkSandbox(ctx, ForkSandboxRequest{
		FromSnapshotID: snap.SnapshotID,
		Count:          1,
		Prefix:         "toggle-fail",
		NetworkMode:    NetworkModeNone,
	})
	require.ErrorIs(t, err, ErrNetworkModeToggleForbidden)

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-parent-none",
		NetworkMode: NetworkModeNone,
	})
	require.NoError(t, err)
	noneSnap, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID: "sb-parent-none",
	})
	require.NoError(t, err)
	require.Equal(t, NetworkModeNone, noneSnap.NetworkMode)
	_, err = mgr.ForkSandbox(ctx, ForkSandboxRequest{
		FromSnapshotID: noneSnap.SnapshotID,
		Count:          1,
		Prefix:         "toggle-none-to-egress",
		NetworkMode:    NetworkModeEgress,
	})
	require.ErrorIs(t, err, ErrNetworkModeToggleForbidden)
	require.NoError(t, mgr.DeleteSandbox(ctx, DeleteSandboxRequest{SandboxID: "sb-parent-none"}))

	var (
		inFlight      atomic.Int32
		maxConcurrent atomic.Int32
		gate          = make(chan struct{})
		arrived       atomic.Int32
	)
	cr.mu.Lock()
	cr.onRestore = func(_ context.Context, _ firecracker.RestoreSpec) error {
		cur := inFlight.Add(1)
		for {
			prev := maxConcurrent.Load()
			if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
				break
			}
		}
		if arrived.Add(1) >= 2 {
			select {
			case <-gate:
			default:
				close(gate)
			}
		}
		select {
		case <-gate:
		case <-time.After(2 * time.Second):
		}
		inFlight.Add(-1)
		return nil
	}
	cr.mu.Unlock()

	netCtrl.mu.Lock()
	netCtrl.batchCalls = nil
	netCtrl.mu.Unlock()

	overridePolicy := &EgressPolicy{
		DefaultDeny:    true,
		AllowedDomains: []string{"api.github.com"},
		AllowedPorts:   []uint16{443},
	}
	forkRes, err := mgr.ForkSandbox(ctx, ForkSandboxRequest{
		FromSnapshotID: snap.SnapshotID,
		Count:          4,
		Prefix:         "worker",
		EgressPolicy:   overridePolicy,
	})
	require.NoError(t, err)
	require.Len(t, forkRes.Sandboxes, 4)
	require.GreaterOrEqual(t, maxConcurrent.Load(), int32(2))

	netCtrl.mu.Lock()
	require.Len(t, netCtrl.batchCalls, 1)
	require.Len(t, netCtrl.batchCalls[0], 4)
	netCtrl.mu.Unlock()

	seenTaps := make(map[string]struct{})
	seenIPs := make(map[string]struct{})
	for _, sb := range forkRes.Sandboxes {
		require.Equal(t, NetworkModeEgress, sb.NetworkMode)
		require.Equal(t, overridePolicy, sb.EgressPolicy)
		require.NotEmpty(t, sb.TapName)
		require.NotEmpty(t, sb.SlotIPv4)
		seenTaps[sb.TapName] = struct{}{}
		seenIPs[sb.SlotIPv4] = struct{}{}
	}
	require.Len(t, seenTaps, 4)
	require.Len(t, seenIPs, 4)

	cr.mu.Lock()
	require.Len(t, cr.restoreReqs, 4)
	for _, rSpec := range cr.restoreReqs {
		require.Equal(t, "/var/run/netns/bowl-data", rSpec.NetNSPath)
		require.Len(t, rSpec.NetworkOverrides, 1)
		require.Equal(t, firecracker.DefaultNetworkIfaceID, rSpec.NetworkOverrides[0].IfaceID)
		require.Contains(t, seenTaps, rSpec.NetworkOverrides[0].HostDevName)
	}
	cr.onRestore = func(_ context.Context, spec firecracker.RestoreSpec) error {
		if spec.VMID == "failbatch-3" {
			return errors.New("simulated restore failure on child 3")
		}
		return nil
	}
	cr.mu.Unlock()

	_, err = mgr.ForkSandbox(ctx, ForkSandboxRequest{
		FromSnapshotID: snap.SnapshotID,
		Count:          4,
		Prefix:         "failbatch",
	})
	require.Error(t, err)
	require.Equal(t, 4, netCtrl.activeCount())
	for _, id := range []string{"failbatch-1", "failbatch-2", "failbatch-3", "failbatch-4"} {
		_, gErr := mgr.GetSandbox(ctx, id)
		require.ErrorIs(t, gErr, ErrNotFound)
	}
}

func TestC8Step63_HibernateWakeRestoresEgressAndKeepsHibernatedOnNetworkFailure(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)
	netCtrl := newFakeNetworkController("/var/run/netns/bowl-data")

	mgr, err := newManagerWithRuntime(c8ManagerOpts(h, netCtrl), rt)
	require.NoError(t, err)
	defer func() { _ = mgr.StopAll(context.Background()) }()

	created, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-hib-egress",
		NetworkMode: NetworkModeEgress,
		EgressPolicy: &EgressPolicy{
			DefaultDeny:  true,
			AllowedPorts: []uint16{443},
		},
	})
	require.NoError(t, err)
	oldTap := created.TapName

	hibInfo, err := mgr.HibernateSandbox(ctx, "sb-hib-egress")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, hibInfo.State)
	require.Equal(t, NetworkModeEgress, hibInfo.NetworkMode)
	require.Zero(t, netCtrl.activeCount())

	netCtrl.SetHealthErr(errors.New("egress proxy down"))
	_, err = mgr.WakeSandbox(ctx, "sb-hib-egress")
	require.ErrorIs(t, err, ErrNetworkUnavailable)

	stillHib, err := mgr.GetSandbox(ctx, "sb-hib-egress")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, stillHib.State)
	require.Equal(t, NetworkModeEgress, stillHib.NetworkMode)
	require.Zero(t, netCtrl.activeCount())

	netCtrl.SetHealthErr(nil)
	woken, err := mgr.WakeSandbox(ctx, "sb-hib-egress")
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, woken.State)
	require.Equal(t, NetworkModeEgress, woken.NetworkMode)
	require.NotEmpty(t, woken.TapName)
	require.NotEqual(t, oldTap, woken.TapName)
	require.Equal(t, 1, netCtrl.activeCount())

	cr.mu.Lock()
	require.Len(t, cr.restoreReqs, 1)
	require.Equal(t, "/var/run/netns/bowl-data", cr.restoreReqs[0].NetNSPath)
	require.Equal(t, []firecracker.NetworkOverride{{IfaceID: firecracker.DefaultNetworkIfaceID, HostDevName: woken.TapName}}, cr.restoreReqs[0].NetworkOverrides)
	cr.mu.Unlock()
}

func TestC8Step63_StopFailurePreservesSlotAndRewindVMFallbackRebindsEgress(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)
	netCtrl := newFakeNetworkController("/var/run/netns/bowl-data")

	mgr, err := newManagerWithRuntime(c8ManagerOpts(h, netCtrl), rt)
	require.NoError(t, err)
	defer func() { _ = mgr.StopAll(context.Background()) }()

	sb1, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-stop-fail",
		NetworkMode: NetworkModeEgress,
	})
	require.NoError(t, err)
	require.Equal(t, 1, netCtrl.activeCount())

	cr.mu.Lock()
	vm1 := cr.vms["sb-stop-fail"]
	cr.mu.Unlock()
	vm1.onGraceful = func(_ context.Context) error { return errors.New("graceful refused") }
	vm1.onStop = func(_ context.Context) error { return errors.New("kill stuck") }

	_, err = mgr.StopSandbox(ctx, "sb-stop-fail")
	require.Error(t, err)
	require.Equal(t, 1, netCtrl.activeCount())

	recAfterFail, err := h.store.GetBySandboxID(ctx, "sb-stop-fail")
	require.NoError(t, err)
	require.Equal(t, sb1.TapName, recAfterFail.TapName)
	require.Equal(t, sb1.SlotIPv4, recAfterFail.SlotIPv4)

	vm1.onGraceful = nil
	vm1.onStop = nil
	_, err = mgr.StopSandbox(ctx, "sb-stop-fail")
	require.NoError(t, err)
	require.Zero(t, netCtrl.activeCount())

	sb2, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-rewind-egress",
		NetworkMode: NetworkModeEgress,
		EgressPolicy: &EgressPolicy{
			DefaultDeny:    true,
			AllowedDomains: []string{"example.com"},
		},
	})
	require.NoError(t, err)
	oldTap := sb2.TapName

	snap, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID: "sb-rewind-egress",
	})
	require.NoError(t, err)

	rewRes, err := mgr.RewindSandbox(ctx, RewindSandboxRequest{
		SandboxID:        "sb-rewind-egress",
		TargetSnapshotID: snap.SnapshotID,
		Mode:             RewindModeVM,
		AllowVMRestart:   true,
	})
	require.NoError(t, err)
	require.True(t, rewRes.VMRestarted)
	require.Equal(t, NetworkModeEgress, rewRes.Sandbox.NetworkMode)
	require.NotEmpty(t, rewRes.Sandbox.TapName)
	require.NotEqual(t, oldTap, rewRes.Sandbox.TapName)
	require.Equal(t, 1, netCtrl.activeCount())
}
