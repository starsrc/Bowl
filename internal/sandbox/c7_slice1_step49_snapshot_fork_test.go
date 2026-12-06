package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/uffd"
)

type fakePagerHandle struct {
	recorder *uffd.REAPRecorder
	closed   atomic.Bool
	stats    uffd.Stats
}

func (p *fakePagerHandle) REAPRecorder() *uffd.REAPRecorder { return p.recorder }
func (p *fakePagerHandle) Stats() uffd.Stats                { return p.stats }
func (p *fakePagerHandle) Close() error {
	p.closed.Store(true)
	return nil
}

type c7GuestState struct {
	mu               sync.Mutex
	quiesceCalls     int
	thawCalls        int
	postRestoreCalls int
	lastPostRestore  guestproto.PostRestoreRequest
	pinnedOpenInos   []uint64
	quiesceErr       error
	thawErr          error
	postRestoreErr   error
	procs            []guestproto.ProcessInfo
	quiesced         bool
}

func newC7GuestHandler(st *c7GuestState) guestproto.ControlHandler {
	return func(_ context.Context, method string, params json.RawMessage) (any, error) {
		switch method {
		case guestproto.MethodQuiesce:
			st.mu.Lock()
			st.quiesceCalls++
			err := st.quiesceErr
			inos := append([]uint64(nil), st.pinnedOpenInos...)
			if err == nil {
				st.quiesced = true
			}
			st.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return guestproto.QuiesceResponse{
				Quiesced:          true,
				CgroupFrozen:      true,
				WorkspaceQuiesced: true,
				FSFrozen:          true,
				PinnedOpenInos:    inos,
			}, nil
		case guestproto.MethodThaw:
			st.mu.Lock()
			st.thawCalls++
			err := st.thawErr
			if err == nil {
				st.quiesced = false
			}
			st.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return guestproto.ThawResponse{
				Thawed:           true,
				FSThawed:         true,
				WorkspaceResumed: true,
				CgroupThawed:     true,
			}, nil
		case guestproto.MethodPostRestore:
			var req guestproto.PostRestoreRequest
			if len(params) > 0 {
				if uErr := json.Unmarshal(params, &req); uErr != nil {
					return nil, uErr
				}
			}
			st.mu.Lock()
			st.postRestoreCalls++
			st.lastPostRestore = req
			err := st.postRestoreErr
			if err == nil {
				st.quiesced = false
			}
			st.mu.Unlock()
			if err != nil {
				return nil, err
			}
			var branch string
			var epoch uint64
			if req.Workspace != nil {
				branch = req.Workspace.Branch
				epoch = req.Workspace.WriterEpoch
			}
			return guestproto.PostRestoreResponse{
				Restored:         true,
				WorkspaceRebound: req.Workspace != nil,
				Branch:           branch,
				WriterEpoch:      epoch,
				EntropyReseeded:  len(req.EntropySeed) > 0 || req.VMGenID != "",
				ClockSynced:      req.WallClockUnixNano > 0,
				CachesDropped:    req.DropCaches,
				CacheInvalidated: true,
				FSThawed:         true,
				CgroupThawed:     true,
			}, nil
		case guestproto.MethodProcList:
			st.mu.Lock()
			procs := append([]guestproto.ProcessInfo(nil), st.procs...)
			st.mu.Unlock()
			return guestproto.ProcListResponse{Processes: procs}, nil
		default:
			return nil, guestproto.ErrMethodNotFound
		}
	}
}

type c7RuntimeHarness struct {
	mu          sync.Mutex
	vms         map[string]*fakeVMHandle
	guests      map[string]*c7GuestState
	pagers      map[string]*fakePagerHandle
	pagerReqs   []pagerStartRequest
	restoreReqs []firecracker.RestoreSpec
	onRestore   func(ctx context.Context, spec firecracker.RestoreSpec) error
	nextPID     atomic.Int32
}

func newC7RuntimeHarness(t *testing.T, h *sandboxTestHarness) (*c7RuntimeHarness, sandboxRuntime) {
	t.Helper()
	cr := &c7RuntimeHarness{
		vms:    make(map[string]*fakeVMHandle),
		guests: make(map[string]*c7GuestState),
		pagers: make(map[string]*fakePagerHandle),
	}
	cr.nextPID.Store(int32(os.Getpid()))

	getGuestState := func(vmID string) *c7GuestState {
		cr.mu.Lock()
		defer cr.mu.Unlock()
		st, ok := cr.guests[vmID]
		if !ok {
			st = &c7GuestState{}
			cr.guests[vmID] = st
		}
		return st
	}

	rt := sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, err := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, err)
			vm := newFakeVMHandle(int(cr.nextPID.Add(1)), layout)
			cr.mu.Lock()
			cr.vms[spec.VMID] = vm
			cr.mu.Unlock()
			return vm, nil
		}),
		restorer: vmRestorerFunc(func(ctx context.Context, spec firecracker.RestoreSpec) (vmHandle, error) {
			cr.mu.Lock()
			cr.restoreReqs = append(cr.restoreReqs, spec)
			hook := cr.onRestore
			cr.mu.Unlock()
			if hook != nil {
				if err := hook(ctx, spec); err != nil {
					return nil, err
				}
			}
			layout, err := firecracker.ComputeRestoreChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, err)
			if err := os.MkdirAll(filepath.Dir(layout.HostUFFDSocketPath), 0o750); err != nil {
				return nil, err
			}
			if spec.PrepareUFFD != nil {
				if err := spec.PrepareUFFD(ctx, layout); err != nil {
					return nil, err
				}
			}
			vm := newFakeVMHandle(int(cr.nextPID.Add(1)), layout.ChrootLayout)
			cr.mu.Lock()
			cr.vms[spec.VMID] = vm
			cr.mu.Unlock()
			return vm, nil
		}),
		pagerStarter: pagerStarterFunc(func(_ context.Context, req pagerStartRequest) (pagerHandle, error) {
			rec, err := uffd.NewREAPRecorder(uffd.DefaultPageSize, req.PerVMREAPMaxBytes)
			if err != nil {
				return nil, err
			}
			if req.REAPPath != "" {
				if _, statErr := os.Stat(req.REAPPath); statErr == nil {
					_, offsets, loadErr := uffd.LoadREAPFile(req.REAPPath, req.PerVMREAPMaxBytes)
					if loadErr != nil {
						return nil, loadErr
					}
					rec.SeedOffsets(offsets)
				}
			}
			ph := &fakePagerHandle{recorder: rec}
			cr.mu.Lock()
			cr.pagerReqs = append(cr.pagerReqs, req)
			if len(req.Lineage) > 0 {
				cr.pagers[req.SocketPath] = ph
			}
			cr.mu.Unlock()
			return ph, nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, vm vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
			vmID := filepath.Base(filepath.Dir(vm.Layout().RootDir))
			st := getGuestState(vmID)
			cli, _ := startTestGuest(t, nil, newC7GuestHandler(st))
			return cli, nil
		}),
		socketChown: func(_ string, _, _ int) error { return nil },
	}
	return cr, rt
}

func (cr *c7RuntimeHarness) guestState(sandboxID string) *c7GuestState {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	st, ok := cr.guests[sandboxID]
	if !ok {
		st = &c7GuestState{}
		cr.guests[sandboxID] = st
	}
	return st
}

func (cr *c7RuntimeHarness) vmHandle(sandboxID string) *fakeVMHandle {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	return cr.vms[sandboxID]
}

func TestC7Step49_Checkpoint_LiveQuiesceSealSnapshotThaw_DiffChainAutoRebaseAndThawFailClosed(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	opts.MaxDiffChainDepth = 2
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-ckpt"})
	require.NoError(t, err)

	s1, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID:  "sb-ckpt",
		SnapshotID: "snap-1",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotMemModeFull, s1.MemMode)
	require.Empty(t, s1.ParentSnapshotID)
	require.Equal(t, computestore.SnapshotStateReady, s1.State)
	require.NotEqual(t, uuid.Nil, s1.RootFSCommitID)
	require.NotEqual(t, uuid.Nil, s1.WorkspaceCommitID)
	require.FileExists(t, s1.VMStatePath)
	require.FileExists(t, s1.MemFilePath)

	gs := cr.guestState("sb-ckpt")
	gs.mu.Lock()
	require.Equal(t, 1, gs.quiesceCalls)
	require.Equal(t, 1, gs.thawCalls)
	require.False(t, gs.quiesced)
	gs.mu.Unlock()

	s2, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{SandboxID: "sb-ckpt", SnapshotID: "snap-2"})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotMemModeDiff, s2.MemMode)
	require.Equal(t, "snap-1", s2.ParentSnapshotID)

	s3, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{SandboxID: "sb-ckpt", SnapshotID: "snap-3"})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotMemModeDiff, s3.MemMode)
	require.Equal(t, "snap-2", s3.ParentSnapshotID)

	s4, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{SandboxID: "sb-ckpt", SnapshotID: "snap-4"})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotMemModeFull, s4.MemMode, "diff depth == MaxDiffChainDepth(2) must auto-rebase to Full")
	require.Empty(t, s4.ParentSnapshotID)

	listed, err := mgr.ListSnapshots(ctx, computestore.SnapshotFilter{SandboxID: "sb-ckpt"})
	require.NoError(t, err)
	require.Len(t, listed, 4)

	var blockedErr *SnapshotBlockedError
	err = mgr.DeleteSnapshot(ctx, "snap-1")
	require.ErrorAs(t, err, &blockedErr)
	require.Equal(t, []string{"snap-2"}, blockedErr.ChildSnapshotIDs)

	gs.mu.Lock()
	gs.thawErr = errors.New("fithaw EIO")
	gs.mu.Unlock()

	_, err = mgr.CheckpointSandbox(ctx, CheckpointRequest{SandboxID: "sb-ckpt", SnapshotID: "snap-thaw-fail"})
	require.ErrorIs(t, err, ErrThawFailed)

	sbInfo, err := mgr.GetSandbox(ctx, "sb-ckpt")
	require.NoError(t, err)
	require.Equal(t, computestore.StateFailed, sbInfo.State, "thaw failure must fail-closed and mark sandbox Failed")
	require.True(t, cr.vmHandle("sb-ckpt").stopped.Load())
}

func TestC7Step49_ForkSandbox_FanoutImplicitForkBaseLeasePinningAndREAPSeeding(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	opts.MaxForkFanout = 4
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-src"})
	require.NoError(t, err)

	_, err = mgr.ForkSandbox(ctx, ForkSandboxRequest{
		SourceSandboxID: "sb-src",
		Count:           5,
	})
	require.ErrorIs(t, err, ErrInvalidRequest)

	_, err = mgr.ForkSandbox(ctx, ForkSandboxRequest{
		SourceSandboxID: "sb-src",
		Count:           0,
	})
	require.ErrorIs(t, err, ErrInvalidRequest)

	forkRes, err := mgr.ForkSandbox(ctx, ForkSandboxRequest{
		SourceSandboxID: "sb-src",
		Count:           3,
		Prefix:          "worker",
	})
	require.NoError(t, err)
	require.NotEmpty(t, forkRes.SourceSnapshotID)
	require.Len(t, forkRes.Sandboxes, 3)

	baseSnap, err := h.store.GetSnapshot(ctx, forkRes.SourceSnapshotID)
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotKindForkBase, baseSnap.Kind)

	seenUIDs := make(map[uint32]struct{})
	seenInstanceUIDs := make(map[uuid.UUID]struct{})
	seenVMGenIDs := make(map[string]struct{})
	for i, child := range forkRes.Sandboxes {
		require.Equal(t, computestore.StateRunning, child.State)
		require.False(t, child.OwnsRootFSDisk)
		require.False(t, child.OwnsWorkspaceDisk)
		require.Equal(t, "sb-src", child.ParentSandboxID)
		require.Equal(t, forkRes.SourceSnapshotID, child.SourceSnapshotID)
		require.NotContains(t, seenUIDs, child.JailerUID)
		seenUIDs[child.JailerUID] = struct{}{}
		require.NotContains(t, seenInstanceUIDs, child.SandboxInstanceUID)
		seenInstanceUIDs[child.SandboxInstanceUID] = struct{}{}

		gs := cr.guestState(child.SandboxID)
		gs.mu.Lock()
		require.Equal(t, 1, gs.postRestoreCalls, "child %d must receive PostRestore", i)
		require.Len(t, gs.lastPostRestore.EntropySeed, 32)
		require.NotEmpty(t, gs.lastPostRestore.VMGenID)
		require.NotContains(t, seenVMGenIDs, gs.lastPostRestore.VMGenID)
		seenVMGenIDs[gs.lastPostRestore.VMGenID] = struct{}{}
		require.Positive(t, gs.lastPostRestore.WallClockUnixNano)
		require.NotNil(t, gs.lastPostRestore.Workspace)
		require.NotEmpty(t, gs.lastPostRestore.Workspace.Token)
		require.Equal(t, child.WorkspaceBranch, gs.lastPostRestore.Workspace.Branch)
		gs.mu.Unlock()
	}

	var blockedErr *SnapshotBlockedError
	err = mgr.DeleteSnapshot(ctx, forkRes.SourceSnapshotID)
	require.ErrorAs(t, err, &blockedErr)
	require.Len(t, blockedErr.ActiveLeaseIDs, 3)

	childSnap, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID:  forkRes.Sandboxes[0].SandboxID,
		SnapshotID: "snap-restored-child",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotMemModeFull, childSnap.MemMode, "first checkpoint on restored VM must auto-rebase to Full")
	require.NoError(t, mgr.DeleteSnapshot(ctx, childSnap.SnapshotID))

	for _, child := range forkRes.Sandboxes {
		require.NoError(t, mgr.DeleteSandbox(ctx, DeleteSandboxRequest{SandboxID: child.SandboxID}))
	}

	require.NoError(t, mgr.DeleteSnapshot(ctx, forkRes.SourceSnapshotID))
	require.NoFileExists(t, baseSnap.VMStatePath)
	require.NoFileExists(t, baseSnap.MemFilePath)
}

func TestC7Step49_ForkSandbox_PartialFailure_AtomicallyRollsBackChildrenAndImplicitForkBase(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	srcInfo, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-atomic-src"})
	require.NoError(t, err)

	cr.mu.Lock()
	cr.onRestore = func(_ context.Context, spec firecracker.RestoreSpec) error {
		if spec.VMID == "sb-c2" || spec.VMID == "sb-e2" {
			return errors.New("injected restore failure on child 2")
		}
		return nil
	}
	cr.mu.Unlock()

	_, err = mgr.ForkSandbox(ctx, ForkSandboxRequest{
		SourceSandboxID:  "sb-atomic-src",
		TargetSandboxIDs: []string{"sb-c1", "sb-c2", "sb-c3"},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "injected restore failure on child 2")

	_, err = mgr.GetSandbox(ctx, "sb-c1")
	require.ErrorIs(t, err, ErrNotFound, "first child must be completely rolled back on partial fork failure")
	require.NotNil(t, cr.vmHandle("sb-c1"))
	require.True(t, cr.vmHandle("sb-c1").stopped.Load(), "first child VM must be stopped on rollback")
	require.NotNil(t, cr.vmHandle("sb-c3"))
	require.True(t, cr.vmHandle("sb-c3").stopped.Load(), "third child VM must be stopped on rollback")

	snaps, err := mgr.ListSnapshots(ctx, computestore.SnapshotFilter{SandboxID: "sb-atomic-src"})
	require.NoError(t, err)
	require.Empty(t, snaps, "implicit fork_base snapshot must be cleaned up on atomic fork rollback")

	rootfsBranches, err := h.node.ListBranches(ctx, srcInfo.RootFSDiskID)
	require.NoError(t, err)
	require.Len(t, rootfsBranches, 1, "forked rootfs branches must be deleted on rollback")
	wsBranches, err := h.node.ListBranches(ctx, srcInfo.WorkspaceDiskID)
	require.NoError(t, err)
	require.Len(t, wsBranches, 1, "forked workspace branches must be deleted on rollback")

	explicitSnap, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID:  "sb-atomic-src",
		SnapshotID: "snap-explicit-keep",
	})
	require.NoError(t, err)

	_, err = mgr.ForkSandbox(ctx, ForkSandboxRequest{
		FromSnapshotID:   explicitSnap.SnapshotID,
		TargetSandboxIDs: []string{"sb-e1", "sb-e2"},
	})
	require.Error(t, err)

	kept, err := h.store.GetSnapshot(ctx, explicitSnap.SnapshotID)
	require.NoError(t, err, "explicit FromSnapshotID must NOT be deleted when fork fails")
	require.Equal(t, computestore.SnapshotStateReady, kept.State)
}
