package sandbox

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
)

func writeWorkspaceFileWithMode(t *testing.T, ctx context.Context, node *disk.NodeStore, diskID uuid.UUID, branch, name string, mode uint32, data []byte) uint64 {
	t.Helper()
	bmList, err := node.ListBranches(ctx, diskID)
	require.NoError(t, err)
	var epoch uint64
	for _, b := range bmList {
		if b.Name == branch {
			epoch = b.WriterEpoch
			break
		}
	}
	wctx := disk.WithWriterEpoch(ctx, epoch)
	b := disk.NewBranchBackend(node, diskID, branch)
	ino, err := b.Create(wctx, disk.RootIno, name, disk.ModeRegular|mode, 0, 0)
	if errors.Is(err, disk.ErrExist) {
		_, ino, err = b.Lookup(wctx, disk.RootIno, name)
	}
	require.NoError(t, err)
	size := uint64(0)
	_, err = b.SetAttr(wctx, ino.Ino, disk.SetAttrReq{Size: &size})
	require.NoError(t, err)
	_, _, err = b.WriteWithOptions(wctx, ino.Ino, 0, data, disk.WriteOptions{})
	require.NoError(t, err)
	fullMode := disk.ModeRegular | mode
	_, err = b.SetAttr(wctx, ino.Ino, disk.SetAttrReq{Mode: &fullMode})
	require.NoError(t, err)
	return ino.Ino
}

func TestC7Step50_MergeSandbox_LiveTarget_DefaultStripPrivBits_ResolveAndDryRun(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	targetInfo, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-merge-tgt"})
	require.NoError(t, err)

	writeWorkspaceFile(t, ctx, h.node, targetInfo.WorkspaceDiskID, targetInfo.WorkspaceBranch, "shared.txt", []byte("base"))

	forkRes, err := mgr.ForkSandbox(ctx, ForkSandboxRequest{
		SourceSandboxID:  "sb-merge-tgt",
		TargetSandboxIDs: []string{"sb-merge-src"},
	})
	require.NoError(t, err)
	srcInfo := forkRes.Sandboxes[0]

	writeWorkspaceFile(t, ctx, h.node, targetInfo.WorkspaceDiskID, targetInfo.WorkspaceBranch, "shared.txt", []byte("target-edit"))
	writeWorkspaceFile(t, ctx, h.node, srcInfo.WorkspaceDiskID, srcInfo.WorkspaceBranch, "shared.txt", []byte("source-edit"))
	writeWorkspaceFileWithMode(t, ctx, h.node, srcInfo.WorkspaceDiskID, srcInfo.WorkspaceBranch, "priv.bin", 0o4755, []byte("suid-bin"))

	dryRes, err := mgr.MergeSandbox(ctx, MergeSandboxRequest{
		SourceSandboxID: "sb-merge-src",
		TargetSandboxID: "sb-merge-tgt",
		Strategy:        disk.MergeStrategyFail,
		Resolve: map[string]disk.MergeStrategy{
			"shared.txt": disk.MergeStrategyTheirs,
		},
		DryRun:   true,
		AutoSeal: true,
	})
	require.NoError(t, err)
	require.False(t, dryRes.TargetRebound)
	require.Equal(t, uint64(1), dryRes.StrippedCount, "StripPrivBits must default to true")

	gotBefore, err := readWorkspaceFile(t, ctx, h.node, targetInfo.WorkspaceDiskID, targetInfo.WorkspaceBranch, "shared.txt")
	require.NoError(t, err)
	require.Equal(t, []byte("target-edit"), gotBefore, "DryRun must not mutate target workspace")

	mergeRes, err := mgr.MergeSandbox(ctx, MergeSandboxRequest{
		SourceSandboxID: "sb-merge-src",
		TargetSandboxID: "sb-merge-tgt",
		Strategy:        disk.MergeStrategyFail,
		Resolve: map[string]disk.MergeStrategy{
			"shared.txt": disk.MergeStrategyTheirs,
		},
		AutoSeal: true,
	})
	require.NoError(t, err)
	require.True(t, mergeRes.TargetRebound, "live-target merge must rebind and drop caches on target guest")
	require.Equal(t, uint64(1), mergeRes.StrippedCount)

	tgtGS := cr.guestState("sb-merge-tgt")
	tgtGS.mu.Lock()
	require.GreaterOrEqual(t, tgtGS.postRestoreCalls, 1)
	require.True(t, tgtGS.lastPostRestore.DropCaches)
	require.NotNil(t, tgtGS.lastPostRestore.Workspace)
	require.NotEmpty(t, tgtGS.lastPostRestore.Workspace.Token)
	require.Equal(t, mergeRes.WriterEpoch, tgtGS.lastPostRestore.Workspace.WriterEpoch)
	tgtGS.mu.Unlock()

	gotAfter, err := readWorkspaceFile(t, ctx, h.node, targetInfo.WorkspaceDiskID, targetInfo.WorkspaceBranch, "shared.txt")
	require.NoError(t, err)
	require.Equal(t, []byte("source-edit"), gotAfter)

	b := disk.NewBranchBackend(h.node, targetInfo.WorkspaceDiskID, targetInfo.WorkspaceBranch)
	_, privIno, err := b.Lookup(ctx, disk.RootIno, "priv.bin")
	require.NoError(t, err)
	require.Zero(t, privIno.Mode&(disk.ModeSetUID|disk.ModeSetGID), "setuid/setgid bits must be stripped by default")
}

func TestC7Step50_HibernateAndWake_PreservesDisksSingleFlightAndAutoWakeBoundary(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	created, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-hib"})
	require.NoError(t, err)
	origVM := cr.vmHandle("sb-hib")

	hibInfo, err := mgr.HibernateSandbox(ctx, "sb-hib")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, hibInfo.State)
	require.NotEmpty(t, hibInfo.HibernateSnapshotID)
	require.True(t, origVM.stopped.Load())

	_, err = h.node.GetDisk(ctx, created.RootFSDiskID)
	require.NoError(t, err, "hibernate must preserve rootfs disk")
	_, err = h.node.GetDisk(ctx, created.WorkspaceDiskID)
	require.NoError(t, err, "hibernate must preserve workspace disk")

	var blockedErr *SnapshotBlockedError
	err = mgr.DeleteSnapshot(ctx, hibInfo.HibernateSnapshotID)
	require.ErrorAs(t, err, &blockedErr)
	require.Equal(t, []string{"sb-hib"}, blockedErr.HibernatedSandboxIDs)

	gotInfo, err := mgr.GetSandbox(ctx, "sb-hib")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, gotInfo.State, "GetSandbox must NOT auto-wake")

	allInfos, err := mgr.ListSandboxes(ctx)
	require.NoError(t, err)
	require.Len(t, allInfos, 1)
	require.Equal(t, computestore.StateHibernated, allInfos[0].State, "ListSandboxes must NOT auto-wake")

	_, err = mgr.ProcList(ctx, "sb-hib")
	require.ErrorIs(t, err, ErrHibernated, "ProcList must NOT auto-wake hibernated sandbox")

	_, err = mgr.WatchSubscribe(ctx, "sb-hib", guestproto.WatchSubscribeRequest{Path: "/workspace"})
	require.ErrorIs(t, err, ErrHibernated, "WatchSubscribe must NOT auto-wake hibernated sandbox")

	cr.mu.Lock()
	cr.onRestore = func(_ context.Context, _ firecracker.RestoreSpec) error {
		return errors.New("transient wake restore error")
	}
	cr.mu.Unlock()

	_, err = mgr.WakeSandbox(ctx, "sb-hib")
	require.Error(t, err)

	stillHib, err := mgr.GetSandbox(ctx, "sb-hib")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, stillHib.State, "failed WakeSandbox must AbortWake and preserve StateHibernated")

	restoreEntered := make(chan struct{})
	releaseRestore := make(chan struct{})
	var restoreCalls atomic.Int32
	cr.mu.Lock()
	cr.onRestore = func(_ context.Context, _ firecracker.RestoreSpec) error {
		if restoreCalls.Add(1) == 1 {
			close(restoreEntered)
			<-releaseRestore
		}
		return nil
	}
	cr.mu.Unlock()

	const callers = 4
	var wg sync.WaitGroup
	errs := make([]error, callers)
	for i := range callers {
		wg.Go(func() {
			if i%2 == 0 {
				_, errs[i] = mgr.ExecStart(ctx, "sb-hib", ExecRequest{Command: []string{"echo", "wake"}, Background: true})
				return
			}
			_, errs[i] = mgr.PTYSpawn(ctx, "sb-hib", PTYSpawnRequest{Command: []string{"sh"}})
		})
	}

	<-restoreEntered
	lateErrs := make([]error, 2)
	var lateWG sync.WaitGroup
	lateWG.Go(func() {
		_, lateErrs[0] = mgr.ExecStart(ctx, "sb-hib", ExecRequest{Command: []string{"echo", "late-wake"}, Background: true})
	})
	lateWG.Go(func() {
		_, lateErrs[1] = mgr.PTYSpawn(ctx, "sb-hib", PTYSpawnRequest{Command: []string{"sh"}})
	})
	time.Sleep(25 * time.Millisecond)
	close(releaseRestore)
	wg.Wait()
	lateWG.Wait()

	for i := range callers {
		require.NoError(t, errs[i], "caller %d should succeed via single-flight auto-wake", i)
	}
	for i := range lateErrs {
		require.NoError(t, lateErrs[i], "late mid-wake caller %d must join in-flight single-flight wake", i)
	}
	require.Equal(t, int32(1), restoreCalls.Load(), "concurrent wake/auto-wake callers must share a single restore attempt")

	wokeInfo, err := mgr.GetSandbox(ctx, "sb-hib")
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, wokeInfo.State)
}

func TestC7Step50_IdleReaper_ChecksActiveOpsAndGuestProcListBeforeHibernating(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	disabledOpts := h.baseOptions()
	disabledOpts.SnapshotDir = filepath.Join(h.dir, "snaps-disabled")
	disabledOpts.IdleTimeout = 0
	disabledOpts.IdleReaperInterval = 10 * time.Millisecond
	disabledOpts.Now = nowFn
	disabledMgr, err := newManagerWithRuntime(disabledOpts, rt)
	require.NoError(t, err)
	disabledMgr.StartIdleReaper(ctx)
	disabledMgr.StopIdleReaper()

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps-reaper")
	opts.IdleTimeout = 5 * time.Minute
	opts.IdleReaperInterval = 15 * time.Millisecond
	opts.Now = nowFn
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-idle"})
	require.NoError(t, err)

	gs := cr.guestState("sb-idle")
	gs.mu.Lock()
	gs.procs = []guestproto.ProcessInfo{
		{ProcID: "bg-1", PID: 55, State: "running", Background: true},
	}
	gs.mu.Unlock()

	sess, err := mgr.ExecStream(ctx, "sb-idle", ExecRequest{Command: []string{"echo", "active"}})
	require.NoError(t, err)

	mgr.StartIdleReaper(ctx)
	defer mgr.StopIdleReaper()

	advanceClock(10 * time.Minute)
	time.Sleep(60 * time.Millisecond)

	info, err := mgr.GetSandbox(ctx, "sb-idle")
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, info.State, "reaper must NOT hibernate while activeOps > 0")

	require.NoError(t, sess.Close())
	advanceClock(10 * time.Minute)
	time.Sleep(60 * time.Millisecond)

	info, err = mgr.GetSandbox(ctx, "sb-idle")
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, info.State, "reaper must NOT hibernate while guest ProcList reports running process")

	gs.mu.Lock()
	gs.procs = []guestproto.ProcessInfo{
		{ProcID: "bg-1", PID: 55, State: "exited", Background: true},
	}
	gs.mu.Unlock()

	require.Eventually(t, func() bool {
		cur, gErr := mgr.GetSandbox(ctx, "sb-idle")
		return gErr == nil && cur.State == computestore.StateHibernated
	}, 2*time.Second, 20*time.Millisecond, "reaper must hibernate sandbox once idle >= IdleTimeout, activeOps == 0, and zero running guest procs")
}
