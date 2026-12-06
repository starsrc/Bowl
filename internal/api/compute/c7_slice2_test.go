package compute

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/wschan"
)

type c7FakeBackend struct {
	*fakeComputeBackend

	c7Mu sync.Mutex

	lastExecReq       sandbox.ExecRequest
	execSnapshotID    string
	lastCheckpointReq sandbox.CheckpointRequest
	checkpointResp    sandbox.SnapshotInfo
	checkpointErr     error

	lastListFilter computestore.SnapshotFilter
	snapshots      []sandbox.SnapshotInfo
	listSnapsErr   error

	lastDeleteSnapID string
	deleteSnapErr    error

	lastForkReq sandbox.ForkSandboxRequest
	forkResp    sandbox.ForkSandboxResult
	forkErr     error

	lastRewindReq sandbox.RewindSandboxRequest
	rewindResp    sandbox.RewindSandboxResult
	rewindErr     error

	lastMergeReq sandbox.MergeSandboxRequest
	mergeResp    sandbox.MergeSandboxResult
	mergeErr     error

	lastHibernateID string
	hibernateResp   sandbox.Info
	hibernateErr    error

	lastWakeID string
	wakeResp   sandbox.Info
	wakeErr    error

	wakeCalls     int
	hibernatedIDs map[string]bool
	procListErr   error
	watchSubErr   error
}

func newC7FakeBackend() *c7FakeBackend {
	return &c7FakeBackend{
		fakeComputeBackend: newFakeComputeBackend(),
		hibernatedIDs:      make(map[string]bool),
	}
}

func (f *c7FakeBackend) ExecStartWithResult(ctx context.Context, sandboxID string, req sandbox.ExecRequest) (sandbox.ExecStartResult, error) {
	f.c7Mu.Lock()
	f.lastExecReq = req
	snapID := f.execSnapshotID
	if f.hibernatedIDs[sandboxID] {
		f.hibernatedIDs[sandboxID] = false
		f.wakeCalls++
	}
	f.c7Mu.Unlock()

	resp, err := f.ExecStart(ctx, sandboxID, req)
	if err != nil {
		return sandbox.ExecStartResult{}, err
	}
	return sandbox.ExecStartResult{
		ExecStartResponse: resp,
		SnapshotID:        snapID,
	}, nil
}

func (f *c7FakeBackend) ExecStream(ctx context.Context, sandboxID string, req sandbox.ExecRequest) (*sandbox.ExecSession, error) {
	f.c7Mu.Lock()
	f.lastExecReq = req
	snapID := f.execSnapshotID
	if f.hibernatedIDs[sandboxID] {
		f.hibernatedIDs[sandboxID] = false
		f.wakeCalls++
	}
	f.c7Mu.Unlock()

	sess, err := f.fakeComputeBackend.ExecStream(ctx, sandboxID, req)
	if err != nil {
		return nil, err
	}
	sess.SnapshotID = snapID
	return sess, nil
}

func (f *c7FakeBackend) PTYSpawn(ctx context.Context, sandboxID string, req sandbox.PTYSpawnRequest) (guestproto.PTYSpawnResponse, error) {
	f.c7Mu.Lock()
	if f.hibernatedIDs[sandboxID] {
		f.hibernatedIDs[sandboxID] = false
		f.wakeCalls++
	}
	f.c7Mu.Unlock()
	return f.fakeComputeBackend.PTYSpawn(ctx, sandboxID, req)
}

func (f *c7FakeBackend) ProcList(ctx context.Context, sandboxID string) (guestproto.ProcListResponse, error) {
	f.c7Mu.Lock()
	hib := f.hibernatedIDs[sandboxID]
	customErr := f.procListErr
	f.c7Mu.Unlock()
	if customErr != nil {
		return guestproto.ProcListResponse{}, customErr
	}
	if hib {
		return guestproto.ProcListResponse{}, fmt.Errorf("%w: %s", sandbox.ErrHibernated, sandboxID)
	}
	return f.fakeComputeBackend.ProcList(ctx, sandboxID)
}

func (f *c7FakeBackend) WatchSubscribe(ctx context.Context, sandboxID string, req guestproto.WatchSubscribeRequest) (*sandbox.WatchSession, error) {
	f.c7Mu.Lock()
	hib := f.hibernatedIDs[sandboxID]
	customErr := f.watchSubErr
	f.c7Mu.Unlock()
	if customErr != nil {
		return nil, customErr
	}
	if hib {
		return nil, fmt.Errorf("%w: %s", sandbox.ErrHibernated, sandboxID)
	}
	return f.fakeComputeBackend.WatchSubscribe(ctx, sandboxID, req)
}

func (f *c7FakeBackend) CheckpointSandbox(_ context.Context, req sandbox.CheckpointRequest) (sandbox.SnapshotInfo, error) {
	f.c7Mu.Lock()
	defer f.c7Mu.Unlock()
	f.lastCheckpointReq = req
	if f.checkpointErr != nil {
		return sandbox.SnapshotInfo{}, f.checkpointErr
	}
	return f.checkpointResp, nil
}

func (f *c7FakeBackend) ListSnapshots(_ context.Context, filter computestore.SnapshotFilter) ([]sandbox.SnapshotInfo, error) {
	f.c7Mu.Lock()
	defer f.c7Mu.Unlock()
	f.lastListFilter = filter
	if f.listSnapsErr != nil {
		return nil, f.listSnapsErr
	}
	out := make([]sandbox.SnapshotInfo, 0, len(f.snapshots))
	for i := range f.snapshots {
		s := f.snapshots[i]
		if filter.SandboxID != "" && s.SandboxID != filter.SandboxID {
			continue
		}
		if filter.ParentSnapshotID != "" && s.ParentSnapshotID != filter.ParentSnapshotID {
			continue
		}
		if filter.State != "" && s.State != filter.State {
			continue
		}
		if filter.Kind != "" && s.Kind != filter.Kind {
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

func (f *c7FakeBackend) DeleteSnapshot(_ context.Context, snapshotID string) error {
	f.c7Mu.Lock()
	defer f.c7Mu.Unlock()
	f.lastDeleteSnapID = snapshotID
	return f.deleteSnapErr
}

func (f *c7FakeBackend) ForkSandbox(_ context.Context, req sandbox.ForkSandboxRequest) (sandbox.ForkSandboxResult, error) {
	f.c7Mu.Lock()
	defer f.c7Mu.Unlock()
	f.lastForkReq = req
	if f.forkErr != nil {
		return sandbox.ForkSandboxResult{}, f.forkErr
	}
	return f.forkResp, nil
}

func (f *c7FakeBackend) RewindSandbox(_ context.Context, req sandbox.RewindSandboxRequest) (sandbox.RewindSandboxResult, error) {
	f.c7Mu.Lock()
	defer f.c7Mu.Unlock()
	f.lastRewindReq = req
	if f.rewindErr != nil {
		return sandbox.RewindSandboxResult{}, f.rewindErr
	}
	return f.rewindResp, nil
}

func (f *c7FakeBackend) MergeSandbox(_ context.Context, req sandbox.MergeSandboxRequest) (sandbox.MergeSandboxResult, error) {
	f.c7Mu.Lock()
	defer f.c7Mu.Unlock()
	f.lastMergeReq = req
	if f.mergeErr != nil {
		return sandbox.MergeSandboxResult{}, f.mergeErr
	}
	return f.mergeResp, nil
}

func (f *c7FakeBackend) HibernateSandbox(_ context.Context, sandboxID string) (sandbox.Info, error) {
	f.c7Mu.Lock()
	defer f.c7Mu.Unlock()
	f.lastHibernateID = sandboxID
	if f.hibernateErr != nil {
		return sandbox.Info{}, f.hibernateErr
	}
	f.hibernatedIDs[sandboxID] = true
	return f.hibernateResp, nil
}

func (f *c7FakeBackend) WakeSandbox(_ context.Context, sandboxID string) (sandbox.Info, error) {
	f.c7Mu.Lock()
	defer f.c7Mu.Unlock()
	f.lastWakeID = sandboxID
	if f.wakeErr != nil {
		return sandbox.Info{}, f.wakeErr
	}
	f.hibernatedIDs[sandboxID] = false
	f.wakeCalls++
	return f.wakeResp, nil
}

func startC7TestClient(t *testing.T, backend Backend, auth config.AuthConfig, logger *slog.Logger) computev1connect.ComputeServiceClient {
	t.Helper()
	srv, err := New(Params{
		Backend: backend,
		Auth:    auth,
		Logger:  logger,
	})
	require.NoError(t, err)
	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	ts, httpCli := newH2CTestServer(t, mux)
	return computev1connect.NewComputeServiceClient(httpCli, ts.URL)
}

func TestC7Step51_ComputeProto_GivenServiceDescriptor_ThenNoDiffSandboxRPCExistsAndC7FieldsPresent(t *testing.T) {
	t.Parallel()

	svc := computev1.File_compute_v1_compute_proto.Services().ByName("ComputeService")
	require.NotNil(t, svc)
	require.Nil(t, svc.Methods().ByName("DiffSandbox"), "DiffSandbox RPC is explicitly forbidden by F3-A")

	for _, rpcName := range []string{
		"CheckpointSandbox",
		"ListSnapshots",
		"DeleteSnapshot",
		"ForkSandbox",
		"RewindSandbox",
		"MergeSandbox",
		"HibernateSandbox",
		"WakeSandbox",
	} {
		require.NotNil(t, svc.Methods().ByName(protoreflect.Name(rpcName)), "missing expected C7 RPC %s", rpcName)
	}
}

func TestC7Step51_52_ComputeService_GivenHibernatedSandboxAndLineageFields_ThenMapsAllSandboxAndSnapshotFields(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	uid := uuid.New()
	rootDiskID := uuid.New()
	wsDiskID := uuid.New()
	rootCommitID := uuid.New()
	wsCommitID := uuid.New()

	backend := newC7FakeBackend()
	backend.sandboxes = []sandbox.Info{
		{
			SandboxID:           "sb-child-1",
			SandboxInstanceUID:  uid,
			State:               computestore.StateHibernated,
			RootFSDiskID:        rootDiskID,
			RootFSBranch:        "fork-sb-child-1",
			WorkspaceDiskID:     wsDiskID,
			WorkspaceBranch:     "fork-sb-child-1",
			HibernateSnapshotID: "snap-hib-1",
			SourceSnapshotID:    "snap-fork-base-1",
			ParentSandboxID:     "sb-parent",
			CreatedAt:           now,
			UpdatedAt:           now,
		},
	}
	backend.checkpointResp = sandbox.SnapshotInfo{
		SnapshotID:         "snap-ckpt-1",
		ParentSnapshotID:   "snap-base-0",
		SandboxID:          "sb-child-1",
		SandboxInstanceUID: uid,
		Kind:               computestore.SnapshotKindCheckpoint,
		MemMode:            computestore.SnapshotMemModeDiff,
		State:              computestore.SnapshotStateReady,
		RootFSDiskID:       rootDiskID,
		RootFSBranch:       "fork-sb-child-1",
		RootFSCommitID:     rootCommitID,
		WorkspaceDiskID:    wsDiskID,
		WorkspaceBranch:    "fork-sb-child-1",
		WorkspaceCommitID:  wsCommitID,
		MemSizeMiB:         512,
		VCPUs:              2,
		ChildRefCount:      3,
		CreatedAt:          now,
		UpdatedAt:          now,
	}

	client := startC7TestClient(t, backend, config.AuthConfig{AllowInsecureLoopbackDevVal: true}, nil)

	got, err := client.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: "sb-child-1",
	}))
	require.NoError(t, err)
	sb := got.Msg.GetSandbox()
	require.Equal(t, computev1.SandboxState_SANDBOX_STATE_HIBERNATED, sb.GetState())
	require.Equal(t, "snap-hib-1", sb.GetHibernateSnapshotId())
	require.Equal(t, "snap-fork-base-1", sb.GetSourceSnapshotId())
	require.Equal(t, "sb-parent", sb.GetParentSandboxId())

	ckptResp, err := client.CheckpointSandbox(context.Background(), connect.NewRequest(&computev1.CheckpointSandboxRequest{
		SandboxId: "sb-child-1",
		Label:     "before-refactor",
		MemMode:   "auto",
	}))
	require.NoError(t, err)
	snap := ckptResp.Msg.GetSnapshot()
	require.Equal(t, "snap-ckpt-1", snap.GetSnapshotId())
	require.Equal(t, "snap-base-0", snap.GetParentSnapshotId())
	require.Equal(t, "sb-child-1", snap.GetSandboxId())
	require.Equal(t, uid.String(), snap.GetSandboxInstanceUid())
	require.Equal(t, "checkpoint", snap.GetKind())
	require.Equal(t, "diff", snap.GetMemMode())
	require.Equal(t, "ready", snap.GetState())
	require.Equal(t, rootDiskID.String(), snap.GetRootfsDiskId())
	require.Equal(t, rootCommitID.String(), snap.GetRootfsCommitId())
	require.Equal(t, wsDiskID.String(), snap.GetWorkspaceDiskId())
	require.Equal(t, wsCommitID.String(), snap.GetWorkspaceCommitId())
	require.Equal(t, uint32(512), snap.GetMemSizeMib())
	require.Equal(t, uint32(2), snap.GetVcpus())
	require.Equal(t, int64(3), snap.GetChildRefCount())

	backend.c7Mu.Lock()
	gotCkptReq := backend.lastCheckpointReq
	backend.c7Mu.Unlock()
	require.Equal(t, "sb-child-1", gotCkptReq.SandboxID)
	require.Equal(t, "before-refactor", gotCkptReq.Message)
	require.Equal(t, computestore.SnapshotMemMode(""), gotCkptReq.MemMode)
}

func TestC7Step51_52_ExecSandbox_GivenAutoCheckpointFlags_ThenForwardsModeAndEmitsSnapshotIDInExecStarted(t *testing.T) {
	t.Parallel()

	backend := newC7FakeBackend()
	backend.execOut = []byte("ok\n")
	backend.execExit = guestproto.ProcWaitResponse{ProcID: "proc-fg-1", PID: 1001, ExitCode: 0, Exited: true}
	backend.execSnapshotID = "snap-auto-42"

	client := startC7TestClient(t, backend, config.AuthConfig{AllowInsecureLoopbackDevVal: true}, nil)

	fgStream, err := client.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId:          "sb-1",
		Command:            []string{"echo", "hi"},
		AutoCheckpoint:     true,
		AutoCheckpointMode: "full_vm",
	}))
	require.NoError(t, err)
	var fgStarted *computev1.ExecStarted
	for fgStream.Receive() {
		if st := fgStream.Msg().GetStarted(); st != nil {
			fgStarted = st
		}
	}
	require.NoError(t, fgStream.Err())
	require.NoError(t, fgStream.Close())
	require.NotNil(t, fgStarted)
	require.Equal(t, "snap-auto-42", fgStarted.GetSnapshotId())

	backend.c7Mu.Lock()
	fgReq := backend.lastExecReq
	backend.c7Mu.Unlock()
	require.True(t, fgReq.AutoCheckpoint)
	require.Equal(t, "full_vm", fgReq.AutoCheckpointMode)

	bgStream, err := client.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId:          "sb-1",
		Command:            []string{"sleep", "1"},
		Background:         true,
		AutoCheckpoint:     true,
		AutoCheckpointMode: "workspace",
	}))
	require.NoError(t, err)
	require.True(t, bgStream.Receive())
	require.Equal(t, "snap-auto-42", bgStream.Msg().GetStarted().GetSnapshotId())
	require.False(t, bgStream.Receive())
	require.NoError(t, bgStream.Err())
	require.NoError(t, bgStream.Close())

	badStream, err := client.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId:          "sb-1",
		Command:            []string{"echo", "bad"},
		AutoCheckpoint:     true,
		AutoCheckpointMode: "invalid_mode",
	}))
	require.NoError(t, err)
	require.False(t, badStream.Receive())
	require.Error(t, badStream.Err())
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(badStream.Err()))
	require.NoError(t, badStream.Close())
}

func TestC7Step51_52_ComputeService_GivenAllEightC7RPCs_ThenHandlesHappyPathsAndValidationBounds(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 6, 12, 30, 0, 0, time.UTC)
	baseCommit := uuid.New()
	targetCommit := uuid.New()
	sourceCommit := uuid.New()
	mergeCommit := uuid.New()

	backend := newC7FakeBackend()
	backend.snapshots = []sandbox.SnapshotInfo{
		{
			SnapshotID: "snap-1",
			SandboxID:  "sb-1",
			Kind:       computestore.SnapshotKindCheckpoint,
			MemMode:    computestore.SnapshotMemModeFull,
			State:      computestore.SnapshotStateReady,
			CreatedAt:  now,
		},
		{
			SnapshotID: "snap-hib-1",
			SandboxID:  "sb-1",
			Kind:       computestore.SnapshotKindHibernate,
			MemMode:    computestore.SnapshotMemModeDiff,
			State:      computestore.SnapshotStateReady,
			CreatedAt:  now.Add(time.Second),
		},
	}
	backend.forkResp = sandbox.ForkSandboxResult{
		SourceSnapshotID: "snap-fork-base",
		Sandboxes: []sandbox.Info{
			{SandboxID: "worker-1", State: computestore.StateRunning, ParentSandboxID: "sb-1", SourceSnapshotID: "snap-fork-base"},
			{SandboxID: "worker-2", State: computestore.StateRunning, ParentSandboxID: "sb-1", SourceSnapshotID: "snap-fork-base"},
		},
	}
	backend.rewindResp = sandbox.RewindSandboxResult{
		Sandbox:           sandbox.Info{SandboxID: "sb-1", State: computestore.StateRunning},
		ModeUsed:          sandbox.RewindModeFS,
		VMRestarted:       false,
		WorkspaceCommitID: targetCommit,
	}
	backend.mergeResp = sandbox.MergeSandboxResult{
		BaseCommitID:   baseCommit,
		TargetCommitID: targetCommit,
		SourceCommitID: sourceCommit,
		CommitID:       mergeCommit,
		FastForward:    false,
		UpToDate:       false,
		StrippedCount:  2,
		Summary: disk.DiffSummary{
			Added:     3,
			Modified:  4,
			Deleted:   1,
			Conflicts: 0,
		},
		TargetRebound: true,
	}
	backend.hibernateResp = sandbox.Info{
		SandboxID:           "sb-1",
		State:               computestore.StateHibernated,
		HibernateSnapshotID: "snap-hib-1",
	}
	backend.wakeResp = sandbox.Info{
		SandboxID: "sb-1",
		State:     computestore.StateRunning,
	}

	client := startC7TestClient(t, backend, config.AuthConfig{AllowInsecureLoopbackDevVal: true}, nil)

	listResp, err := client.ListSnapshots(context.Background(), connect.NewRequest(&computev1.ListSnapshotsRequest{
		SandboxId: "sb-1",
		Kind:      "checkpoint",
		State:     "ready",
	}))
	require.NoError(t, err)
	require.Len(t, listResp.Msg.GetSnapshots(), 1)
	require.Equal(t, "snap-1", listResp.Msg.GetSnapshots()[0].GetSnapshotId())

	_, err = client.DeleteSnapshot(context.Background(), connect.NewRequest(&computev1.DeleteSnapshotRequest{
		SnapshotId: "snap-1",
	}))
	require.NoError(t, err)

	_, err = client.DeleteSnapshot(context.Background(), connect.NewRequest(&computev1.DeleteSnapshotRequest{
		SnapshotId: "../escape",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	forkResp, err := client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
		SourceSandboxId: "sb-1",
		Count:           2,
		Prefix:          "worker",
	}))
	require.NoError(t, err)
	require.Equal(t, "snap-fork-base", forkResp.Msg.GetSnapshotId())
	require.Len(t, forkResp.Msg.GetSandboxes(), 2)
	require.Equal(t, "worker-1", forkResp.Msg.GetSandboxes()[0].GetSandboxId())

	_, err = client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
		SourceSandboxId:  "sb-1",
		TargetSandboxIds: []string{"worker-a", "worker-b"},
	}))
	require.NoError(t, err)
	backend.c7Mu.Lock()
	require.Equal(t, []string{"worker-a", "worker-b"}, backend.lastForkReq.TargetSandboxIDs)
	backend.c7Mu.Unlock()

	_, err = client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
		SourceSandboxId: "sb-1",
		Count:           33,
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	tooManyTargets := make([]string, 33)
	for i := range tooManyTargets {
		tooManyTargets[i] = fmt.Sprintf("w-%d", i+1)
	}
	_, err = client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
		SourceSandboxId:  "sb-1",
		TargetSandboxIds: tooManyTargets,
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	rewindResp, err := client.RewindSandbox(context.Background(), connect.NewRequest(&computev1.RewindSandboxRequest{
		SandboxId:               "sb-1",
		TargetWorkspaceCommitId: targetCommit.String(),
		Mode:                    "fs",
	}))
	require.NoError(t, err)
	require.Equal(t, "fs", rewindResp.Msg.GetModeUsed())
	require.False(t, rewindResp.Msg.GetVmRestarted())
	require.Equal(t, "sb-1", rewindResp.Msg.GetSandbox().GetSandboxId())

	_, err = client.RewindSandbox(context.Background(), connect.NewRequest(&computev1.RewindSandboxRequest{
		SandboxId: "sb-1",
		Mode:      "vm",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	stripFalse := false
	mergeResp, err := client.MergeSandbox(context.Background(), connect.NewRequest(&computev1.MergeSandboxRequest{
		SourceSandboxId: "worker-1",
		TargetSandboxId: "sb-1",
		StripPrivBits:   &stripFalse,
		Strategy:        "fail",
		Resolve:         map[string]string{"/app/config.yaml": "theirs"},
		AutoSeal:        true,
		Message:         "merge worker-1",
	}))
	require.NoError(t, err)
	require.Equal(t, baseCommit.String(), mergeResp.Msg.GetBaseCommitId())
	require.Equal(t, targetCommit.String(), mergeResp.Msg.GetTargetCommitId())
	require.Equal(t, sourceCommit.String(), mergeResp.Msg.GetSourceCommitId())
	require.Equal(t, mergeCommit.String(), mergeResp.Msg.GetCommitId())
	require.Equal(t, uint64(2), mergeResp.Msg.GetStrippedCount())
	require.Equal(t, uint64(3), mergeResp.Msg.GetAdded())
	require.Equal(t, uint64(4), mergeResp.Msg.GetModified())
	require.Equal(t, uint64(1), mergeResp.Msg.GetDeleted())
	require.True(t, mergeResp.Msg.GetTargetRebound())

	backend.c7Mu.Lock()
	gotMergeReq := backend.lastMergeReq
	backend.c7Mu.Unlock()
	require.NotNil(t, gotMergeReq.StripPrivBits)
	require.False(t, *gotMergeReq.StripPrivBits)
	require.Equal(t, disk.MergeStrategyFail, gotMergeReq.Strategy)
	require.Equal(t, disk.MergeStrategyTheirs, gotMergeReq.Resolve["/app/config.yaml"])

	_, err = client.MergeSandbox(context.Background(), connect.NewRequest(&computev1.MergeSandboxRequest{
		SourceSandboxId: "worker-1",
		TargetSandboxId: "sb-1",
	}))
	require.NoError(t, err)
	backend.c7Mu.Lock()
	require.Nil(t, backend.lastMergeReq.StripPrivBits)
	backend.c7Mu.Unlock()

	_, err = client.MergeSandbox(context.Background(), connect.NewRequest(&computev1.MergeSandboxRequest{
		SourceSandboxId: "sb-1",
		TargetSandboxId: "sb-1",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	hibResp, err := client.HibernateSandbox(context.Background(), connect.NewRequest(&computev1.HibernateSandboxRequest{
		SandboxId: "sb-1",
	}))
	require.NoError(t, err)
	require.Equal(t, computev1.SandboxState_SANDBOX_STATE_HIBERNATED, hibResp.Msg.GetSandbox().GetState())
	require.NotNil(t, hibResp.Msg.GetSnapshot())
	require.Equal(t, "snap-hib-1", hibResp.Msg.GetSnapshot().GetSnapshotId())

	wakeResp, err := client.WakeSandbox(context.Background(), connect.NewRequest(&computev1.WakeSandboxRequest{
		SandboxId: "sb-1",
	}))
	require.NoError(t, err)
	require.Equal(t, computev1.SandboxState_SANDBOX_STATE_RUNNING, wakeResp.Msg.GetSandbox().GetState())
}

func TestC7Step52_ToConnectError_GivenC7DomainErrors_ThenMapsCodesBlockersAndDistinguishesNotFoundResources(t *testing.T) {
	t.Parallel()

	backend := newC7FakeBackend()
	client := startC7TestClient(t, backend, config.AuthConfig{AllowInsecureLoopbackDevVal: true}, nil)

	_, err := client.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: "sb-missing",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
	require.Contains(t, err.Error(), "sandbox")

	backend.deleteSnapErr = computestore.ErrSnapshotNotFound
	_, err = client.DeleteSnapshot(context.Background(), connect.NewRequest(&computev1.DeleteSnapshotRequest{
		SnapshotId: "snap-missing",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
	require.Contains(t, err.Error(), "snapshot")

	backend.procListErr = &guestproto.RPCError{Code: "NOT_FOUND", Message: "proc-99 not found"}
	_, err = client.ListSandboxProcesses(context.Background(), connect.NewRequest(&computev1.ListSandboxProcessesRequest{
		SandboxId: "sb-1",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
	require.Contains(t, err.Error(), "process")
	backend.procListErr = nil

	backend.mergeErr = disk.ErrNotFound
	_, err = client.MergeSandbox(context.Background(), connect.NewRequest(&computev1.MergeSandboxRequest{
		SourceSandboxId: "sb-a",
		TargetSandboxId: "sb-b",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
	require.Contains(t, err.Error(), "disk")

	backend.deleteSnapErr = fmt.Errorf("%w: %w", sandbox.ErrSnapshotBlocked, &computestore.SnapshotBlockedError{
		SnapshotID:           "snap-base",
		ChildSnapshotIDs:     []string{"snap-diff-1", "snap-diff-2"},
		HibernatedSandboxIDs: []string{"sb-hib-1"},
		ActiveLeaseIDs:       []string{"sb-child-live"},
	})
	_, err = client.DeleteSnapshot(context.Background(), connect.NewRequest(&computev1.DeleteSnapshotRequest{
		SnapshotId: "snap-base",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
	require.Contains(t, err.Error(), "child_snapshots")
	require.Contains(t, err.Error(), "snap-diff-1")
	require.Contains(t, err.Error(), "hibernated_sandboxes")
	require.Contains(t, err.Error(), "sb-hib-1")
	require.Contains(t, err.Error(), "active_leases")
	require.Contains(t, err.Error(), "sb-child-live")

	backend.rewindErr = &sandbox.RewindRestartRequiredError{
		SandboxID:       "sb-1",
		Reason:          sandbox.RewindReasonOpenInodeConflict,
		ConflictingInos: []uint64{101, 202},
	}
	_, err = client.RewindSandbox(context.Background(), connect.NewRequest(&computev1.RewindSandboxRequest{
		SandboxId:        "sb-1",
		TargetSnapshotId: "snap-1",
		Mode:             "auto",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
	require.Contains(t, err.Error(), sandbox.RewindReasonOpenInodeConflict)
	require.Contains(t, err.Error(), "101")
	require.Contains(t, err.Error(), "202")
	require.Contains(t, err.Error(), "allow_vm_restart=true")
	require.Contains(t, err.Error(), "mode=vm")

	backend.rewindErr = &sandbox.RewindRestartRequiredError{
		SandboxID: "sb-1",
		Reason:    sandbox.RewindReasonRootFSChanged,
	}
	_, err = client.RewindSandbox(context.Background(), connect.NewRequest(&computev1.RewindSandboxRequest{
		SandboxId:        "sb-1",
		TargetSnapshotId: "snap-1",
		Mode:             "auto",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
	require.Contains(t, err.Error(), sandbox.RewindReasonRootFSChanged)
	require.Contains(t, err.Error(), "allow_vm_restart=true")
	require.Contains(t, err.Error(), "mode=vm")

	backend.mergeErr = &disk.ErrMergeConflict{
		Report: disk.MergeConflictReport{
			TotalConflicts: 1,
			Conflicts: []disk.MergeConflict{
				{Path: []byte("/workspace/main.go"), Kind: disk.ConflictContent},
			},
		},
	}
	_, err = client.MergeSandbox(context.Background(), connect.NewRequest(&computev1.MergeSandboxRequest{
		SourceSandboxId: "sb-a",
		TargetSandboxId: "sb-b",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeAborted, connect.CodeOf(err))
	require.Contains(t, err.Error(), "/workspace/main.go")

	backend.forkErr = fmt.Errorf("%w: %w", sandbox.ErrAlreadyExists, computestore.ErrSandboxHibernated)
	_, err = client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
		SourceSandboxId: "sb-a",
		Count:           1,
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeAlreadyExists, connect.CodeOf(err))

	backend.checkpointErr = computestore.ErrInvalidRequest
	_, err = client.CheckpointSandbox(context.Background(), connect.NewRequest(&computev1.CheckpointSandboxRequest{
		SandboxId: "sb-1",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
}

func TestC7Step52_F2AAutoWakeBoundary_GivenHibernatedSandbox_ThenReadOnlyRejectsWithoutWakeAndMutatingAutoWakes(t *testing.T) {
	t.Parallel()

	backend := newC7FakeBackend()
	backend.hibernatedIDs["sb-hib"] = true
	backend.execOut = []byte("woken\n")
	backend.execExit = guestproto.ProcWaitResponse{ProcID: "proc-fg-1", PID: 1001, ExitCode: 0, Exited: true}

	client := startC7TestClient(t, backend, config.AuthConfig{AllowInsecureLoopbackDevVal: true}, nil)

	_, listErr := client.ListSandboxProcesses(context.Background(), connect.NewRequest(&computev1.ListSandboxProcessesRequest{
		SandboxId: "sb-hib",
	}))
	require.Error(t, listErr)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(listErr))
	require.Contains(t, listErr.Error(), "hibernated")

	watchStream, err := client.WatchSandboxFiles(context.Background(), connect.NewRequest(&computev1.WatchSandboxFilesRequest{
		SandboxId: "sb-hib",
		Path:      "/workspace",
	}))
	require.NoError(t, err)
	require.False(t, watchStream.Receive())
	require.Error(t, watchStream.Err())
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(watchStream.Err()))
	require.Contains(t, watchStream.Err().Error(), "hibernated")
	require.NoError(t, watchStream.Close())

	backend.c7Mu.Lock()
	require.Equal(t, 0, backend.wakeCalls, "read-only ListSandboxProcesses and WatchSandboxFiles must never wake a hibernated sandbox")
	require.True(t, backend.hibernatedIDs["sb-hib"])
	backend.c7Mu.Unlock()

	execStream, err := client.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId: "sb-hib",
		Command:   []string{"echo", "woken"},
	}))
	require.NoError(t, err)
	var out bytes.Buffer
	for execStream.Receive() {
		if chunk := execStream.Msg().GetStdout(); len(chunk) > 0 {
			out.Write(chunk)
		}
	}
	require.NoError(t, execStream.Err())
	require.NoError(t, execStream.Close())
	require.Equal(t, "woken\n", out.String())

	backend.c7Mu.Lock()
	require.Equal(t, 1, backend.wakeCalls)
	backend.hibernatedIDs["sb-hib"] = true
	backend.c7Mu.Unlock()

	ptyStream := client.PTYSandbox(context.Background())
	require.NoError(t, ptyStream.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Spawn{
			Spawn: &computev1.PTYSpawnInit{
				SandboxId: "sb-hib",
				Command:   []string{"/bin/sh"},
			},
		},
	}))
	ready, err := ptyStream.Receive()
	require.NoError(t, err)
	require.NotNil(t, ready.GetReady())
	require.NoError(t, ptyStream.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Detach{Detach: &computev1.PTYDetach{}},
	}))
	require.NoError(t, ptyStream.CloseRequest())
	_, _ = ptyStream.Receive()

	backend.c7Mu.Lock()
	require.Equal(t, 2, backend.wakeCalls)
	backend.c7Mu.Unlock()
}

func TestC7Step52_Redaction_GivenSecretsInSnapshotLastErrorAndC7Errors_ThenSanitizesResponsesAndLogs(t *testing.T) {
	t.Parallel()

	grantSecret := []byte("0123456789abcdef0123456789abcdef")
	grantToken, err := wschan.IssueToken(grantSecret, wschan.Grant{
		DiskID:             uuid.New(),
		Branch:             "main",
		SandboxInstanceUID: uuid.New(),
		ExpiresAt:          time.Now().UTC().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	const bearerToken = "c7-bearer-secret-token-7777"

	var logBuf lockedBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	backend := newC7FakeBackend()
	backend.snapshots = []sandbox.SnapshotInfo{
		{
			SnapshotID: "snap-err-1",
			SandboxID:  "sb-1",
			State:      computestore.SnapshotStateCreating,
			LastError:  "failed with grant=" + grantToken + " Authorization: Bearer " + bearerToken,
		},
	}
	backend.hibernateErr = errors.New("hibernate failed with token=" + grantToken)

	client := startC7TestClient(t, backend, config.AuthConfig{TokenVal: bearerToken}, logger)

	listReq := connect.NewRequest(&computev1.ListSnapshotsRequest{SandboxId: "sb-1"})
	listReq.Header().Set("Authorization", "Bearer "+bearerToken)
	listResp, err := client.ListSnapshots(context.Background(), listReq)
	require.NoError(t, err)
	require.Len(t, listResp.Msg.GetSnapshots(), 1)
	require.NotContains(t, listResp.Msg.GetSnapshots()[0].GetLastError(), grantToken)
	require.NotContains(t, listResp.Msg.GetSnapshots()[0].GetLastError(), bearerToken)

	hibReq := connect.NewRequest(&computev1.HibernateSandboxRequest{SandboxId: "sb-1"})
	hibReq.Header().Set("Authorization", "Bearer "+bearerToken)
	_, hibErr := client.HibernateSandbox(context.Background(), hibReq)
	require.Error(t, hibErr)
	require.NotContains(t, hibErr.Error(), grantToken)
	require.NotContains(t, hibErr.Error(), bearerToken)

	logs := logBuf.String()
	require.NotContains(t, logs, grantToken)
	require.NotContains(t, logs, bearerToken)
}
