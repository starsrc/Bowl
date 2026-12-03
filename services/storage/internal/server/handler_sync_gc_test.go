package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/syncer"
	"github.com/starsrc/bowl/services/storage/internal/config"
)

type syncTestEnv struct {
	server *Server
	node   *disk.NodeStore
	syncer *syncer.Syncer
	store  syncer.ObjectStore
	client storagev1connect.StorageServiceClient
	logs   *bytes.Buffer
}

func newSyncTestEnv(t *testing.T, nodeID string, store syncer.ObjectStore, maxConcurrent int) *syncTestEnv {
	t.Helper()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	var (
		s       *syncer.Syncer
		syncErr error
	)
	if store != nil {
		s, syncErr = syncer.New(syncer.Options{
			Node:   node,
			Store:  store,
			NodeID: nodeID,
		})
		require.NoError(t, syncErr)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	srv, err := New(Params{
		Config:             config.ServerConfig{},
		Node:               node,
		Syncer:             s,
		ObjectStore:        store,
		MaxConcurrentSyncs: maxConcurrent,
		Logger:             logger,
	})
	require.NoError(t, err)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	return &syncTestEnv{
		server: srv,
		node:   node,
		syncer: s,
		store:  store,
		client: storagev1connect.NewStorageServiceClient(ts.Client(), ts.URL),
		logs:   &logBuf,
	}
}

func (e *syncTestEnv) createDiskWithFile(t *testing.T, name, fileName string, content []byte) (diskID, commitID string) {
	t.Helper()
	ctx := context.Background()
	resp, err := e.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     name,
		MaxBytes: 64 << 20,
	}))
	require.NoError(t, err)
	diskID = resp.Msg.GetDisk().GetDiskId()
	uid := uuid.MustParse(diskID)

	require.NoError(t, e.node.WithDisk(ctx, uid, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(ctx, disk.DefaultBranchName, disk.RootIno, fileName, 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, disk.DefaultBranchName, f.Ino, 0, content)
		return wErr
	}))
	cmt, err := e.node.Commit(ctx, uid, disk.DefaultBranchName, "commit-"+fileName)
	require.NoError(t, err)
	return diskID, cmt.ID.String()
}

func TestSyncControlPlane_PureLocalModeAndValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	env := newSyncTestEnv(t, "local-only", nil, 4)

	diskID, _ := env.createDiskWithFile(t, "local-disk", "hello.txt", []byte("world"))

	gotDisk, err := env.client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.False(t, gotDisk.Msg.GetDisk().GetSyncBound())

	_, err = env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "ESYNCUNCONFIGURED")

	maxBytes := uint64(64 << 20)
	_, err = env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       uuid.Must(uuid.NewV7()).String(),
		Bound:        true,
		AttachRemote: true,
		MaxBytes:     &maxBytes,
	}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "ESYNCUNCONFIGURED")

	_, err = env.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "ESYNCUNCONFIGURED")

	gcResp, err := env.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_LOCAL_FULL, gcResp.Msg.GetMode())

	_, err = env.node.BindSync(ctx, uuid.MustParse(diskID), true)
	require.NoError(t, err)

	localWorkGC, err := env.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    diskID,
		LocalOnly: true,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_LOCAL_WORK_ONLY, localWorkGC.Msg.GetMode())

	_, err = env.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    diskID,
		LocalOnly: false,
	}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "ESYNCUNCONFIGURED")

	unbindResp, err := env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  false,
	}))
	require.NoError(t, err)
	require.False(t, unbindResp.Msg.GetDisk().GetSyncBound())

	_, err = env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        false,
		AttachRemote: true,
		MaxBytes:     &maxBytes,
	}))
	requireConnectErr(t, err, connect.CodeInvalidArgument, "EINVAL")

	_, err = env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
	}))
	requireConnectErr(t, err, connect.CodeInvalidArgument, "EINVAL")

	tooLongName := strings.Repeat("a", 256)
	_, err = env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
		Name:         &tooLongName,
		MaxBytes:     &maxBytes,
	}))
	requireConnectErr(t, err, connect.CodeInvalidArgument, "ENAMETOOLONG")
}

func TestSyncControlPlane_BindSyncPeerAttachUnbindAndGlobalGC(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := syncer.NewMemObjectStore(func() time.Time {
		return time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	})

	envA := newSyncTestEnv(t, "node-a", store, 4)
	envB := newSyncTestEnv(t, "node-b", store, 4)

	payload := bytes.Repeat([]byte{0x42}, 16384)
	diskID, _ := envA.createDiskWithFile(t, "shared", "data.bin", payload)
	uid := uuid.MustParse(diskID)

	_, err := envA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "ENOTSYNCBOUND")

	bindResp, err := envA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)
	require.True(t, bindResp.Msg.GetDisk().GetSyncBound())

	listResp, err := envA.client.ListDisks(ctx, connect.NewRequest(&storagev1.ListDisksRequest{}))
	require.NoError(t, err)
	require.Len(t, listResp.Msg.GetDisks(), 1)
	require.True(t, listResp.Msg.GetDisks()[0].GetSyncBound())

	syncResp, err := envA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.GreaterOrEqual(t, syncResp.Msg.GetCommitsPushed(), uint64(2))
	require.NotEmpty(t, syncResp.Msg.GetManifestEtag())

	maxBytes := uint64(64 << 20)
	missingID := uuid.Must(uuid.NewV7()).String()
	_, err = envB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       missingID,
		Bound:        true,
		AttachRemote: true,
		MaxBytes:     &maxBytes,
	}))
	requireConnectErr(t, err, connect.CodeNotFound, "ENOENT")
	_, getMissingErr := envB.client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: missingID}))
	requireConnectErr(t, getMissingErr, connect.CodeNotFound, "ENOENT")

	peerName := "shared-peer-b"
	attachResp, err := envB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
		Name:         &peerName,
		MaxBytes:     &maxBytes,
	}))
	require.NoError(t, err)
	require.True(t, attachResp.Msg.GetDisk().GetSyncBound())
	require.Equal(t, peerName, attachResp.Msg.GetDisk().GetName())
	require.NotNil(t, attachResp.Msg.GetInitialSync())
	require.GreaterOrEqual(t, attachResp.Msg.GetInitialSync().GetCommitsPulled(), uint64(2))

	_, err = envB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
		MaxBytes:     &maxBytes,
	}))
	requireConnectErr(t, err, connect.CodeAlreadyExists, "EEXIST")

	require.NoError(t, envB.node.WithDisk(ctx, uid, func(ds *disk.DiskStore) error {
		ent, _, lErr := ds.Lookup(ctx, disk.DefaultBranchName, disk.RootIno, "data.bin")
		require.NoError(t, lErr)
		got, rErr := ds.Read(ctx, disk.DefaultBranchName, ent.Ino, 0, len(payload))
		require.NoError(t, rErr)
		require.Equal(t, payload, got)
		return nil
	}))

	_, err = envA.node.ForkBranch(ctx, uid, disk.DefaultBranchName, "ephemeral", uuid.Nil)
	require.NoError(t, err)
	require.NoError(t, envA.node.WithDisk(ctx, uid, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(ctx, "ephemeral", disk.RootIno, "dead.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, "ephemeral", f.Ino, 0, bytes.Repeat([]byte{0x99}, 8192))
		return wErr
	}))
	_, err = envA.node.Commit(ctx, uid, "ephemeral", "dead-commit")
	require.NoError(t, err)
	_, err = envA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.NoError(t, envA.node.DeleteBranch(ctx, uid, "ephemeral"))
	_, err = envA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	gcResp, err := envA.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    diskID,
		LocalOnly: false,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_GLOBAL_S3, gcResp.Msg.GetMode())
	require.Equal(t, uint64(1), gcResp.Msg.GetCommitsPruned())
	require.GreaterOrEqual(t, gcResp.Msg.GetRemoteObjectsDeleted(), uint64(2))
	require.NotNil(t, gcResp.Msg.GetPreGcSync())

	unbindResp, err := envB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  false,
	}))
	require.NoError(t, err)
	require.False(t, unbindResp.Msg.GetDisk().GetSyncBound())

	require.NoError(t, envB.node.WithDisk(ctx, uid, func(ds *disk.DiskStore) error {
		st, stErr := ds.GetSyncState()
		require.NoError(t, stErr)
		require.Empty(t, st.SyncedBranches)
		return nil
	}))
	_, headErr := store.HeadObject(ctx, syncer.ManifestKey(uid))
	require.NoError(t, headErr, "unbinding must leave remote S3 manifest untouched")

	_, err = envA.client.DeleteDisk(ctx, connect.NewRequest(&storagev1.DeleteDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	_, headErr = store.HeadObject(ctx, syncer.ManifestKey(uid))
	require.NoError(t, headErr, "DeleteDisk must delete local replica only and leave remote S3 objects untouched")
}

type failingPullStore struct {
	syncer.ObjectStore
	failGet atomic.Bool
	rawErr  error
}

func (s *failingPullStore) GetObject(ctx context.Context, key string) ([]byte, syncer.ObjectMeta, error) {
	if s.failGet.Load() {
		return nil, syncer.ObjectMeta{}, s.rawErr
	}
	return s.ObjectStore.GetObject(ctx, key)
}

func TestSyncControlPlane_AttachPullFailureDeletesShellAndSanitizesS3Error(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mem := syncer.NewMemObjectStore(func() time.Time {
		return time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	})
	envA := newSyncTestEnv(t, "node-a", mem, 4)

	diskID, _ := envA.createDiskWithFile(t, "origin", "f.txt", []byte("data"))
	_, err := envA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)
	_, err = envA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	secretRawErr := errors.New("operation error S3: GetObject, https://minio.secret.internal:9000/private-prod-bucket, accessKey=AKIA_LEAK_TOKEN: 503 SlowDown")
	faultStore := &failingPullStore{
		ObjectStore: mem,
		rawErr:      secretRawErr,
	}
	faultStore.failGet.Store(true)

	envB := newSyncTestEnv(t, "node-b", faultStore, 4)
	maxBytes := uint64(64 << 20)
	_, err = envB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
		MaxBytes:     &maxBytes,
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.NotContains(t, err.Error(), "minio.secret.internal")
	require.NotContains(t, err.Error(), "private-prod-bucket")
	require.NotContains(t, err.Error(), "AKIA_LEAK_TOKEN")
	require.Contains(t, envB.logs.String(), "minio.secret.internal", "full S3 error must be logged server-side")

	_, getErr := envB.client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	requireConnectErr(t, getErr, connect.CodeNotFound, "ENOENT")
}

func TestSyncControlPlane_WrappedS3CancelAndDeadlineErrorsAreSanitized(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		name     string
		cause    error
		wantCode connect.Code
	}{
		{
			name:     "WrappedContextCanceled",
			cause:    context.Canceled,
			wantCode: connect.CodeCanceled,
		},
		{
			name:     "WrappedContextDeadlineExceeded",
			cause:    context.DeadlineExceeded,
			wantCode: connect.CodeDeadlineExceeded,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mem := syncer.NewMemObjectStore(func() time.Time {
				return time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
			})
			rawWrapped := errors.Join(
				errors.New("operation error S3: GetObject, https://minio.secret.internal:9000/private-prod-bucket/disks/123/manifest.json, accessKey=AKIA_LEAK_TOKEN"),
				tc.cause,
			)
			faultStore := &failingPullStore{
				ObjectStore: mem,
				rawErr:      rawWrapped,
			}
			faultStore.failGet.Store(true)

			env := newSyncTestEnv(t, "node-cancel-sanitize", faultStore, 4)
			diskID, _ := env.createDiskWithFile(t, "cancel-disk", "f.txt", []byte("payload"))
			_, err := env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
				DiskId: diskID,
				Bound:  true,
			}))
			require.NoError(t, err)

			_, directErr := env.server.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
				DiskId: diskID,
			}))
			require.Error(t, directErr)
			require.Equal(t, tc.wantCode, connect.CodeOf(directErr))
			require.NotContains(t, directErr.Error(), "minio.secret.internal")
			require.NotContains(t, directErr.Error(), "private-prod-bucket")
			require.NotContains(t, directErr.Error(), "AKIA_LEAK_TOKEN")
			require.Contains(t, env.logs.String(), "minio.secret.internal", "full S3 cancel/deadline error must be logged server-side")

			_, wireErr := env.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
				DiskId: diskID,
			}))
			require.Error(t, wireErr)
			require.Equal(t, tc.wantCode, connect.CodeOf(wireErr))
			require.NotContains(t, wireErr.Error(), "minio.secret.internal")
			require.NotContains(t, wireErr.Error(), "private-prod-bucket")
			require.NotContains(t, wireErr.Error(), "AKIA_LEAK_TOKEN")
		})
	}
}

func TestSyncControlPlane_ConflictReportDetailAndErrorMappings(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := syncer.NewMemObjectStore(func() time.Time {
		return time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	})

	envA := newSyncTestEnv(t, "node-a", store, 4)
	envB := newSyncTestEnv(t, "node-b", store, 4)

	diskID, _ := envA.createDiskWithFile(t, "conflict-disk", "base.txt", []byte("v1"))
	uid := uuid.MustParse(diskID)

	_, err := envA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{DiskId: diskID, Bound: true}))
	require.NoError(t, err)
	_, err = envA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	maxBytes := uint64(64 << 20)
	_, err = envB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
		MaxBytes:     &maxBytes,
	}))
	require.NoError(t, err)

	require.NoError(t, envA.node.WithDisk(ctx, uid, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(ctx, disk.DefaultBranchName, disk.RootIno, "a.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, disk.DefaultBranchName, f.Ino, 0, []byte("from-a"))
		return wErr
	}))
	_, err = envA.node.Commit(ctx, uid, disk.DefaultBranchName, "commit-a")
	require.NoError(t, err)
	_, err = envA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	require.NoError(t, envB.node.WithDisk(ctx, uid, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(ctx, disk.DefaultBranchName, disk.RootIno, "b.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, disk.DefaultBranchName, f.Ino, 0, []byte("from-b"))
		return wErr
	}))
	_, err = envB.node.Commit(ctx, uid, disk.DefaultBranchName, "commit-b")
	require.NoError(t, err)

	_, err = envB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	requireConnectErr(t, err, connect.CodeAborted, "ECONFLICT")

	cErr, ok := errors.AsType[*connect.Error](err)
	require.True(t, ok)
	var report *storagev1.SyncConflictReport
	for _, d := range cErr.Details() {
		v, valErr := d.Value()
		if valErr == nil {
			if r, isReport := v.(*storagev1.SyncConflictReport); isReport {
				report = r
			}
		}
	}
	require.NotNil(t, report, "SyncConflictError must attach SyncConflictReport Connect error detail")
	require.Len(t, report.GetConflicts(), 1)
	require.Equal(t, disk.DefaultBranchName, report.GetConflicts()[0].GetBranch())
	require.Equal(t, storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIVERGED, report.GetConflicts()[0].GetKind())

	requireConnectErr(t, ToConnectError(syncer.ErrGCLockHeld), connect.CodeAborted, "EGCLOCKED")
	requireConnectErr(t, ToConnectError(syncer.ErrGCLockTimeout), connect.CodeDeadlineExceeded, "EGCTIMEOUT")
	requireConnectErr(t, ToConnectError(ErrSyncNotConfigured), connect.CodeFailedPrecondition, "ESYNCUNCONFIGURED")
	requireConnectErr(t, ToConnectError(ErrDiskNotSyncBound), connect.CodeFailedPrecondition, "ENOTSYNCBOUND")
}

type blockingSyncStore struct {
	syncer.ObjectStore
	entered chan struct{}
	release chan struct{}
	once    atomic.Bool
}

func (s *blockingSyncStore) GetObject(ctx context.Context, key string) ([]byte, syncer.ObjectMeta, error) {
	if strings.HasSuffix(key, "/manifest.json") && s.once.CompareAndSwap(false, true) {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, syncer.ObjectMeta{}, ctx.Err()
		}
	}
	return s.ObjectStore.GetObject(ctx, key)
}

func TestSyncControlPlane_ConcurrencySemaphoreAndDrainSync(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mem := syncer.NewMemObjectStore(func() time.Time {
		return time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	})
	blocking := &blockingSyncStore{
		ObjectStore: mem,
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}

	env := newSyncTestEnv(t, "node-cap", blocking, 1)
	disk1, _ := env.createDiskWithFile(t, "d1", "f1.txt", []byte("1"))
	disk2, _ := env.createDiskWithFile(t, "d2", "f2.txt", []byte("2"))

	_, err := env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{DiskId: disk1, Bound: true}))
	require.NoError(t, err)
	_, err = env.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{DiskId: disk2, Bound: true}))
	require.NoError(t, err)

	sync1Done := make(chan error, 1)
	go func() {
		_, sErr := env.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: disk1}))
		sync1Done <- sErr
	}()

	select {
	case <-blocking.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first SyncDisk did not enter store")
	}

	ctx2, cancel2 := context.WithTimeout(ctx, 80*time.Millisecond)
	defer cancel2()
	_, err2 := env.client.SyncDisk(ctx2, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: disk2}))
	require.Error(t, err2)
	require.Equal(t, connect.CodeDeadlineExceeded, connect.CodeOf(err2), "second SyncDisk must wait on semaphore and respect ctx cancellation")

	drainDone := make(chan error, 1)
	go func() {
		drainCtx, drainCancel := context.WithTimeout(ctx, 2*time.Second)
		defer drainCancel()
		drainDone <- env.server.DrainSync(drainCtx)
	}()

	select {
	case dErr := <-drainDone:
		t.Fatalf("DrainSync returned early while SyncDisk was still active: %v", dErr)
	case <-time.After(60 * time.Millisecond):
	}

	close(blocking.release)
	require.NoError(t, <-sync1Done)
	require.NoError(t, <-drainDone)
}
