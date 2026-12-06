package guestfs

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/fsmodel"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

type countingLeaseClient struct {
	inner  *disk.NodeStore
	renews atomic.Int64
}

func (c *countingLeaseClient) MountBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly, force bool) (fsmodel.MountBranchResult, error) {
	return c.inner.MountBranch(ctx, diskID, branch, readOnly, force)
}

func (c *countingLeaseClient) RenewMount(ctx context.Context, diskID uuid.UUID, branch string, mountID uuid.UUID, readOnly bool, epoch uint64) (fsmodel.MountMeta, error) {
	c.renews.Add(1)
	return c.inner.RenewMount(ctx, diskID, branch, mountID, readOnly, epoch)
}

func (c *countingLeaseClient) UnmountBranch(ctx context.Context, diskID, mountID uuid.UUID) error {
	return c.inner.UnmountBranch(ctx, diskID, mountID)
}

func (c *countingLeaseClient) MountLeaseTTL() time.Duration {
	return c.inner.MountLeaseTTL()
}

func (c *countingLeaseClient) ReattachBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly bool, expectedEpoch uint64) (fsmodel.MountBranchResult, error) {
	return c.inner.ReattachBranch(ctx, diskID, branch, readOnly, expectedEpoch)
}

func TestC6Step41_GuestFS_SessionController_QuiescePausesRenewRebindsWithPinnedInodesAndInvalidatesCache(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	leaseClient := &countingLeaseClient{inner: node}

	ctx := context.Background()
	info, err := node.CreateDisk(ctx, "guestfs-step41-session", 1<<30)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	sandboxUID := uuid.MustParse("33333333-3333-4333-8333-333333333333")
	secret := []byte("guestfs-step41-secret-key-32byte")
	auth := wschan.NewHMACAuthenticator(secret, nil)
	curUID := uint32(os.Getuid())

	sockDir := shortSocketDir(t)
	sock1 := "unix://" + filepath.Join(sockDir, "s1.sock")
	sock2 := "unix://" + filepath.Join(sockDir, "s2.sock")

	ln1, _, err := wschan.Listen(wschan.ListenConfig{Addr: sock1})
	require.NoError(t, err)
	wsSrv1 := wschan.NewServer(wschan.ServerOptions{
		LeaseClient:    leaseClient,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
		Authenticator:  auth,
	})
	go func() { _ = wsSrv1.Serve(ln1) }()
	t.Cleanup(func() { _ = wsSrv1.Shutdown(context.Background()) })

	ln2, _, err := wschan.Listen(wschan.ListenConfig{Addr: sock2})
	require.NoError(t, err)
	wsSrv2 := wschan.NewServer(wschan.ServerOptions{
		LeaseClient:    leaseClient,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
		Authenticator:  auth,
	})
	go func() { _ = wsSrv2.Serve(ln2) }()
	t.Cleanup(func() { _ = wsSrv2.Shutdown(context.Background()) })

	tok1, err := wschan.IssueToken(secret, wschan.Grant{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		PeerUID:            &curUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	srv := newFakeGuestFuseServer()
	inv := &testCacheInvalidator{}
	var (
		ctrlMu sync.Mutex
		ctrl   SessionController
		ready  = make(chan struct{})
	)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	rt.renewInterval = 20 * time.Millisecond
	rt.serverFactory = func(fs fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		srv.rawFS, _ = fs.(*vfs.RawFS)
		return srv, nil
	}
	rt.isMounted = func(string) (bool, error) { return true, nil }

	cfg := Config{
		Endpoint:         sock1,
		DiskID:           diskID,
		Branch:           disk.DefaultBranchName,
		MountPoint:       t.TempDir(),
		Token:            tok1,
		StatsFile:        true,
		ReadyFD:          -1,
		DialTimeout:      2 * time.Second,
		DialRetry:        0,
		ReconnectTimeout: 3 * time.Second,
		CacheInvalidator: inv,
		OnSessionReady: func(c SessionController) {
			ctrlMu.Lock()
			ctrl = c
			ctrlMu.Unlock()
		},
		OnReady: func() {
			close(ready)
		},
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- runGuestSession(runCtx, cfg, rt)
	}()

	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for guest session ready")
	}

	ctrlMu.Lock()
	gotCtrl := ctrl
	ctrlMu.Unlock()
	require.NotNil(t, gotCtrl, "OnSessionReady must deliver SessionController before OnReady")

	require.Eventually(t, func() bool {
		return leaseClient.renews.Load() >= 2
	}, 2*time.Second, 10*time.Millisecond, "lease renewal must run before quiesce")

	var created fuse.CreateOut
	require.Equal(t, fuse.OK, srv.rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "pinned.txt", &created))
	n, st := srv.rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
	}, []byte("quiesce-data"))
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(12), n)
	require.Equal(t, fuse.OK, srv.rawFS.Unlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "pinned.txt"))

	require.Contains(t, gotCtrl.OpenInodes(), created.NodeId)

	initialState := srv.rawFS.SessionState()
	require.NoError(t, gotCtrl.Quiesce(ctx))

	renewsAtQuiesce := leaseClient.renews.Load()
	time.Sleep(120 * time.Millisecond)
	require.Equal(t, renewsAtQuiesce, leaseClient.renews.Load(), "lease renewal timer must remain paused during Quiesce")

	parkedDone := make(chan fuse.Status, 1)
	go func() {
		var attrOut fuse.AttrOut
		parkedDone <- srv.rawFS.GetAttr(nil, &fuse.GetAttrIn{
			InHeader: fuse.InHeader{NodeId: created.NodeId},
		}, &attrOut)
	}()
	select {
	case st := <-parkedDone:
		t.Fatalf("FUSE op returned while quiesced: %v", st)
	case <-time.After(60 * time.Millisecond):
	}

	require.NoError(t, wsSrv1.Shutdown(ctx))
	time.Sleep(80 * time.Millisecond)
	require.False(t, srv.rawFS.IsFenced(), "bounded ReconnectTimeout must prevent fencing before PostRestore Rebind")

	freshTok, err := wschan.IssueToken(secret, wschan.Grant{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        initialState.Epoch,
		PeerUID:            &curUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	rebindRes, err := gotCtrl.Rebind(ctx, RebindRequest{
		Endpoint:           sock2,
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		Token:              freshTok,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        initialState.Epoch,
	})
	require.NoError(t, err)
	require.NotEqual(t, initialState.MountID, rebindRes.MountID)
	require.Equal(t, disk.DefaultBranchName, rebindRes.Branch)
	require.Equal(t, initialState.Epoch, rebindRes.WriterEpoch)

	gotCtrl.InvalidateCache()
	require.True(t, inv.hasInode(created.NodeId))

	require.NoError(t, gotCtrl.Resume(ctx))

	select {
	case gotSt := <-parkedDone:
		require.Equal(t, fuse.OK, gotSt)
	case <-time.After(2 * time.Second):
		t.Fatal("parked FUSE op did not resume after SessionController.Resume")
	}

	buf := make([]byte, 32)
	res, rSt := srv.rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
		Size:     uint32(len(buf)),
	}, buf)
	require.Equal(t, fuse.OK, rSt)
	gotBytes, bSt := res.Bytes(buf)
	require.Equal(t, fuse.OK, bSt)
	require.Equal(t, []byte("quiesce-data"), gotBytes)

	require.Eventually(t, func() bool {
		return leaseClient.renews.Load() > renewsAtQuiesce
	}, 2*time.Second, 10*time.Millisecond, "lease renewal must resume after SessionController.Resume")

	cancel()
	require.NoError(t, <-errCh)
}

func TestC6Step41_GuestFS_SessionController_LiveQuiesceResumeAndIdempotentCalls(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	leaseClient := &countingLeaseClient{inner: node}
	ctx := context.Background()
	info, err := node.CreateDisk(ctx, "guestfs-step41-live", 1<<30)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	secret := []byte("guestfs-step41-live-secret-32byt")
	auth := wschan.NewHMACAuthenticator(secret, nil)
	curUID := uint32(os.Getuid())

	sockDir := shortSocketDir(t)
	sockAddr := "unix://" + filepath.Join(sockDir, "live.sock")
	ln, _, err := wschan.Listen(wschan.ListenConfig{Addr: sockAddr})
	require.NoError(t, err)
	wsSrv := wschan.NewServer(wschan.ServerOptions{
		LeaseClient:    leaseClient,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
		Authenticator:  auth,
	})
	go func() { _ = wsSrv.Serve(ln) }()
	t.Cleanup(func() { _ = wsSrv.Shutdown(context.Background()) })

	tok, err := wschan.IssueToken(secret, wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerUID:   &curUID,
		ExpiresAt: time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	srv := newFakeGuestFuseServer()
	var (
		ctrlMu sync.Mutex
		ctrl   SessionController
		ready  = make(chan struct{})
	)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	rt.renewInterval = 20 * time.Millisecond
	rt.serverFactory = func(fs fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		srv.rawFS, _ = fs.(*vfs.RawFS)
		return srv, nil
	}
	rt.isMounted = func(string) (bool, error) { return true, nil }

	errCh := make(chan error, 1)
	go func() {
		errCh <- runGuestSession(runCtx, Config{
			Endpoint:         sockAddr,
			DiskID:           diskID,
			Branch:           disk.DefaultBranchName,
			MountPoint:       t.TempDir(),
			Token:            tok,
			StatsFile:        true,
			ReadyFD:          -1,
			DialTimeout:      2 * time.Second,
			ReconnectTimeout: 2 * time.Second,
			OnSessionReady: func(c SessionController) {
				ctrlMu.Lock()
				ctrl = c
				ctrlMu.Unlock()
			},
			OnReady: func() { close(ready) },
		}, rt)
	}()

	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ready")
	}

	ctrlMu.Lock()
	gotCtrl := ctrl
	ctrlMu.Unlock()
	require.NotNil(t, gotCtrl)

	require.NoError(t, gotCtrl.Quiesce(ctx))
	require.NoError(t, gotCtrl.Quiesce(ctx))

	renewsPaused := leaseClient.renews.Load()
	time.Sleep(80 * time.Millisecond)
	require.Equal(t, renewsPaused, leaseClient.renews.Load())

	require.NoError(t, gotCtrl.Resume(ctx))
	require.NoError(t, gotCtrl.Resume(ctx))

	var attrOut fuse.AttrOut
	require.Equal(t, fuse.OK, srv.rawFS.GetAttr(nil, &fuse.GetAttrIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
	}, &attrOut))

	require.Eventually(t, func() bool {
		return leaseClient.renews.Load() > renewsPaused
	}, 2*time.Second, 10*time.Millisecond)

	cancel()
	require.NoError(t, <-errCh)
}
