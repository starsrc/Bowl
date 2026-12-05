package vfs

import (
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

type fakeFuseServer struct {
	unmountCh  chan struct{}
	serveGate  chan struct{}
	once       sync.Once
	onUnmount  func()
	onServe    func()
	unmountErr error
}

func newFakeFuseServer() *fakeFuseServer {
	return &fakeFuseServer{
		unmountCh: make(chan struct{}),
		serveGate: make(chan struct{}),
	}
}

func (s *fakeFuseServer) Serve() {
	<-s.unmountCh
	if s.onServe != nil {
		s.onServe()
	}
	<-s.serveGate
}

func (s *fakeFuseServer) WaitMount() error {
	return nil
}

func (s *fakeFuseServer) Unmount() error {
	if s.unmountErr != nil {
		return s.unmountErr
	}
	s.once.Do(func() {
		if s.onUnmount != nil {
			s.onUnmount()
		}
		close(s.unmountCh)
	})
	return nil
}

func (s *fakeFuseServer) finishServe() {
	close(s.serveGate)
}

func newTestManager(node *disk.NodeStore) *Manager {
	return NewManager(node, func(diskID uuid.UUID, branch string) Backend {
		return disk.NewBranchBackend(node, diskID, branch)
	}, nil)
}

func newTestNodeAndDisk(t *testing.T, leaseTTL time.Duration) (*disk.NodeStore, uuid.UUID) {
	t.Helper()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: leaseTTL,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDisk(ctx, "mgr-test", 1<<30)
	require.NoError(t, err)
	id, err := uuid.Parse(info.DiskID)
	require.NoError(t, err)
	return node, id
}

func TestStep27_Manager_LeasePinningAndAutoRenew(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 250*time.Millisecond)
	srv := newFakeFuseServer()
	srv.finishServe()

	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		return srv, nil
	}

	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		MountPoint:         t.TempDir(),
		LeaseRenewInterval: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	mountsBefore, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Len(t, mountsBefore, 1)
	firstExpiry := mountsBefore[0].ExpiresAt

	require.Eventually(t, func() bool {
		cur, lErr := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
		return lErr == nil && len(cur) == 1 && cur[0].ExpiresAt > firstExpiry
	}, 2*time.Second, 20*time.Millisecond)

	require.False(t, mnt.IsFenced())
	require.NoError(t, mnt.Unmount(ctx))

	mountsAfter, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mountsAfter)
}

func TestStep27_Manager_CleanUnmountStrictDrainOrder(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)

	var (
		mu       sync.Mutex
		events   []string
		rawFSRef *RawFS
	)
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	srv := newFakeFuseServer()
	srv.onUnmount = func() {
		record("server.Unmount")
	}
	srv.onServe = func() {
		var c fuse.CreateOut
		st := rawFSRef.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
			Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT),
			Mode:     syscall.S_IFREG | 0o644,
		}, "drained.txt", &c)
		require.Equal(t, fuse.OK, st)
		_, st = rawFSRef.Write(nil, &fuse.WriteIn{
			InHeader: fuse.InHeader{NodeId: c.NodeId},
			Fh:       c.Fh,
			Offset:   0,
		}, []byte("persisted-during-drain"))
		require.Equal(t, fuse.OK, st)
		rawFSRef.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: c.NodeId}, Fh: c.Fh})
		record("serve.DrainWrite")
	}

	mgr := newTestManager(node)
	mgr.factory = func(fs fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		rawFSRef, _ = fs.(*RawFS)
		return srv, nil
	}

	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: t.TempDir(),
	})
	require.NoError(t, err)

	unmountDone := make(chan error, 1)
	go func() {
		unmountDone <- mnt.Unmount(ctx)
	}()

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) == 2
	}, 2*time.Second, 10*time.Millisecond)

	mountsMidDrain, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Len(t, mountsMidDrain, 1)

	srv.finishServe()
	require.NoError(t, <-unmountDone)

	mu.Lock()
	require.Equal(t, []string{"server.Unmount", "serve.DrainWrite"}, events)
	mu.Unlock()

	mountsAfter, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mountsAfter)

	cmt, err := node.Commit(ctx, diskID, disk.DefaultBranchName, "post-unmount-commit")
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, cmt.ID)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		_, inode, lErr := ds.LookupAtCommit(ctx, cmt.ID, disk.RootIno, "drained.txt")
		require.NoError(t, lErr)
		data, rErr := ds.ReadAtCommit(ctx, cmt.ID, inode.Ino, 0, 64)
		require.NoError(t, rErr)
		require.Equal(t, "persisted-during-drain", string(data))
		return nil
	}))
}

func TestStep27_Manager_ForcePreemptionFencesImmediately(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	srv := newFakeFuseServer()
	srv.finishServe()

	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		return srv, nil
	}

	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		MountPoint:         t.TempDir(),
		LeaseRenewInterval: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	var c fuse.CreateOut
	st := mnt.FS().Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "fenced.txt", &c)
	require.Equal(t, fuse.OK, st)

	_, err = node.EvictMounts(ctx, diskID, disk.DefaultBranchName, uuid.Nil)
	require.NoError(t, err)

	st = mnt.FS().Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: c.NodeId}, Fh: c.Fh})
	require.Equal(t, fuse.EBUSY, st)
	require.True(t, mnt.IsFenced())

	st = mnt.FS().Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: c.NodeId}, Fh: c.Fh})
	require.Equal(t, fuse.EBUSY, st)

	_, st = mnt.FS().Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: c.NodeId}, Fh: c.Fh}, []byte("blocked"))
	require.Equal(t, fuse.EBUSY, st)

	mnt.FS().Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: c.NodeId}, Fh: c.Fh})
	require.NoError(t, mnt.Unmount(ctx))
}

func TestStep27_Manager_LazyUnmountFencesMount(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	srv := newFakeFuseServer()
	srv.finishServe()

	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		return srv, nil
	}

	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		MountPoint:         t.TempDir(),
		LeaseRenewInterval: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	require.NoError(t, srv.Unmount())

	require.Eventually(t, func() bool {
		return mnt.IsFenced()
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, mnt.Unmount(ctx))
}

func TestStep27_Manager_UnmountAllDrainsBeforeNodeClose(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)

	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		srv := newFakeFuseServer()
		srv.finishServe()
		return srv, nil
	}

	ctx := context.Background()
	_, err := mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: t.TempDir(),
	})
	require.NoError(t, err)
	_, err = mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: t.TempDir(),
		ReadOnly:   true,
	})
	require.NoError(t, err)
	require.Len(t, mgr.List(), 2)

	require.NoError(t, mgr.UnmountAll(ctx))
	require.Empty(t, mgr.List())

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestManager_GivenBusyUnmount_WhenForceRequested_ThenDetachesAndReleasesLease(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	srv := newFakeFuseServer()
	srv.unmountErr = syscall.EBUSY
	srv.finishServe()

	var detachedPath string
	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		return srv, nil
	}
	mgr.detachMount = func(point string) error {
		detachedPath = point
		srv.unmountErr = nil
		return srv.Unmount()
	}

	mp := t.TempDir()
	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: mp,
	})
	require.NoError(t, err)

	_, foundByID := mgr.GetByID(mnt.Info().MountID)
	require.True(t, foundByID)

	require.ErrorIs(t, mgr.UnmountWithForce(ctx, mp, false), syscall.EBUSY)
	require.Len(t, mgr.List(), 1)

	require.NoError(t, mgr.UnmountWithForce(ctx, mp, true))
	require.Equal(t, mp, detachedPath)
	require.Empty(t, mgr.List())

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestVFSManager_GivenRootFSDisk_RejectsMountWithoutAcquiringLease(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-vfs-reject",
		MaxBytes:         16 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 64 << 20,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		t.Fatal("fuse server factory must not be called for RootFS disk")
		return nil, nil
	}

	_, err = mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: t.TempDir(),
		Force:      true,
	})
	require.ErrorIs(t, err, disk.ErrDiskKindMismatch)
	require.ErrorIs(t, err, disk.ErrNotSupported)
	require.Contains(t, err.Error(), "bowl blk attach")

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}
