package vfs

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/fsmodel"
)

type pinnedTestFuseServer struct {
	unmountCh     chan struct{}
	serveGate     chan struct{}
	once          sync.Once
	waitErr       error
	unmountCalled atomic.Bool
}

func newPinnedTestFuseServer() *pinnedTestFuseServer {
	s := &pinnedTestFuseServer{
		unmountCh: make(chan struct{}),
		serveGate: make(chan struct{}),
	}
	close(s.serveGate)
	return s
}

func (s *pinnedTestFuseServer) Serve() {
	<-s.unmountCh
	<-s.serveGate
}

func (s *pinnedTestFuseServer) WaitMount() error {
	return s.waitErr
}

func (s *pinnedTestFuseServer) Unmount() error {
	s.unmountCalled.Store(true)
	s.stopServe()
	return nil
}

func (s *pinnedTestFuseServer) stopServe() {
	s.once.Do(func() {
		close(s.unmountCh)
	})
}

func openTestPinnedDir(t *testing.T, dir string) (file *os.File, rawFD uintptr) {
	t.Helper()
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	require.NoError(t, err)
	f := os.NewFile(uintptr(fd), dir)
	t.Cleanup(func() { _ = f.Close() })
	return f, uintptr(fd)
}

func TestStep11_BuildMountOptions_DirectMountStrictAndOptionalNoExec(t *testing.T) {
	diskID := uuid.New()

	guestOpts := BuildMountOptions(FSConfig{
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		NoSUIDNoDev: true,
		NoExec:      false,
	})
	require.True(t, guestOpts.DirectMount)
	require.True(t, guestOpts.DirectMountStrict)
	require.Contains(t, guestOpts.Options, "default_permissions")
	require.Contains(t, guestOpts.Options, "nosuid")
	require.Contains(t, guestOpts.Options, "nodev")
	require.NotContains(t, guestOpts.Options, "noexec")

	hostOpts := BuildMountOptions(FSConfig{
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		NoSUIDNoDev: true,
		NoExec:      true,
	})
	require.True(t, hostOpts.DirectMount)
	require.True(t, hostOpts.DirectMountStrict)
	require.Contains(t, hostOpts.Options, "default_permissions")
	require.Contains(t, hostOpts.Options, "nosuid")
	require.Contains(t, hostOpts.Options, "nodev")
	require.Contains(t, hostOpts.Options, "noexec")
}

func TestStep11_Manager_AlwaysEnforcesNoSUIDNoDevNoExecOnHostMounts(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	srv := newFakeFuseServer()
	srv.finishServe()

	var capturedOpts *fuse.MountOptions
	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, opts *fuse.MountOptions) (fuseServer, error) {
		capturedOpts = opts
		return srv, nil
	}

	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		MountPoint:  t.TempDir(),
		NoSUIDNoDev: false,
		NoExec:      false,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mnt.Unmount(context.Background()) })

	require.NotNil(t, capturedOpts)
	require.True(t, capturedOpts.DirectMount)
	require.True(t, capturedOpts.DirectMountStrict)
	require.Contains(t, capturedOpts.Options, "nosuid")
	require.Contains(t, capturedOpts.Options, "nodev")
	require.Contains(t, capturedOpts.Options, "noexec")
}

func TestStep11_Manager_PinnedDirClosedAfterWaitMountAndDecouplesLogicalUnmount(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	mp := t.TempDir()
	pinnedFile, rawFD := openTestPinnedDir(t, mp)

	srv := newPinnedTestFuseServer()
	var (
		capturedTarget string
		fdOpenAtMount  bool
		unmountedPath  string
	)

	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, mountTarget string, _ *fuse.MountOptions) (fuseServer, error) {
		capturedTarget = mountTarget
		_, fcntlErr := unix.FcntlInt(rawFD, unix.F_GETFD, 0)
		fdOpenAtMount = fcntlErr == nil
		return srv, nil
	}
	mgr.unmountMount = func(point string) error {
		unmountedPath = point
		srv.stopServe()
		return nil
	}

	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: mp,
		PinnedDir:  pinnedFile,
	})
	require.NoError(t, err)

	require.True(t, fdOpenAtMount, "pinned directory FD must remain open during FUSE mount")
	require.Equal(t, pinnedMountTarget(mp, rawFD), capturedTarget)
	require.ErrorIs(t, pinnedFile.Close(), os.ErrClosed, "pinned directory FD must be closed immediately after WaitMount")

	got, ok := mgr.Get(mp)
	require.True(t, ok, "manager must key byPoint strictly by verified logical mountPoint")
	require.Equal(t, mnt, got)
	require.Equal(t, mp, mnt.Info().MountPoint)

	require.NoError(t, mgr.UnmountWithForce(ctx, mp, false))
	require.False(t, srv.unmountCalled.Load(), "pinned-FD mount must not call go-fuse server.Unmount against /proc/self/fd/<N>")
	require.Equal(t, mp, unmountedPath)
	require.Empty(t, mgr.List())

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestStep11_Manager_PinnedDirBusyForceFallsBackToLogicalDetach(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	mp := t.TempDir()
	pinnedFile, _ := openTestPinnedDir(t, mp)

	srv := newPinnedTestFuseServer()
	var (
		unmountAttempts atomic.Int32
		detachedPath    string
	)

	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		return srv, nil
	}
	mgr.unmountMount = func(string) error {
		unmountAttempts.Add(1)
		return syscall.EBUSY
	}
	mgr.detachMount = func(point string) error {
		detachedPath = point
		return nil
	}
	t.Cleanup(srv.stopServe)

	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: mp,
		PinnedDir:  pinnedFile,
	})
	require.NoError(t, err)

	require.ErrorIs(t, mgr.UnmountWithForce(ctx, mp, false), syscall.EBUSY)
	require.False(t, srv.unmountCalled.Load())
	require.Equal(t, int32(1), unmountAttempts.Load())
	require.Len(t, mgr.List(), 1)

	require.NoError(t, mgr.UnmountWithForce(ctx, mp, true))
	require.False(t, srv.unmountCalled.Load())
	require.Equal(t, mp, detachedPath)
	require.True(t, mnt.IsFenced())
	require.Empty(t, mgr.List())

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestStep11_Manager_PinnedDirClosedOnEveryErrorExit(t *testing.T) {
	t.Run("InvalidDiskID", func(t *testing.T) {
		node, _ := newTestNodeAndDisk(t, 30*time.Second)
		mp := t.TempDir()
		pinnedFile, _ := openTestPinnedDir(t, mp)

		mgr := newTestManager(node)
		_, err := mgr.Mount(context.Background(), MountRequest{
			DiskID:     uuid.Nil,
			MountPoint: mp,
			PinnedDir:  pinnedFile,
		})
		require.ErrorIs(t, err, fsmodel.ErrInvalid)
		require.ErrorIs(t, pinnedFile.Close(), os.ErrClosed)
	})

	t.Run("AlreadyClosedPinnedDirRejected", func(t *testing.T) {
		node, diskID := newTestNodeAndDisk(t, 30*time.Second)
		mp := t.TempDir()
		pinnedFile, _ := openTestPinnedDir(t, mp)
		require.NoError(t, pinnedFile.Close())

		mgr := newTestManager(node)
		_, err := mgr.Mount(context.Background(), MountRequest{
			DiskID:     diskID,
			Branch:     disk.DefaultBranchName,
			MountPoint: mp,
			PinnedDir:  pinnedFile,
		})
		require.ErrorIs(t, err, fsmodel.ErrInvalid)

		mounts, listErr := node.ListMounts(context.Background(), diskID, disk.DefaultBranchName)
		require.NoError(t, listErr)
		require.Empty(t, mounts)
	})

	t.Run("AlreadyMounted", func(t *testing.T) {
		node, diskID := newTestNodeAndDisk(t, 30*time.Second)
		mp := t.TempDir()
		firstFile, _ := openTestPinnedDir(t, mp)
		secondFile, _ := openTestPinnedDir(t, mp)

		srv := newPinnedTestFuseServer()
		mgr := newTestManager(node)
		mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
			return srv, nil
		}
		mgr.unmountMount = func(string) error {
			srv.stopServe()
			return nil
		}

		mnt, err := mgr.Mount(context.Background(), MountRequest{
			DiskID:     diskID,
			Branch:     disk.DefaultBranchName,
			MountPoint: mp,
			PinnedDir:  firstFile,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = mnt.Unmount(context.Background()) })

		_, dupErr := mgr.Mount(context.Background(), MountRequest{
			DiskID:     diskID,
			Branch:     disk.DefaultBranchName,
			MountPoint: mp,
			PinnedDir:  secondFile,
		})
		require.ErrorIs(t, dupErr, ErrAlreadyMounted)
		require.ErrorIs(t, secondFile.Close(), os.ErrClosed)
	})

	t.Run("FactoryError", func(t *testing.T) {
		node, diskID := newTestNodeAndDisk(t, 30*time.Second)
		mp := t.TempDir()
		pinnedFile, _ := openTestPinnedDir(t, mp)

		factoryBoom := errors.New("direct mount denied")
		mgr := newTestManager(node)
		mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
			return nil, factoryBoom
		}

		_, err := mgr.Mount(context.Background(), MountRequest{
			DiskID:     diskID,
			Branch:     disk.DefaultBranchName,
			MountPoint: mp,
			PinnedDir:  pinnedFile,
		})
		require.ErrorIs(t, err, factoryBoom)
		require.ErrorIs(t, pinnedFile.Close(), os.ErrClosed)

		mounts, listErr := node.ListMounts(context.Background(), diskID, disk.DefaultBranchName)
		require.NoError(t, listErr)
		require.Empty(t, mounts)
	})

	t.Run("WaitMountError", func(t *testing.T) {
		node, diskID := newTestNodeAndDisk(t, 30*time.Second)
		mp := t.TempDir()
		pinnedFile, _ := openTestPinnedDir(t, mp)

		waitBoom := errors.New("wait mount failed")
		srv := newPinnedTestFuseServer()
		srv.waitErr = waitBoom
		var cleanupUnmountPath string

		mgr := newTestManager(node)
		mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
			return srv, nil
		}
		mgr.unmountMount = func(point string) error {
			cleanupUnmountPath = point
			srv.stopServe()
			return nil
		}

		_, err := mgr.Mount(context.Background(), MountRequest{
			DiskID:     diskID,
			Branch:     disk.DefaultBranchName,
			MountPoint: mp,
			PinnedDir:  pinnedFile,
		})
		require.ErrorIs(t, err, waitBoom)
		require.ErrorIs(t, pinnedFile.Close(), os.ErrClosed)
		require.False(t, srv.unmountCalled.Load())
		require.Equal(t, mp, cleanupUnmountPath)

		mounts, listErr := node.ListMounts(context.Background(), diskID, disk.DefaultBranchName)
		require.NoError(t, listErr)
		require.Empty(t, mounts)
	})
}
