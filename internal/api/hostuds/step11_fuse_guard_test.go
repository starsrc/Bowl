package hostuds_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/api/hostuds"
	"github.com/starsrc/bowl/internal/disk"
	hostclient "github.com/starsrc/bowl/internal/hostuds"
	"github.com/starsrc/bowl/internal/vfs"
)

type inspectingManager struct {
	mu                sync.Mutex
	mountCalls        int
	mountErr          error
	lastReq           vfs.MountRequest
	lastPinnedDir     *os.File
	fdOpenDuringMount bool
}

func (m *inspectingManager) Mount(_ context.Context, req vfs.MountRequest) (vfs.MountInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mountCalls++
	m.lastReq = req
	m.lastPinnedDir = req.PinnedDir
	m.fdOpenDuringMount = false
	if req.PinnedDir != nil {
		_, err := unix.FcntlInt(req.PinnedDir.Fd(), unix.F_GETFD, 0)
		m.fdOpenDuringMount = err == nil
	}
	if m.mountErr != nil {
		return vfs.MountInfo{}, m.mountErr
	}
	branch := req.Branch
	if branch == "" {
		branch = disk.DefaultBranchName
	}
	return vfs.MountInfo{
		MountID:    uuid.New(),
		DiskID:     req.DiskID,
		Branch:     branch,
		MountPoint: req.MountPoint,
		ReadOnly:   req.ReadOnly,
		DirectIO:   req.DirectIO,
		Epoch:      1,
		MountedAt:  time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
	}, nil
}

func (m *inspectingManager) List() []vfs.MountInfo {
	return nil
}

func (m *inspectingManager) Unmount(_ context.Context, _ string, _ uuid.UUID, _ bool) (vfs.MountInfo, error) {
	return vfs.MountInfo{}, vfs.ErrMountNotFound
}

func TestStep11_HostUDS_GatesAllowOtherBehindServerConfig(t *testing.T) {
	rootDir := realTempDir(t)
	mp := filepath.Join(rootDir, "mnt-ao")
	require.NoError(t, os.Mkdir(mp, 0o755))
	diskID := uuid.NewString()

	t.Run("RejectsAllowOtherByDefault", func(t *testing.T) {
		mgr := &inspectingManager{}
		_, client := startHostMountServer(t, hostuds.Options{
			Manager:   mgr,
			MountRoot: rootDir,
		})

		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: mp,
			AllowOther: true,
		})
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
		require.Equal(t, hostclient.CodePermissionDenied, apiErr.Code)
		require.Equal(t, 0, mgr.mountCalls)

		_, err = client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: mp,
			AllowOther: false,
		})
		require.NoError(t, err)
		require.Equal(t, 1, mgr.mountCalls)
		require.False(t, mgr.lastReq.AllowOther)
		require.True(t, mgr.lastReq.NoSUIDNoDev)
		require.True(t, mgr.lastReq.NoExec)
	})

	t.Run("PermitsAllowOtherWhenExplicitlyConfigured", func(t *testing.T) {
		mgr := &inspectingManager{}
		_, client := startHostMountServer(t, hostuds.Options{
			Manager:    mgr,
			MountRoot:  rootDir,
			AllowOther: true,
		})

		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: mp,
			AllowOther: true,
		})
		require.NoError(t, err)
		require.Equal(t, 1, mgr.mountCalls)
		require.True(t, mgr.lastReq.AllowOther)
		require.True(t, mgr.lastReq.NoSUIDNoDev)
		require.True(t, mgr.lastReq.NoExec)
	})
}

func TestStep11_HostUDS_PassesPinnedDirFDToManagerAndClosesOnSuccessAndError(t *testing.T) {
	rootDir := realTempDir(t)
	outsideDir := realTempDir(t)
	mp := filepath.Join(rootDir, "pinned-target")
	require.NoError(t, os.Mkdir(mp, 0o755))

	nestedLinkParent := filepath.Join(rootDir, "link-dir")
	require.NoError(t, os.Symlink(outsideDir, nestedLinkParent))
	nestedUnderLink := filepath.Join(nestedLinkParent, "child")
	require.NoError(t, os.Mkdir(filepath.Join(outsideDir, "child"), 0o755))

	diskID := uuid.NewString()

	t.Run("OpenDuringMountAndClosedAfterSuccess", func(t *testing.T) {
		mgr := &inspectingManager{}
		_, client := startHostMountServer(t, hostuds.Options{
			Manager:   mgr,
			MountRoot: rootDir,
		})

		info, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: mp,
		})
		require.NoError(t, err)
		require.Equal(t, mp, info.MountPoint)
		require.NotNil(t, mgr.lastPinnedDir)
		require.True(t, mgr.fdOpenDuringMount)
		require.True(t, mgr.lastReq.NoSUIDNoDev)
		require.True(t, mgr.lastReq.NoExec)
		require.ErrorIs(t, mgr.lastPinnedDir.Close(), os.ErrClosed)
	})

	t.Run("ClosedAfterManagerError", func(t *testing.T) {
		mgr := &inspectingManager{mountErr: disk.ErrDiskMounted}
		_, client := startHostMountServer(t, hostuds.Options{
			Manager:   mgr,
			MountRoot: rootDir,
		})

		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: mp,
		})
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusConflict, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeBusy, apiErr.Code)
		require.NotNil(t, mgr.lastPinnedDir)
		require.True(t, mgr.fdOpenDuringMount)
		require.ErrorIs(t, mgr.lastPinnedDir.Close(), os.ErrClosed)
	})

	t.Run("RejectsIntermediateSymlinkWithoutCallingManager", func(t *testing.T) {
		mgr := &inspectingManager{}
		_, client := startHostMountServer(t, hostuds.Options{
			Manager:   mgr,
			MountRoot: rootDir,
		})

		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: nestedUnderLink,
		})
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeInvalidArgument, apiErr.Code)
		require.Equal(t, 0, mgr.mountCalls)
	})
}
