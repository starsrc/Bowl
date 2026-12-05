package hostuds_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/api/hostuds"
	"github.com/starsrc/bowl/internal/disk"
	hostclient "github.com/starsrc/bowl/internal/hostuds"
	"github.com/starsrc/bowl/internal/vfs"
)

type fakeManager struct {
	mu          sync.Mutex
	byPoint     map[string]vfs.MountInfo
	byID        map[uuid.UUID]vfs.MountInfo
	mountErr    error
	unmountErr  error
	lastReq     vfs.MountRequest
	lastForce   bool
	unmountCall int
}

func newFakeManager() *fakeManager {
	return &fakeManager{
		byPoint: make(map[string]vfs.MountInfo),
		byID:    make(map[uuid.UUID]vfs.MountInfo),
	}
}

func (f *fakeManager) Mount(_ context.Context, req vfs.MountRequest) (vfs.MountInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastReq = req
	if f.mountErr != nil {
		return vfs.MountInfo{}, f.mountErr
	}
	if _, exists := f.byPoint[req.MountPoint]; exists {
		return vfs.MountInfo{}, vfs.ErrAlreadyMounted
	}
	branch := req.Branch
	if branch == "" {
		branch = disk.DefaultBranchName
	}
	info := vfs.MountInfo{
		MountID:    uuid.New(),
		DiskID:     req.DiskID,
		Branch:     branch,
		MountPoint: req.MountPoint,
		ReadOnly:   req.ReadOnly,
		DirectIO:   req.DirectIO,
		Epoch:      3,
		MountedAt:  time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC),
	}
	f.byPoint[info.MountPoint] = info
	f.byID[info.MountID] = info
	return info, nil
}

func (f *fakeManager) List() []vfs.MountInfo {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]vfs.MountInfo, 0, len(f.byPoint))
	for _, info := range f.byPoint {
		out = append(out, info)
	}
	return out
}

func (f *fakeManager) Unmount(_ context.Context, mountPoint string, mountID uuid.UUID, force bool) (vfs.MountInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unmountCall++
	f.lastForce = force
	var (
		info vfs.MountInfo
		ok   bool
	)
	if mountID != uuid.Nil {
		info, ok = f.byID[mountID]
	} else {
		info, ok = f.byPoint[mountPoint]
	}
	if !ok {
		return vfs.MountInfo{}, vfs.ErrMountNotFound
	}
	if f.unmountErr != nil {
		return vfs.MountInfo{}, f.unmountErr
	}
	delete(f.byPoint, info.MountPoint)
	delete(f.byID, info.MountID)
	return info, nil
}

func realTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-hm-dir-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	resolved, err := filepath.EvalSymlinks(dir)
	require.NoError(t, err)
	return resolved
}

func startHostMountServer(t *testing.T, opts hostuds.Options) (string, *hostclient.Client) {
	t.Helper()
	sockDir, err := os.MkdirTemp("/tmp", "bowl-sock-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "host.sock")

	ln, err := hostuds.ListenUnix(sockPath)
	require.NoError(t, err)

	srv, err := hostuds.NewServer(opts)
	require.NoError(t, err)

	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = ln.Close()
	})

	client := hostclient.NewClient(sockPath)
	t.Cleanup(client.CloseIdleConnections)
	return sockPath, client
}

func TestListenUnix_GivenSocketPath_ThenSets0600RemovesStaleAndRejectsNonSocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "bowl-lu-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	regularFile := filepath.Join(dir, "regular.txt")
	require.NoError(t, os.WriteFile(regularFile, []byte("keep"), 0o644))
	_, err = hostuds.ListenUnix(regularFile)
	require.Error(t, err)
	data, readErr := os.ReadFile(regularFile)
	require.NoError(t, readErr)
	require.Equal(t, "keep", string(data))

	stalePath := filepath.Join(dir, "sub", "host.sock")
	require.NoError(t, os.MkdirAll(filepath.Dir(stalePath), 0o700))
	staleLn, err := net.Listen("unix", stalePath)
	require.NoError(t, err)
	staleUnix, ok := staleLn.(*net.UnixListener)
	require.True(t, ok)
	staleUnix.SetUnlinkOnClose(false)
	require.NoError(t, staleLn.Close())

	ln, err := hostuds.ListenUnix(stalePath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	fi, err := os.Lstat(stalePath)
	require.NoError(t, err)
	require.NotZero(t, fi.Mode()&os.ModeSocket)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
}

func TestServer_GivenAuthorizedPeer_WhenMountListUnmount_ThenEnforcesTrackedMountsAndErrors(t *testing.T) {
	mgr := newFakeManager()
	rootDir := realTempDir(t)
	mp := filepath.Join(rootDir, "mnt-a")
	require.NoError(t, os.Mkdir(mp, 0o755))

	_, client := startHostMountServer(t, hostuds.Options{
		Manager:   mgr,
		MountRoot: rootDir,
	})

	diskID := uuid.NewString()
	mounted, err := client.Mount(context.Background(), hostclient.MountRequest{
		DiskID:          diskID,
		Branch:          "main",
		MountPoint:      mp,
		EnableStatsFile: true,
	})
	require.NoError(t, err)
	require.Equal(t, diskID, mounted.DiskID)
	require.Equal(t, mp, mounted.MountPoint)
	require.True(t, mgr.lastReq.EnableStatsFile)

	_, dupErr := client.Mount(context.Background(), hostclient.MountRequest{
		DiskID:     diskID,
		MountPoint: mp,
	})
	var apiErr *hostclient.APIError
	require.ErrorAs(t, dupErr, &apiErr)
	require.Equal(t, http.StatusConflict, apiErr.StatusCode)
	require.Equal(t, hostclient.CodeBusy, apiErr.Code)

	list, err := client.ListMounts(context.Background())
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, mounted.MountID, list[0].MountID)

	untracked := filepath.Join(rootDir, "untracked")
	require.NoError(t, os.Mkdir(untracked, 0o755))
	_, notFoundErr := client.Unmount(context.Background(), hostclient.UnmountRequest{
		MountPoint: untracked,
	})
	require.ErrorAs(t, notFoundErr, &apiErr)
	require.Equal(t, http.StatusNotFound, apiErr.StatusCode)
	require.Equal(t, hostclient.CodeNotFound, apiErr.Code)

	umountResp, err := client.Unmount(context.Background(), hostclient.UnmountRequest{
		MountPoint: mp,
		Force:      true,
	})
	require.NoError(t, err)
	require.True(t, umountResp.Unmounted)
	require.Equal(t, mounted.MountID, umountResp.MountID)
	require.True(t, mgr.lastForce)

	listAfter, err := client.ListMounts(context.Background())
	require.NoError(t, err)
	require.Empty(t, listAfter)
}

func TestServer_GivenUnauthorizedPeerUID_WhenRequestingAnyEndpoint_ThenReturns403Forbidden(t *testing.T) {
	mgr := newFakeManager()

	_, client := startHostMountServer(t, hostuds.Options{
		Manager: mgr,
		PeerAuth: func(uint32) bool {
			return false
		},
	})

	_, err := client.ListMounts(context.Background())
	var apiErr *hostclient.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
	require.Equal(t, hostclient.CodePermissionDenied, apiErr.Code)
}

func TestServer_GivenMountPointViolations_WhenMounting_ThenRejectsSymlinksAndRootEscape(t *testing.T) {
	mgr := newFakeManager()
	rootDir := realTempDir(t)
	outsideDir := realTempDir(t)

	symlinkInside := filepath.Join(rootDir, "link-escape")
	require.NoError(t, os.Symlink(outsideDir, symlinkInside))

	nestedSub := filepath.Join(rootDir, "real-sub")
	require.NoError(t, os.Mkdir(nestedSub, 0o755))
	notADir := filepath.Join(rootDir, "file.txt")
	require.NoError(t, os.WriteFile(notADir, []byte("x"), 0o644))

	_, client := startHostMountServer(t, hostuds.Options{
		Manager:   mgr,
		MountRoot: rootDir,
	})
	diskID := uuid.NewString()

	t.Run("RejectsOutsideMountRootWith403", func(t *testing.T) {
		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: outsideDir,
		})
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
		require.Equal(t, hostclient.CodePermissionDenied, apiErr.Code)
	})

	t.Run("RejectsMountRootItselfWith403", func(t *testing.T) {
		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: rootDir,
		})
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
		require.Equal(t, hostclient.CodePermissionDenied, apiErr.Code)
	})

	t.Run("RejectsSymlinkTraversalWith400", func(t *testing.T) {
		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: symlinkInside,
		})
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeInvalidArgument, apiErr.Code)
	})

	t.Run("RejectsRelativeAndDotDotWith400", func(t *testing.T) {
		for _, bad := range []string{"relative/path", nestedSub + "/../real-sub"} {
			_, err := client.Mount(context.Background(), hostclient.MountRequest{
				DiskID:     diskID,
				MountPoint: bad,
			})
			var apiErr *hostclient.APIError
			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
			require.Equal(t, hostclient.CodeInvalidArgument, apiErr.Code)
		}
	})

	t.Run("RejectsRegularFileAsMountPointWith400", func(t *testing.T) {
		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: notADir,
		})
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeInvalidArgument, apiErr.Code)
	})

	t.Run("MapsDiskErrorsToStructuredStatusCodes", func(t *testing.T) {
		mgr.mountErr = disk.ErrNotFound
		_, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: nestedSub,
		})
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusNotFound, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeNotFound, apiErr.Code)

		mgr.mountErr = disk.ErrDiskMounted
		_, err = client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: nestedSub,
		})
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusConflict, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeBusy, apiErr.Code)

		mgr.mountErr = nil
		mounted, err := client.Mount(context.Background(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: nestedSub,
		})
		require.NoError(t, err)

		mgr.unmountErr = syscall.EBUSY
		_, err = client.Unmount(context.Background(), hostclient.UnmountRequest{
			MountID: mounted.MountID,
		})
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusConflict, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeBusy, apiErr.Code)

		mgr.unmountErr = errors.New("fusermount3: failed to unmount /mnt: Resource busy")
		_, err = client.Unmount(context.Background(), hostclient.UnmountRequest{
			MountID: mounted.MountID,
		})
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusConflict, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeBusy, apiErr.Code)
	})
}

func TestHostUDSServer_GivenRootFSDisk_ReturnsInvalidArgumentWithBlkAttachHint(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-hm",
		MaxBytes:         16 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 64 << 20,
	})
	require.NoError(t, err)

	sockDir, err := os.MkdirTemp("/tmp", "bowl-hm-rootfs-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "host.sock")

	ln, err := hostuds.ListenUnix(sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	mgr := vfs.NewManager(node, func(diskID uuid.UUID, branch string) vfs.Backend {
		return disk.NewBranchBackend(node, diskID, branch)
	}, nil)
	srv, err := hostuds.NewServer(hostuds.Options{
		Manager: hostuds.NewVFSManagerAdapter(mgr),
	})
	require.NoError(t, err)

	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	})

	cli := hostclient.NewClient(sockPath)
	defer cli.CloseIdleConnections()

	mountDir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)

	_, err = cli.Mount(ctx, hostclient.MountRequest{
		DiskID:     info.DiskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: mountDir,
	})
	var apiErr *hostclient.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
	require.Equal(t, hostclient.CodeInvalidArgument, apiErr.Code)
	require.Contains(t, apiErr.Message, "rootfs")
	require.Contains(t, apiErr.Message, "bowl blk attach")

	mounts, err := node.ListMounts(ctx, uuid.MustParse(info.DiskID), disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}
