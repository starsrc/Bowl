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
	"github.com/starsrc/bowl/internal/blk"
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

type fakeBlkManager struct {
	mu             sync.Mutex
	byPath         map[string]blk.DeviceInfo
	byID           map[uuid.UUID]blk.DeviceInfo
	attachErr      error
	detachErr      error
	lastDetachPath string
	lastDetachID   uuid.UUID
}

func newFakeBlkManager() *fakeBlkManager {
	return &fakeBlkManager{
		byPath: make(map[string]blk.DeviceInfo),
		byID:   make(map[uuid.UUID]blk.DeviceInfo),
	}
}

func (f *fakeBlkManager) Attach(_ context.Context, req blk.AttachRequest) (blk.DeviceInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.attachErr != nil {
		return blk.DeviceInfo{}, f.attachErr
	}
	info := blk.DeviceInfo{
		MountID:          uuid.New(),
		DiskID:           req.DiskID,
		Branch:           req.Branch,
		DeviceID:         0,
		DevicePath:       "/dev/ublkb0",
		VirtualSizeBytes: 64 << 20,
		ReadOnly:         req.ReadOnly,
		Epoch:            1,
		AttachedAt:       time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC),
	}
	f.byPath[info.DevicePath] = info
	f.byID[info.MountID] = info
	return info, nil
}

func (f *fakeBlkManager) List() []blk.DeviceInfo {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]blk.DeviceInfo, 0, len(f.byPath))
	for path := range f.byPath {
		out = append(out, f.byPath[path])
	}
	return out
}

func (f *fakeBlkManager) Detach(_ context.Context, devicePath string, mountID uuid.UUID, _ bool) (blk.DeviceInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastDetachPath = devicePath
	f.lastDetachID = mountID
	if f.detachErr != nil {
		return blk.DeviceInfo{}, f.detachErr
	}
	var (
		info blk.DeviceInfo
		ok   bool
	)
	if mountID != uuid.Nil {
		info, ok = f.byID[mountID]
	} else {
		info, ok = f.byPath[devicePath]
	}
	if !ok {
		return blk.DeviceInfo{}, blk.ErrDeviceNotFound
	}
	delete(f.byPath, info.DevicePath)
	delete(f.byID, info.MountID)
	return info, nil
}

func TestServer_Validation_DiskAttachInputs(t *testing.T) {
	mgr := newFakeManager()
	blkMgr := newFakeBlkManager()
	rootDir := realTempDir(t)
	mp := filepath.Join(rootDir, "mnt-valid")
	require.NoError(t, os.Mkdir(mp, 0o755))

	_, client := startHostMountServer(t, hostuds.Options{
		Manager:    mgr,
		BlkManager: blkMgr,
		MountRoot:  rootDir,
	})

	validDiskID := uuid.NewString()
	tests := []struct {
		name           string
		diskID         string
		readOnly       bool
		force          bool
		wantMountMsg   string
		wantBlkCallMsg string
	}{
		{
			name:           "EmptyDiskID",
			diskID:         "",
			wantMountMsg:   `invalid disk_id "": must be a non-nil UUID`,
			wantBlkCallMsg: `invalid disk_id "": must be a non-nil UUID`,
		},
		{
			name:           "UntrimmedInvalidDiskID",
			diskID:         "  not-a-uuid  ",
			wantMountMsg:   `invalid disk_id "  not-a-uuid  ": must be a non-nil UUID`,
			wantBlkCallMsg: `invalid disk_id "  not-a-uuid  ": must be a non-nil UUID`,
		},
		{
			name:           "NilUUID",
			diskID:         uuid.Nil.String(),
			wantMountMsg:   `invalid disk_id "00000000-0000-0000-0000-000000000000": must be a non-nil UUID`,
			wantBlkCallMsg: `invalid disk_id "00000000-0000-0000-0000-000000000000": must be a non-nil UUID`,
		},
		{
			name:           "ReadOnlyAndForce",
			diskID:         validDiskID,
			readOnly:       true,
			force:          true,
			wantMountMsg:   "force cannot be set for read-only mounts",
			wantBlkCallMsg: "force cannot be set for read-only block attaches",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, mountErr := client.Mount(t.Context(), hostclient.MountRequest{
				DiskID:     tc.diskID,
				MountPoint: mp,
				ReadOnly:   tc.readOnly,
				Force:      tc.force,
			})
			var mountAPIErr *hostclient.APIError
			require.ErrorAs(t, mountErr, &mountAPIErr)
			require.Equal(t, http.StatusBadRequest, mountAPIErr.StatusCode)
			require.Equal(t, hostclient.CodeInvalidArgument, mountAPIErr.Code)
			require.Equal(t, tc.wantMountMsg, mountAPIErr.Message)

			_, blkErr := client.AttachBlock(t.Context(), hostclient.BlkAttachRequest{
				DiskID:   tc.diskID,
				ReadOnly: tc.readOnly,
				Force:    tc.force,
			})
			var blkAPIErr *hostclient.APIError
			require.ErrorAs(t, blkErr, &blkAPIErr)
			require.Equal(t, http.StatusBadRequest, blkAPIErr.StatusCode)
			require.Equal(t, hostclient.CodeInvalidArgument, blkAPIErr.Code)
			require.Equal(t, tc.wantBlkCallMsg, blkAPIErr.Message)
		})
	}
}

func TestServer_Validation_TargetSpecs(t *testing.T) {
	mgr := newFakeManager()
	blkMgr := newFakeBlkManager()
	rootDir := realTempDir(t)
	mp := filepath.Join(rootDir, "mnt-target")
	require.NoError(t, os.Mkdir(mp, 0o755))

	_, client := startHostMountServer(t, hostuds.Options{
		Manager:    mgr,
		BlkManager: blkMgr,
		MountRoot:  rootDir,
	})

	tests := []struct {
		name           string
		path           string
		mountID        string
		wantUnmountMsg string
		wantDetachMsg  string
	}{
		{
			name:           "BothEmpty",
			path:           "   ",
			mountID:        "   ",
			wantUnmountMsg: "either mount_point or mount_id is required",
			wantDetachMsg:  "either device_path or mount_id is required",
		},
		{
			name:           "TrimmedInvalidMountID",
			mountID:        "  bad-mount-id  ",
			wantUnmountMsg: `invalid mount_id "bad-mount-id": must be a non-nil UUID`,
			wantDetachMsg:  `invalid mount_id "bad-mount-id": must be a non-nil UUID`,
		},
		{
			name:           "NilMountID",
			mountID:        uuid.Nil.String(),
			wantUnmountMsg: `invalid mount_id "00000000-0000-0000-0000-000000000000": must be a non-nil UUID`,
			wantDetachMsg:  `invalid mount_id "00000000-0000-0000-0000-000000000000": must be a non-nil UUID`,
		},
		{
			name:           "RelativePath",
			path:           "relative/path",
			wantUnmountMsg: `invalid mount_point "relative/path": must be an absolute path`,
			wantDetachMsg:  `invalid device_path "relative/path": must be an absolute path`,
		},
		{
			name:           "PathWithNulByte",
			path:           "/tmp/bad\x00path",
			wantUnmountMsg: "invalid mount_point \"/tmp/bad\\x00path\": must be an absolute path",
			wantDetachMsg:  "invalid device_path \"/tmp/bad\\x00path\": must be an absolute path",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, unmountErr := client.Unmount(t.Context(), hostclient.UnmountRequest{
				MountPoint: tc.path,
				MountID:    tc.mountID,
			})
			var unmountAPIErr *hostclient.APIError
			require.ErrorAs(t, unmountErr, &unmountAPIErr)
			require.Equal(t, http.StatusBadRequest, unmountAPIErr.StatusCode)
			require.Equal(t, hostclient.CodeInvalidArgument, unmountAPIErr.Code)
			require.Equal(t, tc.wantUnmountMsg, unmountAPIErr.Message)

			_, detachErr := client.DetachBlock(t.Context(), hostclient.BlkDetachRequest{
				DevicePath: tc.path,
				MountID:    tc.mountID,
			})
			var detachAPIErr *hostclient.APIError
			require.ErrorAs(t, detachErr, &detachAPIErr)
			require.Equal(t, http.StatusBadRequest, detachAPIErr.StatusCode)
			require.Equal(t, hostclient.CodeInvalidArgument, detachAPIErr.Code)
			require.Equal(t, tc.wantDetachMsg, detachAPIErr.Message)
		})
	}

	t.Run("CleansValidPaths", func(t *testing.T) {
		diskID := uuid.NewString()
		mounted, err := client.Mount(t.Context(), hostclient.MountRequest{
			DiskID:     diskID,
			MountPoint: mp,
		})
		require.NoError(t, err)

		unmountResp, err := client.Unmount(t.Context(), hostclient.UnmountRequest{
			MountPoint: "  " + mp + "/./  ",
		})
		require.NoError(t, err)
		require.Equal(t, mounted.MountID, unmountResp.MountID)

		attached, err := client.AttachBlock(t.Context(), hostclient.BlkAttachRequest{
			DiskID: diskID,
		})
		require.NoError(t, err)

		detachResp, err := client.DetachBlock(t.Context(), hostclient.BlkDetachRequest{
			DevicePath: "  /dev//ublkb0/.  ",
		})
		require.NoError(t, err)
		require.Equal(t, attached.MountID, detachResp.MountID)
		require.Equal(t, "/dev/ublkb0", blkMgr.lastDetachPath)
	})
}

func TestServer_ErrorMapping_ManagerErrors(t *testing.T) {
	mgr := newFakeManager()
	rootDir := realTempDir(t)
	mp := filepath.Join(rootDir, "mnt-errs")
	require.NoError(t, os.Mkdir(mp, 0o755))

	_, client := startHostMountServer(t, hostuds.Options{
		Manager:   mgr,
		MountRoot: rootDir,
	})
	diskID := uuid.NewString()

	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{name: "AlreadyMounted", err: vfs.ErrAlreadyMounted, wantStatus: http.StatusConflict, wantCode: hostclient.CodeBusy},
		{name: "DiskMounted", err: disk.ErrDiskMounted, wantStatus: http.StatusConflict, wantCode: hostclient.CodeBusy},
		{name: "DiskInGC", err: disk.ErrDiskInGC, wantStatus: http.StatusConflict, wantCode: hostclient.CodeBusy},
		{name: "DiskInSync", err: disk.ErrDiskInSync, wantStatus: http.StatusConflict, wantCode: hostclient.CodeBusy},
		{name: "SyscallEBUSY", err: syscall.EBUSY, wantStatus: http.StatusConflict, wantCode: hostclient.CodeBusy},
		{name: "ResourceBusyString", err: errors.New("fuse: Resource Busy"), wantStatus: http.StatusConflict, wantCode: hostclient.CodeBusy},
		{name: "DiskNotFound", err: disk.ErrNotFound, wantStatus: http.StatusNotFound, wantCode: hostclient.CodeNotFound},
		{name: "MountNotFound", err: vfs.ErrMountNotFound, wantStatus: http.StatusNotFound, wantCode: hostclient.CodeNotFound},
		{name: "DiskPerm", err: disk.ErrPerm, wantStatus: http.StatusForbidden, wantCode: hostclient.CodePermissionDenied},
		{name: "SyscallEACCES", err: syscall.EACCES, wantStatus: http.StatusForbidden, wantCode: hostclient.CodePermissionDenied},
		{name: "SyscallEPERM", err: syscall.EPERM, wantStatus: http.StatusForbidden, wantCode: hostclient.CodePermissionDenied},
		{name: "DiskKindMismatch", err: disk.ErrDiskKindMismatch, wantStatus: http.StatusBadRequest, wantCode: hostclient.CodeInvalidArgument},
		{name: "DiskNotSupported", err: disk.ErrNotSupported, wantStatus: http.StatusBadRequest, wantCode: hostclient.CodeInvalidArgument},
		{name: "DiskInvalid", err: disk.ErrInvalid, wantStatus: http.StatusBadRequest, wantCode: hostclient.CodeInvalidArgument},
		{name: "SyscallEINVAL", err: syscall.EINVAL, wantStatus: http.StatusBadRequest, wantCode: hostclient.CodeInvalidArgument},
		{name: "Internal", err: errors.New("unexpected manager failure"), wantStatus: http.StatusInternalServerError, wantCode: hostclient.CodeInternal},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mgr.mountErr = tc.err
			_, err := client.Mount(t.Context(), hostclient.MountRequest{
				DiskID:     diskID,
				MountPoint: mp,
			})
			var apiErr *hostclient.APIError
			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, tc.wantStatus, apiErr.StatusCode)
			require.Equal(t, tc.wantCode, apiErr.Code)
			require.Equal(t, tc.err.Error(), apiErr.Message)
		})
	}
}

func TestServer_ErrorMapping_BlkErrors(t *testing.T) {
	mgr := newFakeManager()
	blkMgr := newFakeBlkManager()

	_, client := startHostMountServer(t, hostuds.Options{
		Manager:    mgr,
		BlkManager: blkMgr,
	})
	diskID := uuid.NewString()

	tests := []struct {
		name        string
		err         error
		wantStatus  int
		wantCode    string
		wantMessage string
	}{
		{
			name:        "UblkUnavailable",
			err:         blk.ErrUblkUnavailable,
			wantStatus:  http.StatusServiceUnavailable,
			wantCode:    hostclient.CodeNoDevice,
			wantMessage: blk.ErrUblkUnavailable.Error() + "; ensure Linux 6.5+ ublk kernel support is enabled and run `modprobe ublk_drv`",
		},
		{
			name:        "UnsupportedPlatform",
			err:         blk.ErrUnsupportedPlatform,
			wantStatus:  http.StatusServiceUnavailable,
			wantCode:    hostclient.CodeNoDevice,
			wantMessage: blk.ErrUnsupportedPlatform.Error() + "; ensure Linux 6.5+ ublk kernel support is enabled and run `modprobe ublk_drv`",
		},
		{
			name:        "DiskKindMismatch",
			err:         disk.ErrDiskKindMismatch,
			wantStatus:  http.StatusBadRequest,
			wantCode:    hostclient.CodeInvalidArgument,
			wantMessage: disk.ErrDiskKindMismatch.Error() + "; workspace disks must be mounted via `bowl mount` instead of `bowl blk attach`",
		},
		{
			name:        "DiskMounted",
			err:         disk.ErrDiskMounted,
			wantStatus:  http.StatusConflict,
			wantCode:    hostclient.CodeBusy,
			wantMessage: disk.ErrDiskMounted.Error() + "; stop any VM using this branch or retry with `--force`",
		},
		{
			name:        "DiskInGC",
			err:         disk.ErrDiskInGC,
			wantStatus:  http.StatusConflict,
			wantCode:    hostclient.CodeBusy,
			wantMessage: disk.ErrDiskInGC.Error() + "; stop any VM using this branch or retry with `--force`",
		},
		{
			name:        "DiskInSync",
			err:         disk.ErrDiskInSync,
			wantStatus:  http.StatusConflict,
			wantCode:    hostclient.CodeBusy,
			wantMessage: disk.ErrDiskInSync.Error() + "; stop any VM using this branch or retry with `--force`",
		},
		{
			name:        "SyscallEBUSY",
			err:         syscall.EBUSY,
			wantStatus:  http.StatusConflict,
			wantCode:    hostclient.CodeBusy,
			wantMessage: syscall.EBUSY.Error() + "; stop any VM using this branch or retry with `--force`",
		},
		{
			name:        "ResourceBusyString",
			err:         errors.New("ublk: Resource Busy"),
			wantStatus:  http.StatusConflict,
			wantCode:    hostclient.CodeBusy,
			wantMessage: "ublk: Resource Busy; stop any VM using this branch or retry with `--force`",
		},
		{
			name:        "DeviceNotFound",
			err:         blk.ErrDeviceNotFound,
			wantStatus:  http.StatusNotFound,
			wantCode:    hostclient.CodeNotFound,
			wantMessage: blk.ErrDeviceNotFound.Error(),
		},
		{
			name:        "DiskNotFound",
			err:         disk.ErrNotFound,
			wantStatus:  http.StatusNotFound,
			wantCode:    hostclient.CodeNotFound,
			wantMessage: disk.ErrNotFound.Error(),
		},
		{
			name:        "DiskPerm",
			err:         disk.ErrPerm,
			wantStatus:  http.StatusForbidden,
			wantCode:    hostclient.CodePermissionDenied,
			wantMessage: disk.ErrPerm.Error(),
		},
		{
			name:        "SyscallEACCES",
			err:         syscall.EACCES,
			wantStatus:  http.StatusForbidden,
			wantCode:    hostclient.CodePermissionDenied,
			wantMessage: syscall.EACCES.Error(),
		},
		{
			name:        "SyscallEPERM",
			err:         syscall.EPERM,
			wantStatus:  http.StatusForbidden,
			wantCode:    hostclient.CodePermissionDenied,
			wantMessage: syscall.EPERM.Error(),
		},
		{
			name:        "DiskNotSupported",
			err:         disk.ErrNotSupported,
			wantStatus:  http.StatusBadRequest,
			wantCode:    hostclient.CodeInvalidArgument,
			wantMessage: disk.ErrNotSupported.Error(),
		},
		{
			name:        "DiskInvalid",
			err:         disk.ErrInvalid,
			wantStatus:  http.StatusBadRequest,
			wantCode:    hostclient.CodeInvalidArgument,
			wantMessage: disk.ErrInvalid.Error(),
		},
		{
			name:        "SyscallEINVAL",
			err:         syscall.EINVAL,
			wantStatus:  http.StatusBadRequest,
			wantCode:    hostclient.CodeInvalidArgument,
			wantMessage: syscall.EINVAL.Error(),
		},
		{
			name:        "Internal",
			err:         errors.New("unexpected blk failure"),
			wantStatus:  http.StatusInternalServerError,
			wantCode:    hostclient.CodeInternal,
			wantMessage: "unexpected blk failure",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			blkMgr.attachErr = tc.err
			_, err := client.AttachBlock(t.Context(), hostclient.BlkAttachRequest{
				DiskID: diskID,
			})
			var apiErr *hostclient.APIError
			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, tc.wantStatus, apiErr.StatusCode)
			require.Equal(t, tc.wantCode, apiErr.Code)
			require.Equal(t, tc.wantMessage, apiErr.Message)
		})
	}
}
