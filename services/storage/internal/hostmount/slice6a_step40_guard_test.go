package hostmount_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/vfs"
	hostclient "github.com/starsrc/bowl/pkg/hostmount"
	"github.com/starsrc/bowl/services/storage/internal/hostmount"
)

func TestStep40_HostMountServer_GivenRootFSDisk_ReturnsInvalidArgumentWithBlkAttachHint(t *testing.T) {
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

	ln, err := hostmount.ListenUnix(sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	mgr := vfs.NewManager(node, func(diskID uuid.UUID, branch string) vfs.Backend {
		return disk.NewBranchBackend(node, diskID, branch)
	}, nil)
	srv, err := hostmount.NewServer(hostmount.Options{
		Manager: hostmount.NewVFSManagerAdapter(mgr),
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
