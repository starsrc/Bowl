package wschan

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func TestStep39_WSChanServer_GivenRootFSDisk_RejectsMountWithoutAcquiringLease(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-wschan-reject",
		MaxBytes:         16 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 64 << 20,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	sockDir, err := os.MkdirTemp("/tmp", "bowl-ws-rootfs-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	unixAddr := "unix://" + filepath.Join(sockDir, "vm1.sock_1024")

	ln, _, err := Listen(ListenConfig{Addr: unixAddr})
	require.NoError(t, err)

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		PreboundGrant: &Grant{
			DiskID:     diskID,
			Branch:     disk.DefaultBranchName,
			ReadOnly:   false,
			AllowForce: true,
		},
	})

	cli, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Force:  true,
	})
	require.ErrorIs(t, err, disk.ErrNotSupported)
	require.Contains(t, err.Error(), "rootfs")

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}
