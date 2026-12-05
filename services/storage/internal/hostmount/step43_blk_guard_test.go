package hostmount_test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/vfs"
	hostclient "github.com/starsrc/bowl/pkg/hostmount"
	"github.com/starsrc/bowl/services/storage/internal/hostmount"
)

type fakeBlkHandle struct {
	devID   uint32
	devPath string
	done    chan struct{}
	once    sync.Once
}

func (h *fakeBlkHandle) DeviceID() uint32   { return h.devID }
func (h *fakeBlkHandle) DevicePath() string { return h.devPath }
func (h *fakeBlkHandle) Wait() <-chan struct{} {
	return h.done
}
func (h *fakeBlkHandle) Stop(_ context.Context) error {
	h.once.Do(func() { close(h.done) })
	return nil
}

type fakeBlkDriver struct {
	nextID    atomic.Uint32
	mu        sync.Mutex
	attachErr error
}

func (d *fakeBlkDriver) Attach(_ context.Context, _ blk.DeviceConfig, _ blk.IOHandler) (blk.DeviceHandle, error) {
	d.mu.Lock()
	err := d.attachErr
	d.mu.Unlock()
	if err != nil {
		return nil, err
	}
	id := d.nextID.Add(1) - 1
	return &fakeBlkHandle{
		devID:   id,
		devPath: fmt.Sprintf("/dev/ublkb%d", id),
		done:    make(chan struct{}),
	}, nil
}

func newTestBlkManager(t *testing.T, node *disk.NodeStore, driver blk.Driver) *blk.Manager {
	t.Helper()
	factory := func(diskID uuid.UUID, branch string, virtualSizeBytes uint64, readOnly bool, epoch uint64) blk.BlockBackend {
		return blk.NewNodeBackend(node, diskID, branch, virtualSizeBytes, readOnly, epoch)
	}
	return blk.NewManagerWithDeps(node, factory, driver, nil)
}

func TestStep43_HostMountBlk_GivenRealNodeAndFakeDriver_WhenAttachListDetach_ThenFullLifecycleAndErrorContractsHold(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	rootfsDisk, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-blk-uds",
		MaxBytes:         16 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 64 << 20,
	})
	require.NoError(t, err)

	wsDisk, err := node.CreateDisk(ctx, "workspace-blk-uds", 16<<20)
	require.NoError(t, err)

	driver := &fakeBlkDriver{}
	blkMgr := newTestBlkManager(t, node, driver)
	vfsMgr := vfs.NewManager(node, func(diskID uuid.UUID, branch string) vfs.Backend {
		return disk.NewBranchBackend(node, diskID, branch)
	}, nil)

	_, client := startHostMountServer(t, hostmount.Options{
		Manager:    hostmount.NewVFSManagerAdapter(vfsMgr),
		BlkManager: hostmount.NewBlkManagerAdapter(blkMgr),
	})

	initial, err := client.ListBlockDevices(ctx)
	require.NoError(t, err)
	require.Empty(t, initial)

	attached, err := client.AttachBlock(ctx, hostclient.BlkAttachRequest{
		DiskID: rootfsDisk.DiskID,
		Branch: disk.DefaultBranchName,
	})
	require.NoError(t, err)
	require.Equal(t, rootfsDisk.DiskID, attached.DiskID)
	require.Equal(t, disk.DefaultBranchName, attached.Branch)
	require.Equal(t, "/dev/ublkb0", attached.DevicePath)
	require.Equal(t, uint32(0), attached.DeviceID)
	require.Equal(t, uint64(64<<20), attached.VirtualSizeBytes)
	require.False(t, attached.ReadOnly)
	require.NotEmpty(t, attached.MountID)
	require.Positive(t, attached.Epoch)

	devices, err := client.ListBlockDevices(ctx)
	require.NoError(t, err)
	require.Len(t, devices, 1)
	require.Equal(t, attached.MountID, devices[0].MountID)
	require.Equal(t, "/dev/ublkb0", devices[0].DevicePath)

	_, busyErr := client.AttachBlock(ctx, hostclient.BlkAttachRequest{
		DiskID: rootfsDisk.DiskID,
		Branch: disk.DefaultBranchName,
	})
	var apiErr *hostclient.APIError
	require.ErrorAs(t, busyErr, &apiErr)
	require.Equal(t, http.StatusConflict, apiErr.StatusCode)
	require.Equal(t, hostclient.CodeBusy, apiErr.Code)
	require.Contains(t, apiErr.Message, "--force")

	_, wsErr := client.AttachBlock(ctx, hostclient.BlkAttachRequest{
		DiskID: wsDisk.DiskID,
		Branch: disk.DefaultBranchName,
	})
	require.ErrorAs(t, wsErr, &apiErr)
	require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
	require.Equal(t, hostclient.CodeInvalidArgument, apiErr.Code)
	require.Contains(t, apiErr.Message, "bowl mount")

	_, notFoundErr := client.AttachBlock(ctx, hostclient.BlkAttachRequest{
		DiskID: uuid.NewString(),
	})
	require.ErrorAs(t, notFoundErr, &apiErr)
	require.Equal(t, http.StatusNotFound, apiErr.StatusCode)
	require.Equal(t, hostclient.CodeNotFound, apiErr.Code)

	detachResp, err := client.DetachBlock(ctx, hostclient.BlkDetachRequest{
		DevicePath: attached.DevicePath,
	})
	require.NoError(t, err)
	require.True(t, detachResp.Detached)
	require.Equal(t, attached.DevicePath, detachResp.DevicePath)
	require.Equal(t, attached.MountID, detachResp.MountID)

	afterDetach, err := client.ListBlockDevices(ctx)
	require.NoError(t, err)
	require.Empty(t, afterDetach)

	_, detachMissingErr := client.DetachBlock(ctx, hostclient.BlkDetachRequest{
		DevicePath: "/dev/ublkb99",
	})
	require.ErrorAs(t, detachMissingErr, &apiErr)
	require.Equal(t, http.StatusNotFound, apiErr.StatusCode)
	require.Equal(t, hostclient.CodeNotFound, apiErr.Code)

	roAttached, err := client.AttachBlock(ctx, hostclient.BlkAttachRequest{
		DiskID:   rootfsDisk.DiskID,
		Branch:   disk.DefaultBranchName,
		ReadOnly: true,
	})
	require.NoError(t, err)
	require.True(t, roAttached.ReadOnly)

	detachByID, err := client.DetachBlock(ctx, hostclient.BlkDetachRequest{
		MountID: roAttached.MountID,
	})
	require.NoError(t, err)
	require.True(t, detachByID.Detached)
	require.Equal(t, roAttached.MountID, detachByID.MountID)

	driver.mu.Lock()
	driver.attachErr = blk.ErrUblkUnavailable
	driver.mu.Unlock()

	_, noDevErr := client.AttachBlock(ctx, hostclient.BlkAttachRequest{
		DiskID: rootfsDisk.DiskID,
	})
	require.ErrorAs(t, noDevErr, &apiErr)
	require.Equal(t, http.StatusServiceUnavailable, apiErr.StatusCode)
	require.Equal(t, hostclient.CodeNoDevice, apiErr.Code)
	require.Contains(t, apiErr.Message, "modprobe ublk_drv")
}

func TestStep43_HostMountBlk_GivenUnauthorizedPeerOrNilBlkManager_ThenRejectsWith403Or503ENODEV(t *testing.T) {
	t.Run("SO_PEERCREDRejectsBlkEndpointsWith403", func(t *testing.T) {
		mgr := newFakeManager()
		_, client := startHostMountServer(t, hostmount.Options{
			Manager: mgr,
			PeerAuth: func(uint32) bool {
				return false
			},
		})
		_, err := client.ListBlockDevices(context.Background())
		var apiErr *hostclient.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
		require.Equal(t, hostclient.CodePermissionDenied, apiErr.Code)
	})

	t.Run("NilBlkManagerReturns503ENODEVWithModprobeHint", func(t *testing.T) {
		mgr := newFakeManager()
		_, client := startHostMountServer(t, hostmount.Options{
			Manager: mgr,
		})

		var apiErr *hostclient.APIError
		_, err := client.ListBlockDevices(context.Background())
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusServiceUnavailable, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeNoDevice, apiErr.Code)
		require.Contains(t, apiErr.Message, "modprobe ublk_drv")

		_, err = client.AttachBlock(context.Background(), hostclient.BlkAttachRequest{
			DiskID: uuid.NewString(),
		})
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusServiceUnavailable, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeNoDevice, apiErr.Code)

		_, err = client.DetachBlock(context.Background(), hostclient.BlkDetachRequest{
			DevicePath: "/dev/ublkb0",
		})
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusServiceUnavailable, apiErr.StatusCode)
		require.Equal(t, hostclient.CodeNoDevice, apiErr.Code)
	})
}
