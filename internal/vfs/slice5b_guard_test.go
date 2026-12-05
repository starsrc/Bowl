package vfs

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func readVirtualStatsContent(t *testing.T, raw *RawFS) string {
	t.Helper()
	var openOut fuse.OpenOut
	st := raw.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Flags:    uint32(syscall.O_RDONLY),
	}, &openOut)
	require.Equal(t, fuse.OK, st)
	defer raw.Release(nil, &fuse.ReleaseIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Fh:       openOut.Fh,
	})

	buf := make([]byte, 8192)
	res, st := raw.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Fh:       openOut.Fh,
		Offset:   0,
		Size:     uint32(len(buf)),
	}, buf)
	require.Equal(t, fuse.OK, st)
	bytesOut, st := res.Bytes(buf)
	require.Equal(t, fuse.OK, st)
	return string(bytesOut)
}

func TestStep33_RawFS_GivenROConfig_ThenZeroEntryAndAttrTimeoutsPreserved(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	rawRO := NewRawFS(disk.NewBranchBackend(node, diskID, disk.DefaultBranchName), FSConfig{
		DiskID:   diskID,
		Branch:   disk.DefaultBranchName,
		ReadOnly: true,
	})

	var attrOut fuse.AttrOut
	st := rawRO.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}, &attrOut)
	require.Equal(t, fuse.OK, st)
	require.Zero(t, attrOut.AttrValid)
	require.Zero(t, attrOut.AttrValidNsec)

	rwRes, err := node.MountBranch(context.Background(), diskID, disk.DefaultBranchName, false, false)
	require.NoError(t, err)
	rwCtx := disk.WithWriterEpoch(context.Background(), rwRes.Mount.WriterEpoch)
	require.NoError(t, node.WithDisk(rwCtx, diskID, func(ds *disk.DiskStore) error {
		_, cErr := ds.Create(rwCtx, disk.DefaultBranchName, disk.RootIno, "fresh.txt", 0o644, 0, 0)
		return cErr
	}))

	var entryOut fuse.EntryOut
	st = rawRO.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "fresh.txt", &entryOut)
	require.Equal(t, fuse.OK, st)
	require.Zero(t, entryOut.EntryValid)
	require.Zero(t, entryOut.EntryValidNsec)
	require.Zero(t, entryOut.AttrValid)
	require.Zero(t, entryOut.AttrValidNsec)
}

func TestStep34_RawFS_GivenStatsEnabled_WhenFenced_ThenStatsReportsFencedReasonAndEpoch(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)

	var callbackCount atomic.Int32
	var callbackErr atomic.Value
	raw := NewRawFS(disk.NewBranchBackend(node, diskID, disk.DefaultBranchName), FSConfig{
		DiskID:          diskID,
		Branch:          disk.DefaultBranchName,
		MountID:         uuid.New(),
		Epoch:           7,
		EnableStatsFile: true,
		OnFence: func(err error) {
			callbackCount.Add(1)
			callbackErr.Store(err)
		},
	})

	before := readVirtualStatsContent(t, raw)
	require.Contains(t, before, "fenced: false\n")
	require.Contains(t, before, "epoch: 7\n")
	require.NotContains(t, before, "fence_reason:")

	cause := errors.New("preempted by newer writer epoch")
	raw.Fence(cause)
	raw.Fence(errors.New("duplicate fence should be ignored"))

	require.Equal(t, int32(1), callbackCount.Load())
	require.Equal(t, cause, callbackErr.Load())

	after := readVirtualStatsContent(t, raw)
	require.Contains(t, after, "fenced: true\n")
	require.Contains(t, after, "fence_reason: preempted by newer writer epoch\n")
	require.Contains(t, after, "epoch: 7\n")

	fencedBackend := NewRawFSWithBackend(nil, FSConfig{
		DiskID:          diskID,
		Branch:          disk.DefaultBranchName,
		Epoch:           9,
		EnableStatsFile: true,
	})
	fencedBackend.Fence(errors.New("transport disconnected"))
	var rootAttr fuse.AttrOut
	require.Equal(t, fuse.OK, fencedBackend.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}, &rootAttr))
	require.Equal(t, uint32(syscall.S_IFDIR|0o555), rootAttr.Mode)
	require.Zero(t, rootAttr.AttrValid)

	var statsEntry fuse.EntryOut
	require.Equal(t, fuse.OK, fencedBackend.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, ".stats", &statsEntry))
	require.Contains(t, readVirtualStatsContent(t, fencedBackend), "fence_reason: transport disconnected\n")
}

func TestStep34_Manager_GivenBusyLazyDetachWhereServeNeverExits_WhenForceUnmounted_ThenReleasesLeaseWithoutBlocking(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	srv := newFakeFuseServer()
	srv.unmountErr = syscall.EBUSY

	var detachedPath string
	mgr := newTestManager(node)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		return srv, nil
	}
	mgr.detachMount = func(point string) error {
		detachedPath = point
		return nil
	}

	mp := t.TempDir()
	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		MountPoint:         mp,
		LeaseRenewInterval: 25 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		srv.unmountErr = nil
		_ = srv.Unmount()
		srv.finishServe()
	})

	unmountCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	require.NoError(t, mgr.UnmountWithForce(unmountCtx, mp, true))
	require.Equal(t, mp, detachedPath)
	require.True(t, mnt.IsFenced())
	require.Empty(t, mgr.List())

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}
