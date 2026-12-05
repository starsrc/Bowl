package vfs

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

var (
	_ Backend        = (*disk.BranchBackend)(nil)
	_ LeaseClient    = (*disk.NodeStore)(nil)
	_ DiskInfoGetter = (*disk.NodeStore)(nil)
)

type countingBackend struct {
	Backend
	calls atomic.Int64
}

func (c *countingBackend) Lookup(ctx context.Context, parentIno uint64, name string) (ent disk.Entry, inode disk.Inode, err error) {
	c.calls.Add(1)
	return c.Backend.Lookup(ctx, parentIno, name)
}

func (c *countingBackend) Create(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (disk.Inode, error) {
	c.calls.Add(1)
	return c.Backend.Create(ctx, parentIno, name, mode, uid, gid)
}

func (c *countingBackend) WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts disk.WriteOptions) (written int, inode disk.Inode, err error) {
	c.calls.Add(1)
	return c.Backend.WriteWithOptions(ctx, ino, offset, data, opts)
}

func (c *countingBackend) ReadInto(ctx context.Context, ino uint64, offset int64, size int, dst []byte) ([]byte, error) {
	c.calls.Add(1)
	return c.Backend.ReadInto(ctx, ino, offset, size, dst)
}

func TestStep32_BuildMountOptions_DisableWritebackAndNoSUIDNoDev(t *testing.T) {
	id := uuid.New()

	wtOpts := BuildMountOptions(FSConfig{
		DiskID:           id,
		Branch:           "main",
		ReadOnly:         false,
		DisableWriteback: true,
		NoSUIDNoDev:      true,
	})
	require.Zero(t, wtOpts.ExtraCapabilities&fuse.CAP_WRITEBACK_CACHE)
	require.NotZero(t, wtOpts.DisabledCapabilities&fuse.CAP_WRITEBACK_CACHE)
	require.NotZero(t, wtOpts.DisabledCapabilities&fuse.CAP_PASSTHROUGH)
	require.Contains(t, wtOpts.Options, "nosuid")
	require.Contains(t, wtOpts.Options, "nodev")

	wbOpts := BuildMountOptions(FSConfig{
		DiskID:           id,
		Branch:           "main",
		ReadOnly:         false,
		DisableWriteback: false,
		NoSUIDNoDev:      false,
	})
	require.NotZero(t, wbOpts.ExtraCapabilities&fuse.CAP_WRITEBACK_CACHE)
	require.Zero(t, wbOpts.DisabledCapabilities&fuse.CAP_WRITEBACK_CACHE)
	require.NotContains(t, wbOpts.Options, "nosuid")
	require.NotContains(t, wbOpts.Options, "nodev")
}

func TestStep32_NewRawFSWithBackend_RoutesThroughBackendAndFencesOnStaleEpoch(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	mntRes, err := node.MountBranch(ctx, diskID, disk.DefaultBranchName, false, false)
	require.NoError(t, err)
	mountID, err := uuid.Parse(mntRes.Mount.ID)
	require.NoError(t, err)

	base := disk.NewBranchBackend(node, diskID, disk.DefaultBranchName)
	require.NotNil(t, base)
	wrapped := &countingBackend{Backend: base}

	rawFS := NewRawFSWithBackend(wrapped, FSConfig{
		DiskID:  diskID,
		Branch:  disk.DefaultBranchName,
		MountID: mountID,
		Epoch:   mntRes.Mount.WriterEpoch,
	})

	var created fuse.CreateOut
	st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "hello.txt", &created)
	require.Equal(t, fuse.OK, st)

	written, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
		Offset:   0,
	}, []byte("via-backend"))
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(11), written)

	buf := make([]byte, 32)
	res, st := rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
		Offset:   0,
		Size:     32,
	}, buf)
	require.Equal(t, fuse.OK, st)
	got, st := res.Bytes(buf)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, "via-backend", string(got))

	var entry fuse.EntryOut
	st = rawFS.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "hello.txt", &entry)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, created.NodeId, entry.NodeId)
	require.GreaterOrEqual(t, wrapped.calls.Load(), int64(4))

	_, err = node.EvictMounts(ctx, diskID, disk.DefaultBranchName, uuid.Nil)
	require.NoError(t, err)

	st = rawFS.Flush(nil, &fuse.FlushIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
	})
	require.Equal(t, fuse.EBUSY, st)
	require.True(t, rawFS.IsFenced())

	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: created.NodeId}, Fh: created.Fh})
}
