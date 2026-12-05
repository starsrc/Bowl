package disk

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestStep8_MetadataQuotaBilling_AllOpsChargeAndEnforceNoSpaceWithRollback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	d, err := openTestDisk(testDiskOptions{
		Dir:         t.TempDir(),
		DiskID:      "disk-step8-meta-billing",
		MaxBytes:    4096,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, d.Close())
	})

	require.Equal(t, uint64(0), d.UsedBytes())
	require.Equal(t, uint64(1), d.UsedInodes())

	f1, err := d.Create(ctx, DefaultBranchName, RootIno, "file1", 0o644, 0, 0)
	require.NoError(t, err)
	wantUsed := uint64(256 + len("file1"))
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(2), d.UsedInodes())

	dir1, err := d.Mkdir(ctx, DefaultBranchName, RootIno, "dir1", 0o755, 0, 0)
	require.NoError(t, err)
	wantUsed += uint64(256 + len("dir1"))
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(3), d.UsedInodes())

	symTarget := "/usr/local/bin/target-payload"
	_, err = d.Symlink(ctx, DefaultBranchName, RootIno, "sym1", symTarget, 0, 0)
	require.NoError(t, err)
	wantUsed += uint64(256 + len("sym1") + len(symTarget))
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(4), d.UsedInodes())

	_, err = d.Mknod(ctx, DefaultBranchName, RootIno, "fifo1", ModeFIFO|0o644, 0, 0, 0)
	require.NoError(t, err)
	wantUsed += uint64(256 + len("fifo1"))
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(5), d.UsedInodes())

	_, err = d.Link(ctx, DefaultBranchName, f1.Ino, RootIno, "file1-link")
	require.NoError(t, err)
	wantUsed += uint64(256 + len("file1-link"))
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(5), d.UsedInodes())

	tmp1, err := d.CreateTmpfile(ctx, DefaultBranchName, RootIno, 0o600, 0, 0, false)
	require.NoError(t, err)
	wantUsed += uint64(256)
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(6), d.UsedInodes())

	_, err = d.Link(ctx, DefaultBranchName, tmp1.Ino, RootIno, "tmp-linked")
	require.NoError(t, err)
	wantUsed += uint64(len("tmp-linked"))
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(6), d.UsedInodes())

	xval := bytes.Repeat([]byte("x"), 200)
	require.NoError(t, d.SetXattr(ctx, DefaultBranchName, f1.Ino, "user.meta", xval, 0))
	wantUsed += uint64(256 + len("user.meta") + len(xval))
	require.Equal(t, wantUsed, d.UsedBytes())

	shorterXval := []byte("short")
	require.NoError(t, d.SetXattr(ctx, DefaultBranchName, f1.Ino, "user.meta", shorterXval, 0))
	wantUsed = wantUsed - uint64(len(xval)) + uint64(len(shorterXval))
	require.Equal(t, wantUsed, d.UsedBytes())

	require.NoError(t, d.Rename(ctx, DefaultBranchName, RenameReq{
		OldParentIno: RootIno,
		OldName:      "fifo1",
		NewParentIno: dir1.Ino,
		NewName:      "fifo1-renamed-longer",
	}))
	wantUsed = wantUsed - uint64(len("fifo1")) + uint64(len("fifo1-renamed-longer"))
	require.Equal(t, wantUsed, d.UsedBytes())

	hugeVal := bytes.Repeat([]byte("z"), 4096)
	err = d.SetXattr(ctx, DefaultBranchName, f1.Ino, "user.huge", hugeVal, 0)
	require.ErrorIs(t, err, ErrNoSpace)
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(6), d.UsedInodes())

	hugeTarget := string(bytes.Repeat([]byte("a"), 3000))
	_, err = d.Symlink(ctx, DefaultBranchName, RootIno, "bigsym", hugeTarget, 0, 0)
	require.ErrorIs(t, err, ErrNoSpace)
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(6), d.UsedInodes())

	require.NoError(t, d.RemoveXattr(ctx, DefaultBranchName, f1.Ino, "user.meta"))
	wantUsed -= uint64(256 + len("user.meta") + len(shorterXval))
	require.Equal(t, wantUsed, d.UsedBytes())

	require.NoError(t, d.Unlink(ctx, DefaultBranchName, dir1.Ino, "fifo1-renamed-longer", false))
	wantUsed -= uint64(256 + len("fifo1-renamed-longer"))
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(5), d.UsedInodes())

	require.NoError(t, d.Rmdir(ctx, DefaultBranchName, RootIno, "dir1"))
	wantUsed -= uint64(256 + len("dir1"))
	require.Equal(t, wantUsed, d.UsedBytes())
	require.Equal(t, uint64(4), d.UsedInodes())
}

func TestStep8_CommitDeleteQuotaResetBypass_DoesNotCreditCommittedBytesOrInodes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	d, err := openTestDisk(testDiskOptions{
		Dir:         t.TempDir(),
		DiskID:      "disk-step8-commit-delete",
		MaxBytes:    1 << 20,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, d.Close())
	})

	f1, err := d.Create(ctx, DefaultBranchName, RootIno, "committed.txt", 0o644, 0, 0)
	require.NoError(t, err)
	require.NoError(t, d.SetXattr(ctx, DefaultBranchName, f1.Ino, "user.committed", bytes.Repeat([]byte("c"), 512), 0))
	_, err = d.Mkdir(ctx, DefaultBranchName, RootIno, "committed-dir", 0o755, 0, 0)
	require.NoError(t, err)
	_, err = d.Symlink(ctx, DefaultBranchName, RootIno, "committed-sym", "/some/target/path", 0, 0)
	require.NoError(t, err)

	c1, err := d.Commit(ctx, DefaultBranchName, "commit metadata")
	require.NoError(t, err)
	require.Positive(t, c1.OwnedBytes)
	committedUsed := d.UsedBytes()
	committedInodes := d.UsedInodes()
	require.Equal(t, c1.OwnedBytes, committedUsed)
	require.Equal(t, uint64(4), committedInodes)

	require.NoError(t, d.SetXattr(ctx, DefaultBranchName, f1.Ino, "user.workonly", []byte("w"), 0))
	require.Equal(t, committedUsed+uint64(256+len("user.workonly")+1), d.UsedBytes())
	require.NoError(t, d.RemoveXattr(ctx, DefaultBranchName, f1.Ino, "user.workonly"))
	require.Equal(t, committedUsed, d.UsedBytes())

	require.NoError(t, d.RemoveXattr(ctx, DefaultBranchName, f1.Ino, "user.committed"))
	require.Equal(t, committedUsed, d.UsedBytes())
	require.Equal(t, committedInodes, d.UsedInodes())

	require.NoError(t, d.Unlink(ctx, DefaultBranchName, RootIno, "committed.txt", false))
	require.Equal(t, committedUsed, d.UsedBytes())
	require.Equal(t, committedInodes, d.UsedInodes())

	require.NoError(t, d.Unlink(ctx, DefaultBranchName, RootIno, "committed-sym", false))
	require.Equal(t, committedUsed, d.UsedBytes())
	require.Equal(t, committedInodes, d.UsedInodes())

	require.NoError(t, d.Rmdir(ctx, DefaultBranchName, RootIno, "committed-dir"))
	require.Equal(t, committedUsed, d.UsedBytes())
	require.Equal(t, committedInodes, d.UsedInodes())

	bm, err := d.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Zero(t, bm.WorkOwnedBytes)

	_, err = d.Reset(ctx, DefaultBranchName, c1.ParentID)
	require.NoError(t, err)
	pruned, err := d.PruneCommits(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, pruned)
	require.Zero(t, d.UsedBytes())
	require.Equal(t, uint64(1), d.UsedInodes())
}

func TestStep8_InodeQuotaO1_EnforcementRollbackStatFSAndReopenRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node1, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		MaxInodes:   5,
	})
	require.NoError(t, err)

	created, err := node1.CreateDisk(ctx, "inode-quota-disk", 16<<20)
	require.NoError(t, err)
	require.Equal(t, uint64(1), created.UsedInodes)
	require.Equal(t, uint64(5), created.MaxInodes)
	diskID := uuid.MustParse(created.DiskID)

	var expectedUsedBytes uint64
	require.NoError(t, node1.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f1, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "f1", 0o644, 0, 0)
		require.NoError(t, cErr)
		_, cErr = ds.Mkdir(ctx, DefaultBranchName, RootIno, "d1", 0o755, 0, 0)
		require.NoError(t, cErr)
		_, cErr = ds.Symlink(ctx, DefaultBranchName, RootIno, "s1", "/target", 0, 0)
		require.NoError(t, cErr)
		tmp, cErr := ds.CreateTmpfile(ctx, DefaultBranchName, RootIno, 0o600, 0, 0, true)
		require.NoError(t, cErr)

		require.Equal(t, uint64(5), ds.UsedInodes())
		usedAtCap := ds.UsedBytes()

		_, cErr = ds.Create(ctx, DefaultBranchName, RootIno, "overflow-file", 0o644, 0, 0)
		require.ErrorIs(t, cErr, ErrNoSpace)
		require.Equal(t, uint64(5), ds.UsedInodes())
		require.Equal(t, usedAtCap, ds.UsedBytes())

		_, cErr = ds.Mkdir(ctx, DefaultBranchName, RootIno, "overflow-dir", 0o755, 0, 0)
		require.ErrorIs(t, cErr, ErrNoSpace)
		require.Equal(t, uint64(5), ds.UsedInodes())
		require.Equal(t, usedAtCap, ds.UsedBytes())

		_, cErr = ds.Symlink(ctx, DefaultBranchName, RootIno, "overflow-sym", "/overflow", 0, 0)
		require.ErrorIs(t, cErr, ErrNoSpace)
		require.Equal(t, uint64(5), ds.UsedInodes())
		require.Equal(t, usedAtCap, ds.UsedBytes())

		_, cErr = ds.Mknod(ctx, DefaultBranchName, RootIno, "overflow-node", ModeFIFO|0o644, 0, 0, 0)
		require.ErrorIs(t, cErr, ErrNoSpace)
		require.Equal(t, uint64(5), ds.UsedInodes())
		require.Equal(t, usedAtCap, ds.UsedBytes())

		_, cErr = ds.CreateTmpfile(ctx, DefaultBranchName, RootIno, 0o600, 0, 0, true)
		require.ErrorIs(t, cErr, ErrNoSpace)
		require.Equal(t, uint64(5), ds.UsedInodes())
		require.Equal(t, usedAtCap, ds.UsedBytes())

		_, cErr = ds.Link(ctx, DefaultBranchName, f1.Ino, RootIno, "f1-hl")
		require.NoError(t, cErr)
		require.NoError(t, ds.SetXattr(ctx, DefaultBranchName, f1.Ino, "user.k", []byte("v"), 0))
		require.Equal(t, uint64(5), ds.UsedInodes())

		st, sErr := ds.StatFSBranch(ctx, DefaultBranchName)
		require.NoError(t, sErr)
		require.Equal(t, uint64(5), st.Files)
		require.Equal(t, uint64(0), st.Ffree)

		require.NoError(t, ds.PurgeOrphanInode(ctx, DefaultBranchName, tmp.Ino))
		require.Equal(t, uint64(4), ds.UsedInodes())

		st2, sErr := ds.StatFS(ctx)
		require.NoError(t, sErr)
		require.Equal(t, uint64(5), st2.Files)
		require.Equal(t, uint64(1), st2.Ffree)

		_, cErr = ds.Mknod(ctx, DefaultBranchName, RootIno, "fifo-after-purge", ModeFIFO|0o644, 0, 0, 0)
		require.NoError(t, cErr)
		require.Equal(t, uint64(5), ds.UsedInodes())

		expectedUsedBytes = ds.UsedBytes()
		return nil
	}))

	got1, err := node1.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, expectedUsedBytes, got1.UsedBytes)
	require.Equal(t, uint64(5), got1.UsedInodes)
	require.Equal(t, uint64(5), got1.MaxInodes)

	require.NoError(t, node1.Close(ctx))
	require.NoError(t, os.RemoveAll(filepath.Join(dataDir, "catalog")))

	node2, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node2.Close(ctx))
	})

	got2, err := node2.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, expectedUsedBytes, got2.UsedBytes)
	require.Equal(t, uint64(5), got2.UsedInodes)
	require.Equal(t, DeriveMaxInodes(16<<20), got2.MaxInodes)

	require.NoError(t, node2.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		require.Equal(t, expectedUsedBytes, ds.UsedBytes())
		require.Equal(t, uint64(5), ds.UsedInodes())
		require.Equal(t, DeriveMaxInodes(16<<20), ds.MaxInodes())
		return nil
	}))

	assertASTHasNoIdentifier(t, "countLiveInodes")
}
