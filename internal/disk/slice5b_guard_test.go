package disk

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestStep33_OrphanDeferral_GivenActiveROMount_WhenRWUnlinksOrOverwrites_ThenInodeReadableUntilRODetaches(t *testing.T) {
	curTime := time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC)
	td, err := openTestDisk(testDiskOptions{
		Dir:  t.TempDir(),
		Name: "step33-ro-orphan-unlink-rename",
		Now:  func() time.Time { return curTime },
	})
	require.NoError(t, err)
	defer func() { _ = td.Close() }()

	ctx := context.Background()
	rwRes, err := td.MountBranch(ctx, DefaultBranchName, false, false, 30*time.Second)
	require.NoError(t, err)
	rwCtx := WithWriterEpoch(ctx, rwRes.Mount.WriterEpoch)

	roRes, err := td.MountBranch(ctx, DefaultBranchName, true, false, 30*time.Second)
	require.NoError(t, err)

	fUnlink, err := td.Create(rwCtx, DefaultBranchName, RootIno, "to-unlink.txt", 0o644, 1000, 1000)
	require.NoError(t, err)
	_, err = td.Write(rwCtx, DefaultBranchName, fUnlink.Ino, 0, []byte("survive-unlink"))
	require.NoError(t, err)

	fTarget, err := td.Create(rwCtx, DefaultBranchName, RootIno, "overwrite-target.txt", 0o644, 1000, 1000)
	require.NoError(t, err)
	_, err = td.Write(rwCtx, DefaultBranchName, fTarget.Ino, 0, []byte("survive-rename-overwrite"))
	require.NoError(t, err)

	fSrc, err := td.Create(rwCtx, DefaultBranchName, RootIno, "replacement.txt", 0o644, 1000, 1000)
	require.NoError(t, err)
	_, err = td.Write(rwCtx, DefaultBranchName, fSrc.Ino, 0, []byte("new-version"))
	require.NoError(t, err)

	require.NoError(t, td.Unlink(rwCtx, DefaultBranchName, RootIno, "to-unlink.txt", false))
	require.NoError(t, td.Rename(rwCtx, DefaultBranchName, RenameReq{
		OldParentIno:       RootIno,
		OldName:            "replacement.txt",
		NewParentIno:       RootIno,
		NewName:            "overwrite-target.txt",
		TargetOpenInClient: false,
	}))

	_, _, err = td.Lookup(ctx, DefaultBranchName, RootIno, "to-unlink.txt")
	require.ErrorIs(t, err, ErrNotFound)

	attr1, err := td.GetAttr(ctx, DefaultBranchName, fUnlink.Ino)
	require.NoError(t, err)
	require.Zero(t, attr1.Nlink)
	data1, err := td.ReadInto(ctx, DefaultBranchName, fUnlink.Ino, 0, 64, nil)
	require.NoError(t, err)
	require.Equal(t, "survive-unlink", string(data1))

	attr2, err := td.GetAttr(ctx, DefaultBranchName, fTarget.Ino)
	require.NoError(t, err)
	require.Zero(t, attr2.Nlink)
	data2, err := td.ReadInto(ctx, DefaultBranchName, fTarget.Ino, 0, 64, nil)
	require.NoError(t, err)
	require.Equal(t, "survive-rename-overwrite", string(data2))

	require.NoError(t, td.Unmount(ctx, roRes.Mount.ID))

	require.NoError(t, td.PurgeOrphanInode(rwCtx, DefaultBranchName, fUnlink.Ino))
	_, err = td.GetAttr(ctx, DefaultBranchName, fUnlink.Ino)
	require.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, td.PurgeOrphanInode(rwCtx, DefaultBranchName, fTarget.Ino))
	_, err = td.GetAttr(ctx, DefaultBranchName, fTarget.Ino)
	require.ErrorIs(t, err, ErrNotFound)

	fPlain, err := td.Create(rwCtx, DefaultBranchName, RootIno, "plain-unlink.txt", 0o644, 1000, 1000)
	require.NoError(t, err)
	_, err = td.Write(rwCtx, DefaultBranchName, fPlain.Ino, 0, []byte("gone-immediately"))
	require.NoError(t, err)
	require.NoError(t, td.Unlink(rwCtx, DefaultBranchName, RootIno, "plain-unlink.txt", false))
	_, err = td.GetAttr(ctx, DefaultBranchName, fPlain.Ino)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestStep33_OrphanDeferral_GivenActiveROMount_WhenPurgeOrphanCalled_ThenDeferredUntilROExpiresOrUnmounts(t *testing.T) {
	curTime := time.Date(2026, 4, 15, 11, 0, 0, 0, time.UTC)
	td, err := openTestDisk(testDiskOptions{
		Dir:  t.TempDir(),
		Name: "step33-ro-orphan-purge-expiry",
		Now:  func() time.Time { return curTime },
	})
	require.NoError(t, err)
	defer func() { _ = td.Close() }()

	ctx := context.Background()
	rwRes, err := td.MountBranch(ctx, DefaultBranchName, false, false, 60*time.Second)
	require.NoError(t, err)
	rwCtx := WithWriterEpoch(ctx, rwRes.Mount.WriterEpoch)

	_, err = td.MountBranch(ctx, DefaultBranchName, true, false, 10*time.Second)
	require.NoError(t, err)

	f, err := td.Create(rwCtx, DefaultBranchName, RootIno, "held.txt", 0o644, 1000, 1000)
	require.NoError(t, err)
	_, err = td.Write(rwCtx, DefaultBranchName, f.Ino, 0, []byte("still-readable-after-rw-release"))
	require.NoError(t, err)

	require.NoError(t, td.Unlink(rwCtx, DefaultBranchName, RootIno, "held.txt", true))
	require.NoError(t, td.PurgeOrphanInode(rwCtx, DefaultBranchName, f.Ino))

	attr, err := td.GetAttr(ctx, DefaultBranchName, f.Ino)
	require.NoError(t, err)
	require.Zero(t, attr.Nlink)
	got, err := td.ReadInto(ctx, DefaultBranchName, f.Ino, 0, 64, nil)
	require.NoError(t, err)
	require.Equal(t, "still-readable-after-rw-release", string(got))

	curTime = curTime.Add(15 * time.Second)
	require.NoError(t, td.PurgeOrphanInode(rwCtx, DefaultBranchName, f.Ino))
	_, err = td.GetAttr(ctx, DefaultBranchName, f.Ino)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestStep33_OrphanDeferral_GivenActiveROMountOnOtherBranch_ThenCurrentBranchPurgesNormally(t *testing.T) {
	curTime := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	td, err := openTestDisk(testDiskOptions{
		Dir:  t.TempDir(),
		Name: "step33-ro-other-branch",
		Now:  func() time.Time { return curTime },
	})
	require.NoError(t, err)
	defer func() { _ = td.Close() }()

	ctx := context.Background()
	_, err = td.Commit(ctx, DefaultBranchName, "seed")
	require.NoError(t, err)
	_, err = td.Fork(ctx, DefaultBranchName, "feature", uuid.Nil)
	require.NoError(t, err)

	_, err = td.MountBranch(ctx, "feature", true, false, 30*time.Second)
	require.NoError(t, err)

	rwRes, err := td.MountBranch(ctx, DefaultBranchName, false, false, 30*time.Second)
	require.NoError(t, err)
	rwCtx := WithWriterEpoch(ctx, rwRes.Mount.WriterEpoch)

	f, err := td.Create(rwCtx, DefaultBranchName, RootIno, "main-only.txt", 0o644, 1000, 1000)
	require.NoError(t, err)
	_, err = td.Write(rwCtx, DefaultBranchName, f.Ino, 0, []byte("no-ro-on-main"))
	require.NoError(t, err)

	require.NoError(t, td.Unlink(rwCtx, DefaultBranchName, RootIno, "main-only.txt", false))
	_, err = td.GetAttr(ctx, DefaultBranchName, f.Ino)
	require.ErrorIs(t, err, ErrNotFound)
}
