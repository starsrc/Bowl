package disk

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStep36_ReadBranchNode_GivenLiveRegularSymlinkDirAndErrors_ReturnsExpectedResult(t *testing.T) {
	ctx := context.Background()
	td, err := openTestDisk(testDiskOptions{
		Dir:       t.TempDir(),
		DiskID:    "step36-read-branch-node",
		BlockSize: 4096,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, td.Close()) }()

	f, err := td.Create(ctx, DefaultBranchName, RootIno, "live.txt", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = td.Write(ctx, DefaultBranchName, f.Ino, 0, []byte("committed"))
	require.NoError(t, err)
	_, err = td.Commit(ctx, DefaultBranchName, "base commit")
	require.NoError(t, err)

	_, err = td.Write(ctx, DefaultBranchName, f.Ino, 0, []byte("dirty"))
	require.NoError(t, err)
	_, err = td.Write(ctx, DefaultBranchName, f.Ino, 4096, []byte("tail"))
	require.NoError(t, err)

	sym, err := td.Symlink(ctx, DefaultBranchName, RootIno, "live.lnk", "/target/live.txt", 0, 0)
	require.NoError(t, err)

	part, err := td.ReadBranchNode(ctx, DefaultBranchName, f.Ino, 0, 9)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o644, part.Mode)
	require.Equal(t, uint64(4100), part.FileSize)
	require.Equal(t, []byte("dirtytted"), part.Data)
	require.False(t, part.EOF)
	require.Empty(t, part.SymlinkTarget)

	tail, err := td.ReadBranchNode(ctx, DefaultBranchName, f.Ino, 4096, 16)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o644, tail.Mode)
	require.Equal(t, uint64(4100), tail.FileSize)
	require.Equal(t, []byte("tail"), tail.Data)
	require.True(t, tail.EOF)

	beyond, err := td.ReadBranchNode(ctx, DefaultBranchName, f.Ino, 8192, 16)
	require.NoError(t, err)
	require.Empty(t, beyond.Data)
	require.True(t, beyond.EOF)

	symRes, err := td.ReadBranchNode(ctx, DefaultBranchName, sym.Ino, 0, 64)
	require.NoError(t, err)
	require.Equal(t, ModeSymlink|0o777, symRes.Mode)
	require.Equal(t, uint64(len("/target/live.txt")), symRes.FileSize)
	require.True(t, symRes.EOF)
	require.Equal(t, []byte("/target/live.txt"), symRes.SymlinkTarget)

	_, err = td.ReadBranchNode(ctx, DefaultBranchName, RootIno, 0, 64)
	require.ErrorIs(t, err, ErrIsDir)

	_, err = td.ReadBranchNode(ctx, DefaultBranchName, 999999, 0, 64)
	require.ErrorIs(t, err, ErrNotFound)

	_, err = td.ReadBranchNode(ctx, "no-such-branch", f.Ino, 0, 64)
	require.ErrorIs(t, err, ErrNotFound)

	_, err = td.ReadBranchNode(ctx, "", f.Ino, 0, 64)
	require.ErrorIs(t, err, ErrInvalid)

	_, err = td.ReadBranchNode(ctx, DefaultBranchName, 0, 0, 64)
	require.ErrorIs(t, err, ErrInvalid)

	_, err = td.ReadBranchNode(ctx, DefaultBranchName, f.Ino, -1, 64)
	require.ErrorIs(t, err, ErrInvalid)

	_, err = td.ReadBranchNode(ctx, DefaultBranchName, f.Ino, 0, -1)
	require.ErrorIs(t, err, ErrInvalid)
}
