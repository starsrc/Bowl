package disk

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestStep9_MergeStripPrivBits_FFFallbackAndPreservesO1FFWhenClean(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	d, err := openTestDisk(testDiskOptions{
		Dir:         t.TempDir(),
		DiskID:      "disk-step9-ff-safety",
		MaxBytes:    16 << 20,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, d.Close())
	})

	baseSuid, err := d.Create(ctx, DefaultBranchName, RootIno, "preexisting-suid.bin", 0o4755, 0, 0)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o4755, baseSuid.Mode)
	cBase, err := d.Commit(ctx, DefaultBranchName, "base commit with untouched suid")
	require.NoError(t, err)

	_, err = d.Fork(ctx, DefaultBranchName, "clean-ff", uuid.Nil)
	require.NoError(t, err)
	cleanFile, err := d.Create(ctx, "clean-ff", RootIno, "normal.txt", 0o644, 0, 0)
	require.NoError(t, err)
	require.NoError(t, d.SetXattr(ctx, "clean-ff", cleanFile.Ino, "user.tag", []byte("ok"), 0))
	cClean, err := d.Commit(ctx, "clean-ff", "clean ff commit")
	require.NoError(t, err)

	cleanDryRes, err := d.Merge(ctx, MergeOptions{
		SourceBranch:  "clean-ff",
		TargetBranch:  DefaultBranchName,
		StripPrivBits: true,
		DryRun:        true,
	})
	require.NoError(t, err)
	require.True(t, cleanDryRes.FastForward)
	require.Zero(t, cleanDryRes.StrippedCount)

	cleanRes, err := d.Merge(ctx, MergeOptions{
		SourceBranch:  "clean-ff",
		TargetBranch:  DefaultBranchName,
		StripPrivBits: true,
	})
	require.NoError(t, err)
	require.True(t, cleanRes.FastForward)
	require.Equal(t, cClean.ID, cleanRes.CommitID)
	require.Zero(t, cleanRes.StrippedCount)

	_, err = d.Fork(ctx, DefaultBranchName, "priv-ff", uuid.Nil)
	require.NoError(t, err)

	suidNode, err := d.Create(ctx, "priv-ff", RootIno, "suid.bin", 0o4755, 0, 0)
	require.NoError(t, err)
	sgidNode, err := d.Create(ctx, "priv-ff", RootIno, "sgid.bin", 0o2755, 0, 0)
	require.NoError(t, err)
	capNode, err := d.Create(ctx, "priv-ff", RootIno, "cap.bin", 0o755, 0, 0)
	require.NoError(t, err)
	require.NoError(t, d.SetXattr(ctx, "priv-ff", capNode.Ino, "security.capability", []byte{0x01, 0x00, 0x00, 0x02}, 0))
	require.NoError(t, d.SetXattr(ctx, "priv-ff", capNode.Ino, "user.keep", []byte("preserved"), 0))

	bothNode, err := d.Create(ctx, "priv-ff", RootIno, "both.bin", 0o6755, 0, 0)
	require.NoError(t, err)
	require.NoError(t, d.SetXattr(ctx, "priv-ff", bothNode.Ino, "security.capability", []byte{0x02}, 0))

	privDir, err := d.Mkdir(ctx, "priv-ff", RootIno, "privdir", 0o2755, 0, 0)
	require.NoError(t, err)

	_, err = d.Create(ctx, "priv-ff", RootIno, "regular.txt", 0o644, 0, 0)
	require.NoError(t, err)

	cPriv, err := d.Commit(ctx, "priv-ff", "privileged delta")
	require.NoError(t, err)

	mainBefore, err := d.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, cClean.ID, mainBefore.HeadCommitID)
	require.NotEqual(t, cBase.ID, mainBefore.HeadCommitID)

	dryRes, err := d.Merge(ctx, MergeOptions{
		SourceBranch:  "priv-ff",
		TargetBranch:  DefaultBranchName,
		StripPrivBits: true,
		DryRun:        true,
	})
	require.NoError(t, err)
	require.False(t, dryRes.FastForward)
	require.Equal(t, uint64(5), dryRes.StrippedCount)

	mainAfterDry, err := d.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, cClean.ID, mainAfterDry.HeadCommitID)

	mergeRes, err := d.Merge(ctx, MergeOptions{
		SourceBranch:  "priv-ff",
		TargetBranch:  DefaultBranchName,
		StripPrivBits: true,
	})
	require.NoError(t, err)
	require.False(t, mergeRes.FastForward)
	require.NotEqual(t, cPriv.ID, mergeRes.CommitID)
	require.Equal(t, uint64(5), mergeRes.StrippedCount)

	mergeCmt, err := d.GetCommit(mergeRes.CommitID)
	require.NoError(t, err)
	require.Equal(t, CommitKindMerge, mergeCmt.Kind)

	gotSuid, err := d.GetAttr(ctx, DefaultBranchName, suidNode.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o755, gotSuid.Mode)

	gotSgid, err := d.GetAttr(ctx, DefaultBranchName, sgidNode.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o755, gotSgid.Mode)

	gotCap, err := d.GetAttr(ctx, DefaultBranchName, capNode.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o755, gotCap.Mode)
	_, err = d.GetXattr(ctx, DefaultBranchName, capNode.Ino, "security.capability")
	require.ErrorIs(t, err, ErrNoData)
	keepVal, err := d.GetXattr(ctx, DefaultBranchName, capNode.Ino, "user.keep")
	require.NoError(t, err)
	require.Equal(t, []byte("preserved"), keepVal)

	gotBoth, err := d.GetAttr(ctx, DefaultBranchName, bothNode.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o755, gotBoth.Mode)
	_, err = d.GetXattr(ctx, DefaultBranchName, bothNode.Ino, "security.capability")
	require.ErrorIs(t, err, ErrNoData)

	gotPrivDir, err := d.GetAttr(ctx, DefaultBranchName, privDir.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeDir|0o755, gotPrivDir.Mode)

	entries, err := d.ReadDir(ctx, DefaultBranchName, RootIno)
	require.NoError(t, err)
	entryModes := make(map[string]uint32, len(entries))
	for _, e := range entries {
		entryModes[e.Name] = e.Mode
	}
	require.Equal(t, ModeRegular|0o755, entryModes["suid.bin"])
	require.Equal(t, ModeRegular|0o755, entryModes["sgid.bin"])
	require.Equal(t, ModeRegular|0o755, entryModes["both.bin"])
	require.Equal(t, ModeDir|0o755, entryModes["privdir"])

	srcSuid, err := d.GetAttr(ctx, "priv-ff", suidNode.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o4755, srcSuid.Mode)

	_, err = d.Fork(ctx, DefaultBranchName, "no-strip-ff", uuid.Nil)
	require.NoError(t, err)
	keptSuid, err := d.Create(ctx, "no-strip-ff", RootIno, "kept-suid.bin", 0o4755, 0, 0)
	require.NoError(t, err)
	cKept, err := d.Commit(ctx, "no-strip-ff", "keep priv by default")
	require.NoError(t, err)

	defaultRes, err := d.Merge(ctx, MergeOptions{
		SourceBranch: "no-strip-ff",
		TargetBranch: DefaultBranchName,
	})
	require.NoError(t, err)
	require.True(t, defaultRes.FastForward)
	require.Equal(t, cKept.ID, defaultRes.CommitID)
	require.Zero(t, defaultRes.StrippedCount)
	gotKept, err := d.GetAttr(ctx, DefaultBranchName, keptSuid.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o4755, gotKept.Mode)
}

func TestStep9_MergeStripPrivBits_ThreeWayMergeSubtreeFuseHardlinkAndDryRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	d, err := openTestDisk(testDiskOptions{
		Dir:         t.TempDir(),
		DiskID:      "disk-step9-3way",
		MaxBytes:    16 << 20,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, d.Close())
	})

	shared, err := d.Create(ctx, DefaultBranchName, RootIno, "shared.bin", 0o755, 0, 0)
	require.NoError(t, err)
	targetCap, err := d.Create(ctx, DefaultBranchName, RootIno, "replace-cap.bin", 0o755, 0, 0)
	require.NoError(t, err)
	require.NoError(t, d.SetXattr(ctx, DefaultBranchName, targetCap.Ino, "security.capability", []byte{0x09}, 0))
	_, err = d.Commit(ctx, DefaultBranchName, "base")
	require.NoError(t, err)

	_, err = d.Fork(ctx, DefaultBranchName, "feat", uuid.Nil)
	require.NoError(t, err)

	require.NoError(t, d.SetXattr(ctx, DefaultBranchName, shared.Ino, "user.main", []byte("m"), 0))
	_, err = d.Create(ctx, DefaultBranchName, RootIno, "main-only.txt", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = d.Commit(ctx, DefaultBranchName, "main diverge")
	require.NoError(t, err)

	suidMode := uint32(0o4755)
	_, err = d.SetAttr(ctx, "feat", shared.Ino, SetAttrReq{Mode: &suidMode})
	require.NoError(t, err)

	require.NoError(t, d.SetXattr(ctx, "feat", targetCap.Ino, "user.feat", []byte("f"), 0))

	sub, err := d.Mkdir(ctx, "feat", RootIno, "sub", 0o755, 0, 0)
	require.NoError(t, err)
	nested, err := d.Mkdir(ctx, "feat", sub.Ino, "nested", 0o2755, 0, 0)
	require.NoError(t, err)
	nestedTool, err := d.Create(ctx, "feat", nested.Ino, "tool", 0o4755, 0, 0)
	require.NoError(t, err)
	require.NoError(t, d.SetXattr(ctx, "feat", nestedTool.Ino, "security.capability", []byte{0x03}, 0))

	hlNode, err := d.Create(ctx, "feat", RootIno, "hl1", 0o4755, 0, 0)
	require.NoError(t, err)
	_, err = d.Link(ctx, "feat", hlNode.Ino, RootIno, "hl2")
	require.NoError(t, err)

	_, err = d.Commit(ctx, "feat", "feat priv changes")
	require.NoError(t, err)

	dryRes, err := d.Merge(ctx, MergeOptions{
		SourceBranch:  "feat",
		TargetBranch:  DefaultBranchName,
		StripPrivBits: true,
		DryRun:        true,
	})
	require.NoError(t, err)
	require.False(t, dryRes.FastForward)
	require.Equal(t, uint64(5), dryRes.StrippedCount)

	realRes, err := d.Merge(ctx, MergeOptions{
		SourceBranch:  "feat",
		TargetBranch:  DefaultBranchName,
		StripPrivBits: true,
	})
	require.NoError(t, err)
	require.False(t, realRes.FastForward)
	require.Equal(t, dryRes.StrippedCount, realRes.StrippedCount)

	gotShared, err := d.GetAttr(ctx, DefaultBranchName, shared.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o755, gotShared.Mode)
	gotUserMain, err := d.GetXattr(ctx, DefaultBranchName, shared.Ino, "user.main")
	require.NoError(t, err)
	require.Equal(t, []byte("m"), gotUserMain)

	_, err = d.GetXattr(ctx, DefaultBranchName, targetCap.Ino, "security.capability")
	require.ErrorIs(t, err, ErrNoData)

	gotNested, err := d.GetAttr(ctx, DefaultBranchName, nested.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeDir|0o755, gotNested.Mode)

	gotTool, err := d.GetAttr(ctx, DefaultBranchName, nestedTool.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o755, gotTool.Mode)
	_, err = d.GetXattr(ctx, DefaultBranchName, nestedTool.Ino, "security.capability")
	require.ErrorIs(t, err, ErrNoData)

	gotHL, err := d.GetAttr(ctx, DefaultBranchName, hlNode.Ino)
	require.NoError(t, err)
	require.Equal(t, ModeRegular|0o755, gotHL.Mode)
	require.Equal(t, uint32(2), gotHL.Nlink)

	rootEntries, err := d.ReadDir(ctx, DefaultBranchName, RootIno)
	require.NoError(t, err)
	for _, e := range rootEntries {
		if e.Name == "hl1" || e.Name == "hl2" {
			require.Equal(t, ModeRegular|0o755, e.Mode)
		}
	}
}
