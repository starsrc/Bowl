package diffpatch

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
)

type fakeStorageClient struct {
	storagev1connect.UnimplementedStorageServiceHandler
	commitNodes map[string]fakeNode
	branchNodes map[string]fakeNode
	chunkLimit  int
	commitCalls int
	branchCalls int
}

type fakeNode struct {
	mode          uint32
	data          []byte
	fileSize      uint64
	symlinkTarget []byte
}

func newFakeStorageClient(chunkLimit int) *fakeStorageClient {
	return &fakeStorageClient{
		commitNodes: make(map[string]fakeNode),
		branchNodes: make(map[string]fakeNode),
		chunkLimit:  chunkLimit,
	}
}

func commitNodeKey(diskID, commitID string, ino uint64) string {
	return fmt.Sprintf("%s:%s:%d", diskID, commitID, ino)
}

func branchNodeKey(diskID, branch string, ino uint64) string {
	return fmt.Sprintf("%s:%s:%d", diskID, branch, ino)
}

func (f *fakeStorageClient) ReadCommitNode(
	_ context.Context,
	req *connect.Request[storagev1.ReadCommitNodeRequest],
) (*connect.Response[storagev1.ReadCommitNodeResponse], error) {
	f.commitCalls++
	msg := req.Msg
	node, ok := f.commitNodes[commitNodeKey(msg.GetDiskId(), msg.GetCommitId(), msg.GetIno())]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("commit node not found"))
	}
	return connect.NewResponse(f.sliceCommitNode(node, msg.GetOffset(), msg.GetSize())), nil
}

func (f *fakeStorageClient) ReadBranchNode(
	_ context.Context,
	req *connect.Request[storagev1.ReadBranchNodeRequest],
) (*connect.Response[storagev1.ReadBranchNodeResponse], error) {
	f.branchCalls++
	msg := req.Msg
	node, ok := f.branchNodes[branchNodeKey(msg.GetDiskId(), msg.GetBranch(), msg.GetIno())]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("branch node not found"))
	}
	res := f.sliceCommitNode(node, msg.GetOffset(), msg.GetSize())
	return connect.NewResponse(&storagev1.ReadBranchNodeResponse{
		Mode:          res.GetMode(),
		FileSize:      res.GetFileSize(),
		Data:          res.GetData(),
		Eof:           res.GetEof(),
		SymlinkTarget: res.GetSymlinkTarget(),
	}), nil
}

func (f *fakeStorageClient) sliceCommitNode(node fakeNode, offset uint64, reqSize uint32) *storagev1.ReadCommitNodeResponse {
	fileSize := node.fileSize
	if fileSize == 0 {
		fileSize = uint64(len(node.data))
	}
	if len(node.symlinkTarget) > 0 || isModeSymlink(node.mode) {
		return &storagev1.ReadCommitNodeResponse{
			Mode:          node.mode,
			FileSize:      uint64(len(node.symlinkTarget)),
			Eof:           true,
			SymlinkTarget: node.symlinkTarget,
		}
	}
	if offset >= uint64(len(node.data)) {
		return &storagev1.ReadCommitNodeResponse{
			Mode:     node.mode,
			FileSize: fileSize,
			Eof:      true,
		}
	}
	end := min(offset+uint64(reqSize), uint64(len(node.data)))
	if f.chunkLimit > 0 && end-offset > uint64(f.chunkLimit) {
		end = offset + uint64(f.chunkLimit)
	}
	chunk := make([]byte, end-offset)
	copy(chunk, node.data[offset:end])
	return &storagev1.ReadCommitNodeResponse{
		Mode:     node.mode,
		FileSize: fileSize,
		Data:     chunk,
		Eof:      end >= uint64(len(node.data)),
	}
}

type fakeClientAdapter struct {
	storagev1connect.StorageServiceClient
	fake *fakeStorageClient
}

func (a fakeClientAdapter) ReadCommitNode(
	ctx context.Context,
	req *connect.Request[storagev1.ReadCommitNodeRequest],
) (*connect.Response[storagev1.ReadCommitNodeResponse], error) {
	return a.fake.ReadCommitNode(ctx, req)
}

func (a fakeClientAdapter) ReadBranchNode(
	ctx context.Context,
	req *connect.Request[storagev1.ReadBranchNodeRequest],
) (*connect.Response[storagev1.ReadBranchNodeResponse], error) {
	return a.fake.ReadBranchNode(ctx, req)
}

func TestModeAndConverters(t *testing.T) {
	require.Equal(t, "unspecified", ModeUnspecified.String())
	require.Equal(t, "branches", ModeBranches.String())
	require.Equal(t, "commits", ModeCommits.String())
	require.Equal(t, "work", ModeWork.String())

	require.Nil(t, ToNodeSummary(nil))
	require.Equal(t, &NodeSummary{Ino: 42, Mode: 0o100644, Size: 128}, ToNodeSummary(&storagev1.DiffNodeSummary{
		Ino:  42,
		Mode: 0o100644,
		Size: 128,
	}))

	require.Equal(t, "added", KindLabel(storagev1.DiffKind_DIFF_KIND_ADDED))
	require.Equal(t, "modified", KindLabel(storagev1.DiffKind_DIFF_KIND_MODIFIED))
	require.Equal(t, "deleted", KindLabel(storagev1.DiffKind_DIFF_KIND_DELETED))
	require.Equal(t, "unspecified", KindLabel(storagev1.DiffKind_DIFF_KIND_UNSPECIFIED))

	require.Equal(t, "ADD_ADD", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_ADD_ADD))
	require.Equal(t, "CONTENT", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_CONTENT))
	require.Equal(t, "MODIFY_DELETE", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_MODIFY_DELETE))
	require.Equal(t, "DELETE_MODIFY", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_DELETE_MODIFY))
	require.Equal(t, "TREE_DELETE_MODIFY", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_TREE_DELETE_MODIFY))
	require.Equal(t, "TYPE", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_TYPE))
	require.Equal(t, "DIR_FILE", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_DIR_FILE))
	require.Equal(t, "ATTR", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_ATTR))
	require.Equal(t, "XATTR", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_XATTR))
	require.Equal(t, "XATTR_QUOTA", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_XATTR_QUOTA))
	require.Equal(t, "SECURITY_ATTR", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_SECURITY_ATTR))
	require.Equal(t, "HARDLINK", ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_HARDLINK))
	require.Empty(t, ConflictLabel(storagev1.ConflictKind_CONFLICT_KIND_UNSPECIFIED))

	base := &storagev1.DiffNodeSummary{Ino: 1}
	target := &storagev1.DiffNodeSummary{Ino: 2}
	require.Equal(t, target, LeftSummary(&storagev1.DiffEntry{Base: base, Target: target}))
	require.Equal(t, base, LeftSummary(&storagev1.DiffEntry{Base: base}))
}

func TestFormatUnifiedDiff_HunksAndMissingTrailingNewlines(t *testing.T) {
	require.Empty(t, FormatUnifiedDiff("a/f.txt", "b/f.txt", []byte("same\n"), []byte("same\n")))

	oldLines := []string{
		"l1", "l2", "l3", "l4", "l5", "l6", "l7", "l8", "l9", "l10", "l11", "l12",
	}
	newLines := []string{
		"l1", "l2-changed", "l3", "l4", "l5", "l6", "l7", "l8", "l9", "l10", "l11-changed", "l12",
	}
	patch := FormatUnifiedDiff(
		"a/multi.txt",
		"b/multi.txt",
		[]byte(strings.Join(oldLines, "\n")+"\n"),
		[]byte(strings.Join(newLines, "\n")+"\n"),
	)
	require.Contains(t, patch, "--- a/multi.txt\n+++ b/multi.txt\n")
	require.Equal(t, 2, strings.Count(patch, "@@ "))
	require.Contains(t, patch, "-l2\n+l2-changed\n")
	require.Contains(t, patch, "-l11\n+l11-changed\n")

	noNL := FormatUnifiedDiff("a/no_nl.txt", "b/no_nl.txt", []byte("old"), []byte("new"))
	require.Equal(t, "--- a/no_nl.txt\n+++ b/no_nl.txt\n@@ -1,1 +1,1 @@\n-old\n\\ No newline at end of file\n+new\n\\ No newline at end of file\n", noNL)

	added := FormatUnifiedDiff("/dev/null", "b/new.txt", nil, []byte("hello\n"))
	require.Equal(t, "--- /dev/null\n+++ b/new.txt\n@@ -0,0 +1,1 @@\n+hello\n", added)

	deleted := FormatUnifiedDiff("a/old.txt", "/dev/null", []byte("bye\n"), nil)
	require.Equal(t, "--- a/old.txt\n+++ /dev/null\n@@ -1,1 +0,0 @@\n-bye\n", deleted)
}

func TestRenderEntryPatch_ChunkedReadsSymlinksBinaryAndOversized(t *testing.T) {
	ctx := context.Background()

	t.Run("ChunkedCommitAndBranchReads", func(t *testing.T) {
		fake := newFakeStorageClient(4)
		client := fakeClientAdapter{fake: fake}

		oldContent := []byte("alpha\nbeta\ngamma\n")
		newContent := []byte("alpha\nBETA\ngamma\n")
		fake.commitNodes[commitNodeKey("disk-1", "c-base", 10)] = fakeNode{mode: 0o100644, data: oldContent}
		fake.branchNodes[branchNodeKey("disk-1", "dev", 11)] = fakeNode{mode: 0o100644, data: newContent}

		patch, err := RenderEntryPatch(
			ctx,
			client,
			PatchSpec{Mode: ModeWork, DiskID: "disk-1", Branch: "dev"},
			&storagev1.DiffResponse{BaseCommitId: "c-base"},
			&storagev1.DiffEntry{
				Path:   []byte("/dir/file.txt"),
				Base:   &storagev1.DiffNodeSummary{Ino: 10, Mode: 0o100644, Size: uint64(len(oldContent))},
				Source: &storagev1.DiffNodeSummary{Ino: 11, Mode: 0o100644, Size: uint64(len(newContent))},
			},
		)
		require.NoError(t, err)
		require.Greater(t, fake.commitCalls, 1)
		require.Greater(t, fake.branchCalls, 1)
		require.Contains(t, patch, "--- a/dir/file.txt\n+++ b/dir/file.txt\n")
		require.Contains(t, patch, "-beta\n+BETA\n")
	})

	t.Run("SymlinkDiffs", func(t *testing.T) {
		fake := newFakeStorageClient(0)
		client := fakeClientAdapter{fake: fake}

		fake.commitNodes[commitNodeKey("disk-1", "c1", 20)] = fakeNode{mode: 0o120777, symlinkTarget: []byte("/old/target")}
		fake.commitNodes[commitNodeKey("disk-1", "c2", 21)] = fakeNode{mode: 0o120777, symlinkTarget: []byte("/new/target")}

		patch, err := RenderEntryPatch(
			ctx,
			client,
			PatchSpec{Mode: ModeBranches, DiskID: "disk-1"},
			&storagev1.DiffResponse{TargetCommitId: "c1", SourceCommitId: "c2"},
			&storagev1.DiffEntry{
				Path:   []byte("/link"),
				Target: &storagev1.DiffNodeSummary{Ino: 20, Mode: 0o120777, Size: 11},
				Source: &storagev1.DiffNodeSummary{Ino: 21, Mode: 0o120777, Size: 11},
			},
		)
		require.NoError(t, err)
		require.Equal(t, "--- a/link (symlink)\n+++ b/link (symlink)\n@@ -1,1 +1,1 @@\n-/old/target\n+/new/target\n", patch)

		addedPatch, err := RenderEntryPatch(
			ctx,
			client,
			PatchSpec{Mode: ModeCommits, DiskID: "disk-1", BaseCommitID: "c1", SourceCommitID: "c2"},
			&storagev1.DiffResponse{},
			&storagev1.DiffEntry{
				Path:   []byte("/link"),
				Source: &storagev1.DiffNodeSummary{Ino: 21, Mode: 0o120777, Size: 11},
			},
		)
		require.NoError(t, err)
		require.Equal(t, "--- /dev/null (symlink)\n+++ b/link (symlink)\n@@ -0,0 +1,1 @@\n+/new/target\n", addedPatch)
	})

	t.Run("BinaryNULNotice", func(t *testing.T) {
		fake := newFakeStorageClient(0)
		client := fakeClientAdapter{fake: fake}

		fake.commitNodes[commitNodeKey("disk-1", "c1", 30)] = fakeNode{mode: 0o100644, data: []byte("abc\x00def")}
		fake.commitNodes[commitNodeKey("disk-1", "c2", 31)] = fakeNode{mode: 0o100644, data: []byte("text\n")}

		patch, err := RenderEntryPatch(
			ctx,
			client,
			PatchSpec{Mode: ModeCommits, DiskID: "disk-1", BaseCommitID: "c1", SourceCommitID: "c2"},
			&storagev1.DiffResponse{BaseCommitId: "c1", SourceCommitId: "c2"},
			&storagev1.DiffEntry{
				Path:   []byte("/bin.dat"),
				Base:   &storagev1.DiffNodeSummary{Ino: 30, Mode: 0o100644, Size: 7},
				Source: &storagev1.DiffNodeSummary{Ino: 31, Mode: 0o100644, Size: 5},
			},
		)
		require.NoError(t, err)
		require.Equal(t, "Binary files a/bin.dat and b/bin.dat differ\n", patch)
	})

	t.Run("OversizedNoticeFromSummaryAndChunkFileSize", func(t *testing.T) {
		fake := newFakeStorageClient(0)
		client := fakeClientAdapter{fake: fake}

		patchFromSummary, err := RenderEntryPatch(
			ctx,
			client,
			PatchSpec{Mode: ModeCommits, DiskID: "disk-1", BaseCommitID: "c1", SourceCommitID: "c2"},
			&storagev1.DiffResponse{BaseCommitId: "c1", SourceCommitId: "c2"},
			&storagev1.DiffEntry{
				Path:   []byte("/big.bin"),
				Source: &storagev1.DiffNodeSummary{Ino: 40, Mode: 0o100644, Size: MaxPatchFileBytes + 1},
			},
		)
		require.NoError(t, err)
		require.Equal(t, "Binary files /dev/null and b/big.bin differ (exceeds 32.00 MiB patch limit)\n", patchFromSummary)
		require.Zero(t, fake.commitCalls)

		fake.commitNodes[commitNodeKey("disk-1", "c2", 41)] = fakeNode{
			mode:     0o100644,
			fileSize: MaxPatchFileBytes + 1,
			data:     []byte("partial"),
		}
		patchFromChunk, err := RenderEntryPatch(
			ctx,
			client,
			PatchSpec{Mode: ModeCommits, DiskID: "disk-1", BaseCommitID: "c1", SourceCommitID: "c2"},
			&storagev1.DiffResponse{BaseCommitId: "c1", SourceCommitId: "c2"},
			&storagev1.DiffEntry{
				Path:   []byte("/big2.bin"),
				Source: &storagev1.DiffNodeSummary{Ino: 41, Mode: 0o100644, Size: 7},
			},
		)
		require.NoError(t, err)
		require.Equal(t, "Binary files /dev/null and b/big2.bin differ (exceeds 32.00 MiB patch limit)\n", patchFromChunk)
		require.Equal(t, 1, fake.commitCalls)
	})
}
