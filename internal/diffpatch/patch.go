package diffpatch

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
)

type NodeSnapshot struct {
	Present       bool
	IsDir         bool
	IsSymlink     bool
	IsRegular     bool
	FileType      uint32
	TooLarge      bool
	Data          []byte
	SymlinkTarget string
}

type nodeChunkResult struct {
	mode          uint32
	fileSize      uint64
	data          []byte
	eof           bool
	symlinkTarget []byte
}

func RenderEntryPatch(
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	spec PatchSpec,
	resp *storagev1.DiffResponse,
	entry *storagev1.DiffEntry,
) (string, error) {
	relPath := strings.TrimPrefix(string(entry.GetPath()), "/")
	if relPath == "" {
		relPath = "."
	}

	var (
		left  NodeSnapshot
		right NodeSnapshot
		err   error
	)

	switch spec.Mode {
	case ModeBranches:
		if entry.GetTarget() != nil {
			targetCommitID := resp.GetTargetCommitId()
			if targetCommitID == "" {
				return fmt.Sprintf("--- a/%s\n+++ b/%s\nmissing target_commit_id: cannot read target commit content\n", relPath, relPath), nil
			}
			left, err = FetchCommitNode(ctx, client, spec.DiskID, targetCommitID, entry.GetTarget())
			if err != nil {
				return "", err
			}
		}
		if entry.GetSource() != nil {
			sourceCommitID := resp.GetSourceCommitId()
			if sourceCommitID == "" {
				return fmt.Sprintf("--- a/%s\n+++ b/%s\nmissing source_commit_id: cannot read source commit content\n", relPath, relPath), nil
			}
			right, err = FetchCommitNode(ctx, client, spec.DiskID, sourceCommitID, entry.GetSource())
			if err != nil {
				return "", err
			}
		}
	case ModeCommits:
		if leftSum := LeftSummary(entry); leftSum != nil {
			baseCommitID := resp.GetBaseCommitId()
			if baseCommitID == "" {
				baseCommitID = spec.BaseCommitID
			}
			left, err = FetchCommitNode(ctx, client, spec.DiskID, baseCommitID, leftSum)
			if err != nil {
				return "", err
			}
		}
		if entry.GetSource() != nil {
			sourceCommitID := resp.GetSourceCommitId()
			if sourceCommitID == "" {
				sourceCommitID = spec.SourceCommitID
			}
			right, err = FetchCommitNode(ctx, client, spec.DiskID, sourceCommitID, entry.GetSource())
			if err != nil {
				return "", err
			}
		}
	case ModeWork:
		if leftSum := LeftSummary(entry); leftSum != nil {
			baseCommitID := resp.GetBaseCommitId()
			if baseCommitID == "" {
				return fmt.Sprintf("--- a/%s\n+++ b/%s\nmissing base_commit_id: cannot read head commit content\n", relPath, relPath), nil
			}
			left, err = FetchCommitNode(ctx, client, spec.DiskID, baseCommitID, leftSum)
			if err != nil {
				return "", err
			}
		}
		right, err = FetchLiveBranchNode(ctx, client, spec.DiskID, spec.Branch, entry.GetSource())
		if err != nil {
			return "", err
		}
	}

	if !left.Present && !right.Present {
		return "", nil
	}

	if (left.Present && left.IsDir) || (right.Present && right.IsDir) {
		if left.IsDir != right.IsDir {
			return fmt.Sprintf("diff a/%s b/%s\nFile type changed (directory vs non-directory)\n", relPath, relPath), nil
		}
		return "", nil
	}
	if (left.Present && !left.IsDir && !left.IsSymlink && !left.IsRegular) ||
		(right.Present && !right.IsDir && !right.IsSymlink && !right.IsRegular) {
		if left.Present && right.Present && left.FileType != right.FileType {
			return fmt.Sprintf("diff a/%s b/%s\nFile type changed\n", relPath, relPath), nil
		}
		return "", nil
	}

	oldLabel := "a/" + relPath
	newLabel := "b/" + relPath
	if !left.Present {
		oldLabel = "/dev/null"
	}
	if !right.Present {
		newLabel = "/dev/null"
	}

	if left.IsSymlink || right.IsSymlink {
		if left.Present && right.Present && left.IsSymlink != right.IsSymlink {
			return fmt.Sprintf("diff %s %s\nFile type changed (symlink vs regular file)\n", oldLabel, newLabel), nil
		}
		oldLink := left.SymlinkTarget
		newLink := right.SymlinkTarget
		if oldLink == newLink && left.Present == right.Present {
			return "", nil
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "--- %s (symlink)\n+++ %s (symlink)\n", oldLabel, newLabel)
		switch {
		case !left.Present:
			fmt.Fprintf(&sb, "@@ -0,0 +1,1 @@\n+%s\n", newLink)
		case !right.Present:
			fmt.Fprintf(&sb, "@@ -1,1 +0,0 @@\n-%s\n", oldLink)
		default:
			fmt.Fprintf(&sb, "@@ -1,1 +1,1 @@\n-%s\n+%s\n", oldLink, newLink)
		}
		return sb.String(), nil
	}

	if left.TooLarge || right.TooLarge {
		return fmt.Sprintf("Binary files %s and %s differ (exceeds %.2f MiB patch limit)\n", oldLabel, newLabel, float64(MaxPatchFileBytes)/float64(1<<20)), nil
	}
	if bytes.IndexByte(left.Data, 0) >= 0 || bytes.IndexByte(right.Data, 0) >= 0 {
		return fmt.Sprintf("Binary files %s and %s differ\n", oldLabel, newLabel), nil
	}

	return FormatUnifiedDiff(oldLabel, newLabel, left.Data, right.Data), nil
}

func fetchNodeContent(
	summary *storagev1.DiffNodeSummary,
	readChunk func(offset uint64, size uint32) (nodeChunkResult, error),
) (NodeSnapshot, error) {
	if summary == nil {
		return NodeSnapshot{}, nil
	}
	ft := normalizeFileType(summary.GetMode())
	if isModeDir(summary.GetMode()) {
		return NodeSnapshot{Present: true, IsDir: true, FileType: posixIFDR}, nil
	}
	if !isModeSymlink(summary.GetMode()) && !isModeRegularOrDefault(summary.GetMode()) {
		return NodeSnapshot{Present: true, FileType: ft}, nil
	}
	if summary.GetSize() > MaxPatchFileBytes && !isModeSymlink(summary.GetMode()) {
		return NodeSnapshot{Present: true, IsRegular: true, FileType: posixIFRG, TooLarge: true}, nil
	}

	var buf []byte
	var offset uint64
	for {
		msg, err := readChunk(offset, ReadNodeChunkSize)
		if err != nil {
			return NodeSnapshot{}, err
		}
		if isModeSymlink(msg.mode) || isModeSymlink(summary.GetMode()) || len(msg.symlinkTarget) > 0 {
			return NodeSnapshot{
				Present:       true,
				IsSymlink:     true,
				FileType:      posixIFLN,
				SymlinkTarget: string(msg.symlinkTarget),
			}, nil
		}
		if msg.fileSize > MaxPatchFileBytes {
			return NodeSnapshot{Present: true, IsRegular: true, FileType: posixIFRG, TooLarge: true}, nil
		}
		if len(msg.data) > 0 {
			buf = append(buf, msg.data...)
			offset += uint64(len(msg.data))
		}
		if msg.eof || len(msg.data) == 0 || offset >= msg.fileSize {
			break
		}
	}
	return NodeSnapshot{
		Present:   true,
		IsRegular: true,
		FileType:  posixIFRG,
		Data:      buf,
	}, nil
}

func FetchCommitNode(
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, commitID string,
	summary *storagev1.DiffNodeSummary,
) (NodeSnapshot, error) {
	return fetchNodeContent(summary, func(offset uint64, size uint32) (nodeChunkResult, error) {
		resp, err := client.ReadCommitNode(ctx, connect.NewRequest(&storagev1.ReadCommitNodeRequest{
			DiskId:   diskID,
			CommitId: commitID,
			Ino:      summary.GetIno(),
			Offset:   offset,
			Size:     size,
		}))
		if err != nil {
			return nodeChunkResult{}, err
		}
		msg := resp.Msg
		return nodeChunkResult{
			mode:          msg.GetMode(),
			fileSize:      msg.GetFileSize(),
			data:          msg.GetData(),
			eof:           msg.GetEof(),
			symlinkTarget: msg.GetSymlinkTarget(),
		}, nil
	})
}

func FetchLiveBranchNode(
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, branch string,
	summary *storagev1.DiffNodeSummary,
) (NodeSnapshot, error) {
	return fetchNodeContent(summary, func(offset uint64, size uint32) (nodeChunkResult, error) {
		resp, err := client.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
			DiskId: diskID,
			Branch: branch,
			Ino:    summary.GetIno(),
			Offset: offset,
			Size:   size,
		}))
		if err != nil {
			return nodeChunkResult{}, err
		}
		msg := resp.Msg
		return nodeChunkResult{
			mode:          msg.GetMode(),
			fileSize:      msg.GetFileSize(),
			data:          msg.GetData(),
			eof:           msg.GetEof(),
			symlinkTarget: msg.GetSymlinkTarget(),
		}, nil
	})
}
