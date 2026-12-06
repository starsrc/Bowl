package mcp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
)

const (
	defaultWorkspaceBranch = "main"
	maxDiffPathBytes       = 4096
	readNodeChunkSize      = 4 << 20
	maxPatchFileBytes      = 32 << 20
	maxMyersEditDist       = 2000

	posixIFMT = 0o170000
	posixIFDR = 0o040000
	posixIFRG = 0o100000
	posixIFLN = 0o120000
)

type diffArgs struct {
	SandboxID       string `json:"sandbox_id"`
	TargetSandboxID string `json:"target_sandbox_id"`
	DiskID          string `json:"disk_id"`
	FromRef         string `json:"from_ref"`
	ToRef           string `json:"to_ref"`
	Patch           bool   `json:"patch"`
	PathPrefix      string `json:"path_prefix"`
	ConflictsOnly   bool   `json:"conflicts_only"`
	PageSize        uint32 `json:"page_size"`
	PageToken       string `json:"page_token"`
}

type diffNodeSummaryJSON struct {
	Ino  uint64 `json:"ino"`
	Mode uint32 `json:"mode"`
	Size uint64 `json:"size"`
}

type diffEntryJSON struct {
	Path     string               `json:"path"`
	Kind     string               `json:"kind"`
	Conflict string               `json:"conflict,omitempty"`
	Base     *diffNodeSummaryJSON `json:"base,omitempty"`
	Target   *diffNodeSummaryJSON `json:"target,omitempty"`
	Source   *diffNodeSummaryJSON `json:"source,omitempty"`
	Patch    string               `json:"patch,omitempty"`
}

type diffSummaryJSON struct {
	Added     uint64 `json:"added"`
	Modified  uint64 `json:"modified"`
	Deleted   uint64 `json:"deleted"`
	Conflicts uint64 `json:"conflicts"`
}

type diffResultJSON struct {
	Mode            string          `json:"mode"`
	DiskID          string          `json:"disk_id"`
	SandboxID       string          `json:"sandbox_id,omitempty"`
	TargetSandboxID string          `json:"target_sandbox_id,omitempty"`
	Branch          string          `json:"branch,omitempty"`
	TargetBranch    string          `json:"target_branch,omitempty"`
	SourceBranch    string          `json:"source_branch,omitempty"`
	BaseCommitID    string          `json:"base_commit_id,omitempty"`
	TargetCommitID  string          `json:"target_commit_id,omitempty"`
	SourceCommitID  string          `json:"source_commit_id,omitempty"`
	Summary         diffSummaryJSON `json:"summary"`
	Entries         []diffEntryJSON `json:"entries"`
	NextPageToken   string          `json:"next_page_token,omitempty"`
}

type mcpDiffSpec struct {
	mode            string
	diskID          string
	sandboxID       string
	targetSandboxID string
	branch          string
	targetBranch    string
	sourceBranch    string
	baseCommitID    string
	sourceCommitID  string
}

func (s *Server) toolDiff(ctx context.Context, rawArgs []byte) (any, error) {
	if s.storage == nil {
		return nil, errors.New("storage client is not configured")
	}
	var args diffArgs
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if len(args.PathPrefix) > maxDiffPathBytes {
		return nil, fmt.Errorf("path_prefix cannot exceed %d bytes", maxDiffPathBytes)
	}
	if strings.ContainsRune(args.PathPrefix, '\x00') {
		return nil, errors.New("path_prefix cannot contain NUL bytes")
	}
	if args.PageSize > 1000 {
		return nil, fmt.Errorf("page_size must be in [0, 1000], got %d", args.PageSize)
	}

	spec, err := s.resolveDiffSpec(ctx, &args)
	if err != nil {
		return nil, err
	}

	var prefixBytes []byte
	if args.PathPrefix != "" {
		prefixBytes = []byte(args.PathPrefix)
	}

	var respMsg *storagev1.DiffResponse
	switch spec.mode {
	case "branches":
		resp, rpcErr := s.storage.DiffBranches(ctx, connect.NewRequest(&storagev1.DiffBranchesRequest{
			DiskId:        spec.diskID,
			SourceBranch:  spec.sourceBranch,
			TargetBranch:  spec.targetBranch,
			PathPrefix:    prefixBytes,
			ConflictsOnly: args.ConflictsOnly,
			PageSize:      args.PageSize,
			PageToken:     args.PageToken,
		}))
		if rpcErr != nil {
			return nil, rpcErr
		}
		respMsg = resp.Msg
	case "commits":
		resp, rpcErr := s.storage.DiffCommits(ctx, connect.NewRequest(&storagev1.DiffCommitsRequest{
			DiskId:         spec.diskID,
			BaseCommitId:   spec.baseCommitID,
			SourceCommitId: spec.sourceCommitID,
			PathPrefix:     prefixBytes,
			ConflictsOnly:  args.ConflictsOnly,
			PageSize:       args.PageSize,
			PageToken:      args.PageToken,
		}))
		if rpcErr != nil {
			return nil, rpcErr
		}
		respMsg = resp.Msg
	case "work":
		resp, rpcErr := s.storage.DiffWork(ctx, connect.NewRequest(&storagev1.DiffWorkRequest{
			DiskId:        spec.diskID,
			Branch:        spec.branch,
			PathPrefix:    prefixBytes,
			ConflictsOnly: args.ConflictsOnly,
			PageSize:      args.PageSize,
			PageToken:     args.PageToken,
		}))
		if rpcErr != nil {
			return nil, rpcErr
		}
		respMsg = resp.Msg
	default:
		return nil, fmt.Errorf("unsupported diff mode %q", spec.mode)
	}

	entries := respMsg.GetEntries()
	jsonEntries := make([]diffEntryJSON, 0, len(entries))
	for _, entry := range entries {
		var patchText string
		if args.Patch {
			p, patchErr := renderEntryPatch(ctx, s.storage, spec, respMsg, entry)
			if patchErr != nil {
				return nil, fmt.Errorf("read diff content for %s: %w", string(entry.GetPath()), patchErr)
			}
			patchText = p
		}
		jsonEntries = append(jsonEntries, diffEntryJSON{
			Path:     string(entry.GetPath()),
			Kind:     diffKindLabel(entry.GetKind()),
			Conflict: conflictKindLabel(entry.GetConflict()),
			Base:     toDiffNodeSummaryJSON(entry.GetBase()),
			Target:   toDiffNodeSummaryJSON(entry.GetTarget()),
			Source:   toDiffNodeSummaryJSON(entry.GetSource()),
			Patch:    patchText,
		})
	}

	summary := respMsg.GetSummary()
	return diffResultJSON{
		Mode:            spec.mode,
		DiskID:          spec.diskID,
		SandboxID:       spec.sandboxID,
		TargetSandboxID: spec.targetSandboxID,
		Branch:          spec.branch,
		TargetBranch:    spec.targetBranch,
		SourceBranch:    spec.sourceBranch,
		BaseCommitID:    respMsg.GetBaseCommitId(),
		TargetCommitID:  respMsg.GetTargetCommitId(),
		SourceCommitID:  respMsg.GetSourceCommitId(),
		Summary: diffSummaryJSON{
			Added:     summary.GetAdded(),
			Modified:  summary.GetModified(),
			Deleted:   summary.GetDeleted(),
			Conflicts: summary.GetConflicts(),
		},
		Entries:       jsonEntries,
		NextPageToken: respMsg.GetNextPageToken(),
	}, nil
}

func (s *Server) resolveDiffSpec(ctx context.Context, args *diffArgs) (mcpDiffSpec, error) {
	sandboxID := strings.TrimSpace(args.SandboxID)
	targetSandboxID := strings.TrimSpace(args.TargetSandboxID)
	diskID := strings.TrimSpace(args.DiskID)
	fromRef := strings.TrimSpace(args.FromRef)
	toRef := strings.TrimSpace(args.ToRef)

	if sandboxID != "" && targetSandboxID != "" {
		if s.compute == nil {
			return mcpDiffSpec{}, errors.New("compute client is not configured")
		}
		if err := validateSandboxID(sandboxID); err != nil {
			return mcpDiffSpec{}, err
		}
		if err := validateSandboxID(targetSandboxID); err != nil {
			return mcpDiffSpec{}, err
		}
		if sandboxID == targetSandboxID {
			return mcpDiffSpec{}, errors.New("sandbox_id and target_sandbox_id must be different")
		}
		tgtResp, err := s.compute.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: targetSandboxID}))
		if err != nil {
			return mcpDiffSpec{}, err
		}
		srcResp, err := s.compute.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: sandboxID}))
		if err != nil {
			return mcpDiffSpec{}, err
		}
		tgtSB := tgtResp.Msg.GetSandbox()
		srcSB := srcResp.Msg.GetSandbox()
		if tgtSB == nil || srcSB == nil {
			return mcpDiffSpec{}, errors.New("server returned empty sandbox metadata")
		}
		if tgtSB.GetWorkspaceDiskId() == "" || srcSB.GetWorkspaceDiskId() == "" {
			return mcpDiffSpec{}, errors.New("both sandboxes must have an attached workspace disk to diff")
		}
		if tgtSB.GetWorkspaceDiskId() != srcSB.GetWorkspaceDiskId() {
			return mcpDiffSpec{}, fmt.Errorf("sandboxes %q and %q do not share the same workspace disk (%s != %s)", targetSandboxID, sandboxID, tgtSB.GetWorkspaceDiskId(), srcSB.GetWorkspaceDiskId())
		}
		tgtBranch := resolveWorkspaceBranch(tgtSB)
		srcBranch := resolveWorkspaceBranch(srcSB)
		if tgtBranch == srcBranch {
			return mcpDiffSpec{}, fmt.Errorf("sandboxes %q and %q share the same workspace branch %q", targetSandboxID, sandboxID, tgtBranch)
		}
		return mcpDiffSpec{
			mode:            "branches",
			diskID:          tgtSB.GetWorkspaceDiskId(),
			sandboxID:       sandboxID,
			targetSandboxID: targetSandboxID,
			targetBranch:    tgtBranch,
			sourceBranch:    srcBranch,
		}, nil
	}

	if fromRef != "" && toRef != "" {
		if diskID == "" && sandboxID != "" {
			if s.compute == nil {
				return mcpDiffSpec{}, errors.New("compute client is not configured")
			}
			if err := validateSandboxID(sandboxID); err != nil {
				return mcpDiffSpec{}, err
			}
			sbResp, err := s.compute.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: sandboxID}))
			if err != nil {
				return mcpDiffSpec{}, err
			}
			sb := sbResp.Msg.GetSandbox()
			if sb == nil || sb.GetWorkspaceDiskId() == "" {
				return mcpDiffSpec{}, fmt.Errorf("sandbox %q has no attached workspace disk", sandboxID)
			}
			diskID = sb.GetWorkspaceDiskId()
		}
		if diskID == "" {
			return mcpDiffSpec{}, errors.New("disk_id or sandbox_id is required when using from_ref and to_ref")
		}
		if isUUID(fromRef) && isUUID(toRef) {
			return mcpDiffSpec{
				mode:           "commits",
				diskID:         diskID,
				sandboxID:      sandboxID,
				baseCommitID:   fromRef,
				sourceCommitID: toRef,
			}, nil
		}
		if strings.EqualFold(toRef, "work") {
			return mcpDiffSpec{
				mode:      "work",
				diskID:    diskID,
				sandboxID: sandboxID,
				branch:    fromRef,
			}, nil
		}
		return mcpDiffSpec{
			mode:         "branches",
			diskID:       diskID,
			sandboxID:    sandboxID,
			targetBranch: fromRef,
			sourceBranch: toRef,
		}, nil
	}

	if sandboxID != "" {
		if s.compute == nil {
			return mcpDiffSpec{}, errors.New("compute client is not configured")
		}
		if err := validateSandboxID(sandboxID); err != nil {
			return mcpDiffSpec{}, err
		}
		sbResp, err := s.compute.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: sandboxID}))
		if err != nil {
			return mcpDiffSpec{}, err
		}
		sb := sbResp.Msg.GetSandbox()
		if sb == nil || sb.GetWorkspaceDiskId() == "" {
			return mcpDiffSpec{}, fmt.Errorf("sandbox %q has no attached workspace disk", sandboxID)
		}
		wsDisk := sb.GetWorkspaceDiskId()
		wsBranch := resolveWorkspaceBranch(sb)

		if fromRef != "" {
			if isUUID(fromRef) {
				headCommit, headErr := s.resolveBranchHeadCommit(ctx, wsDisk, wsBranch)
				if headErr != nil {
					return mcpDiffSpec{}, headErr
				}
				return mcpDiffSpec{
					mode:           "commits",
					diskID:         wsDisk,
					sandboxID:      sandboxID,
					baseCommitID:   fromRef,
					sourceCommitID: headCommit,
				}, nil
			}
			if snapCommit, ok, snapErr := s.lookupSnapshotWorkspaceCommit(ctx, fromRef, wsDisk); snapErr != nil {
				return mcpDiffSpec{}, snapErr
			} else if ok {
				headCommit, headErr := s.resolveBranchHeadCommit(ctx, wsDisk, wsBranch)
				if headErr != nil {
					return mcpDiffSpec{}, headErr
				}
				return mcpDiffSpec{
					mode:           "commits",
					diskID:         wsDisk,
					sandboxID:      sandboxID,
					baseCommitID:   snapCommit,
					sourceCommitID: headCommit,
				}, nil
			}
			return mcpDiffSpec{
				mode:         "branches",
				diskID:       wsDisk,
				sandboxID:    sandboxID,
				targetBranch: fromRef,
				sourceBranch: wsBranch,
			}, nil
		}

		return mcpDiffSpec{
			mode:      "work",
			diskID:    wsDisk,
			sandboxID: sandboxID,
			branch:    wsBranch,
		}, nil
	}

	if diskID != "" {
		branch := fromRef
		if branch == "" {
			branch = defaultWorkspaceBranch
		}
		return mcpDiffSpec{
			mode:   "work",
			diskID: diskID,
			branch: branch,
		}, nil
	}

	return mcpDiffSpec{}, errors.New("specify sandbox_id (+ optional target_sandbox_id), or disk_id with from_ref/to_ref")
}

func (s *Server) resolveBranchHeadCommit(ctx context.Context, diskID, branch string) (string, error) {
	resp, err := s.storage.ListBranches(ctx, connect.NewRequest(&storagev1.ListBranchesRequest{DiskId: diskID}))
	if err != nil {
		return "", err
	}
	for _, b := range resp.Msg.GetBranches() {
		if b.GetName() == branch {
			if b.GetHeadCommitId() == "" {
				return "", fmt.Errorf("workspace branch %q on disk %s has no head commit", branch, diskID)
			}
			return b.GetHeadCommitId(), nil
		}
	}
	return "", fmt.Errorf("workspace branch %q not found on disk %s", branch, diskID)
}

func (s *Server) lookupSnapshotWorkspaceCommit(ctx context.Context, snapshotID, diskID string) (commitID string, found bool, err error) {
	resp, err := s.compute.ListSnapshots(ctx, connect.NewRequest(&computev1.ListSnapshotsRequest{}))
	if err != nil {
		return "", false, err
	}
	for _, snap := range resp.Msg.GetSnapshots() {
		if snap.GetSnapshotId() == snapshotID {
			if snap.GetWorkspaceDiskId() != diskID {
				return "", false, fmt.Errorf("snapshot %q workspace disk (%s) does not match sandbox workspace disk (%s)", snapshotID, snap.GetWorkspaceDiskId(), diskID)
			}
			if snap.GetWorkspaceCommitId() == "" {
				return "", false, fmt.Errorf("snapshot %q has no workspace commit ID", snapshotID)
			}
			return snap.GetWorkspaceCommitId(), true, nil
		}
	}
	return "", false, nil
}

func resolveWorkspaceBranch(sb *computev1.Sandbox) string {
	if br := strings.TrimSpace(sb.GetWorkspaceBranch()); br != "" {
		return br
	}
	return defaultWorkspaceBranch
}

func toDiffNodeSummaryJSON(s *storagev1.DiffNodeSummary) *diffNodeSummaryJSON {
	if s == nil {
		return nil
	}
	return &diffNodeSummaryJSON{
		Ino:  s.GetIno(),
		Mode: s.GetMode(),
		Size: s.GetSize(),
	}
}

func diffKindLabel(k storagev1.DiffKind) string {
	switch k {
	case storagev1.DiffKind_DIFF_KIND_ADDED:
		return "added"
	case storagev1.DiffKind_DIFF_KIND_MODIFIED:
		return "modified"
	case storagev1.DiffKind_DIFF_KIND_DELETED:
		return "deleted"
	default:
		return "unspecified"
	}
}

func conflictKindLabel(c storagev1.ConflictKind) string {
	switch c {
	case storagev1.ConflictKind_CONFLICT_KIND_ADD_ADD:
		return "ADD_ADD"
	case storagev1.ConflictKind_CONFLICT_KIND_CONTENT:
		return "CONTENT"
	case storagev1.ConflictKind_CONFLICT_KIND_MODIFY_DELETE:
		return "MODIFY_DELETE"
	case storagev1.ConflictKind_CONFLICT_KIND_DELETE_MODIFY:
		return "DELETE_MODIFY"
	case storagev1.ConflictKind_CONFLICT_KIND_TREE_DELETE_MODIFY:
		return "TREE_DELETE_MODIFY"
	case storagev1.ConflictKind_CONFLICT_KIND_TYPE:
		return "TYPE"
	case storagev1.ConflictKind_CONFLICT_KIND_DIR_FILE:
		return "DIR_FILE"
	case storagev1.ConflictKind_CONFLICT_KIND_ATTR:
		return "ATTR"
	case storagev1.ConflictKind_CONFLICT_KIND_XATTR:
		return "XATTR"
	case storagev1.ConflictKind_CONFLICT_KIND_XATTR_QUOTA:
		return "XATTR_QUOTA"
	case storagev1.ConflictKind_CONFLICT_KIND_SECURITY_ATTR:
		return "SECURITY_ATTR"
	case storagev1.ConflictKind_CONFLICT_KIND_HARDLINK:
		return "HARDLINK"
	default:
		return ""
	}
}

type nodeContentSnapshot struct {
	present       bool
	isDir         bool
	isSymlink     bool
	isRegular     bool
	fileType      uint32
	tooLarge      bool
	data          []byte
	symlinkTarget string
}

type nodeChunkResult struct {
	mode          uint32
	fileSize      uint64
	data          []byte
	eof           bool
	symlinkTarget []byte
}

func leftDiffSummary(entry *storagev1.DiffEntry) *storagev1.DiffNodeSummary {
	if entry.GetTarget() != nil {
		return entry.GetTarget()
	}
	return entry.GetBase()
}

func renderEntryPatch(
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	spec mcpDiffSpec,
	resp *storagev1.DiffResponse,
	entry *storagev1.DiffEntry,
) (string, error) {
	relPath := strings.TrimPrefix(string(entry.GetPath()), "/")
	if relPath == "" {
		relPath = "."
	}

	var (
		left  nodeContentSnapshot
		right nodeContentSnapshot
		err   error
	)

	switch spec.mode {
	case "branches":
		if entry.GetTarget() != nil {
			targetCommitID := resp.GetTargetCommitId()
			if targetCommitID == "" {
				return fmt.Sprintf("--- a/%s\n+++ b/%s\nmissing target_commit_id: cannot read target commit content\n", relPath, relPath), nil
			}
			left, err = fetchCommitNode(ctx, client, spec.diskID, targetCommitID, entry.GetTarget())
			if err != nil {
				return "", err
			}
		}
		if entry.GetSource() != nil {
			sourceCommitID := resp.GetSourceCommitId()
			if sourceCommitID == "" {
				return fmt.Sprintf("--- a/%s\n+++ b/%s\nmissing source_commit_id: cannot read source commit content\n", relPath, relPath), nil
			}
			right, err = fetchCommitNode(ctx, client, spec.diskID, sourceCommitID, entry.GetSource())
			if err != nil {
				return "", err
			}
		}
	case "commits":
		if leftSum := leftDiffSummary(entry); leftSum != nil {
			baseCommitID := resp.GetBaseCommitId()
			if baseCommitID == "" {
				baseCommitID = spec.baseCommitID
			}
			left, err = fetchCommitNode(ctx, client, spec.diskID, baseCommitID, leftSum)
			if err != nil {
				return "", err
			}
		}
		if entry.GetSource() != nil {
			sourceCommitID := resp.GetSourceCommitId()
			if sourceCommitID == "" {
				sourceCommitID = spec.sourceCommitID
			}
			right, err = fetchCommitNode(ctx, client, spec.diskID, sourceCommitID, entry.GetSource())
			if err != nil {
				return "", err
			}
		}
	case "work":
		if leftSum := leftDiffSummary(entry); leftSum != nil {
			baseCommitID := resp.GetBaseCommitId()
			if baseCommitID == "" {
				return fmt.Sprintf("--- a/%s\n+++ b/%s\nmissing base_commit_id: cannot read head commit content\n", relPath, relPath), nil
			}
			left, err = fetchCommitNode(ctx, client, spec.diskID, baseCommitID, leftSum)
			if err != nil {
				return "", err
			}
		}
		right, err = fetchLiveBranchNode(ctx, client, spec.diskID, spec.branch, entry.GetSource())
		if err != nil {
			return "", err
		}
	}

	if !left.present && !right.present {
		return "", nil
	}
	if (left.present && left.isDir) || (right.present && right.isDir) {
		if left.isDir != right.isDir {
			return fmt.Sprintf("diff a/%s b/%s\nFile type changed (directory vs non-directory)\n", relPath, relPath), nil
		}
		return "", nil
	}
	if (left.present && !left.isDir && !left.isSymlink && !left.isRegular) ||
		(right.present && !right.isDir && !right.isSymlink && !right.isRegular) {
		if left.present && right.present && left.fileType != right.fileType {
			return fmt.Sprintf("diff a/%s b/%s\nFile type changed\n", relPath, relPath), nil
		}
		return "", nil
	}

	oldLabel := "a/" + relPath
	newLabel := "b/" + relPath
	if !left.present {
		oldLabel = "/dev/null"
	}
	if !right.present {
		newLabel = "/dev/null"
	}

	if left.isSymlink || right.isSymlink {
		if left.present && right.present && left.isSymlink != right.isSymlink {
			return fmt.Sprintf("diff %s %s\nFile type changed (symlink vs regular file)\n", oldLabel, newLabel), nil
		}
		oldLink := left.symlinkTarget
		newLink := right.symlinkTarget
		if oldLink == newLink && left.present == right.present {
			return "", nil
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "--- %s (symlink)\n+++ %s (symlink)\n", oldLabel, newLabel)
		switch {
		case !left.present:
			fmt.Fprintf(&sb, "@@ -0,0 +1,1 @@\n+%s\n", newLink)
		case !right.present:
			fmt.Fprintf(&sb, "@@ -1,1 +0,0 @@\n-%s\n", oldLink)
		default:
			fmt.Fprintf(&sb, "@@ -1,1 +1,1 @@\n-%s\n+%s\n", oldLink, newLink)
		}
		return sb.String(), nil
	}

	if left.tooLarge || right.tooLarge {
		return fmt.Sprintf("Binary files %s and %s differ (exceeds 32MiB patch limit)\n", oldLabel, newLabel), nil
	}
	if bytes.IndexByte(left.data, 0) >= 0 || bytes.IndexByte(right.data, 0) >= 0 {
		return fmt.Sprintf("Binary files %s and %s differ\n", oldLabel, newLabel), nil
	}

	return formatUnifiedDiff(oldLabel, newLabel, left.data, right.data), nil
}

func normalizeFileType(mode uint32) uint32 {
	ft := mode & posixIFMT
	if ft == 0 {
		return posixIFRG
	}
	return ft
}

func isModeDir(mode uint32) bool {
	return mode&posixIFMT == posixIFDR
}

func isModeSymlink(mode uint32) bool {
	return mode&posixIFMT == posixIFLN
}

func isModeRegularOrDefault(mode uint32) bool {
	return normalizeFileType(mode) == posixIFRG
}

func fetchNodeContent(
	summary *storagev1.DiffNodeSummary,
	readChunk func(offset uint64, size uint32) (nodeChunkResult, error),
) (nodeContentSnapshot, error) {
	if summary == nil {
		return nodeContentSnapshot{}, nil
	}
	ft := normalizeFileType(summary.GetMode())
	if isModeDir(summary.GetMode()) {
		return nodeContentSnapshot{present: true, isDir: true, fileType: posixIFDR}, nil
	}
	if !isModeSymlink(summary.GetMode()) && !isModeRegularOrDefault(summary.GetMode()) {
		return nodeContentSnapshot{present: true, fileType: ft}, nil
	}
	if summary.GetSize() > maxPatchFileBytes && !isModeSymlink(summary.GetMode()) {
		return nodeContentSnapshot{present: true, isRegular: true, fileType: posixIFRG, tooLarge: true}, nil
	}

	var buf []byte
	var offset uint64
	for {
		msg, err := readChunk(offset, readNodeChunkSize)
		if err != nil {
			return nodeContentSnapshot{}, err
		}
		if isModeSymlink(msg.mode) || isModeSymlink(summary.GetMode()) || len(msg.symlinkTarget) > 0 {
			return nodeContentSnapshot{
				present:       true,
				isSymlink:     true,
				fileType:      posixIFLN,
				symlinkTarget: string(msg.symlinkTarget),
			}, nil
		}
		if msg.fileSize > maxPatchFileBytes {
			return nodeContentSnapshot{present: true, isRegular: true, fileType: posixIFRG, tooLarge: true}, nil
		}
		if len(msg.data) > 0 {
			buf = append(buf, msg.data...)
			offset += uint64(len(msg.data))
		}
		if msg.eof || len(msg.data) == 0 || offset >= msg.fileSize {
			break
		}
	}
	return nodeContentSnapshot{
		present:   true,
		isRegular: true,
		fileType:  posixIFRG,
		data:      buf,
	}, nil
}

func fetchCommitNode(
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, commitID string,
	summary *storagev1.DiffNodeSummary,
) (nodeContentSnapshot, error) {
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

func fetchLiveBranchNode(
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, branch string,
	summary *storagev1.DiffNodeSummary,
) (nodeContentSnapshot, error) {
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

type diffLineOpKind uint8

const (
	diffOpEqual diffLineOpKind = iota
	diffOpDelete
	diffOpInsert
)

type diffLineOp struct {
	kind   diffLineOpKind
	text   string
	oldIdx int
	newIdx int
}

type diffLines struct {
	lines      []string
	endsWithNL bool
}

func splitDiffLines(data []byte) diffLines {
	if len(data) == 0 {
		return diffLines{endsWithNL: true}
	}
	endsWithNL := data[len(data)-1] == '\n'
	trimmed := data
	if endsWithNL {
		trimmed = data[:len(data)-1]
	}
	if len(trimmed) == 0 && endsWithNL {
		return diffLines{lines: []string{""}, endsWithNL: true}
	}
	return diffLines{
		lines:      strings.Split(string(trimmed), "\n"),
		endsWithNL: endsWithNL,
	}
}

func computeLineOps(oldLines, newLines []string) []diffLineOp {
	n := len(oldLines)
	m := len(newLines)

	prefix := 0
	for prefix < n && prefix < m && oldLines[prefix] == newLines[prefix] {
		prefix++
	}
	suffix := 0
	for suffix < n-prefix && suffix < m-prefix && oldLines[n-1-suffix] == newLines[m-1-suffix] {
		suffix++
	}

	var ops []diffLineOp
	for i := range prefix {
		ops = append(ops, diffLineOp{kind: diffOpEqual, text: oldLines[i], oldIdx: i, newIdx: i})
	}

	midOld := oldLines[prefix : n-suffix]
	midNew := newLines[prefix : m-suffix]
	ops = append(ops, computeMyersMiddle(midOld, midNew, prefix)...)

	for i := range suffix {
		oi := n - suffix + i
		ni := m - suffix + i
		ops = append(ops, diffLineOp{kind: diffOpEqual, text: oldLines[oi], oldIdx: oi, newIdx: ni})
	}
	return ops
}

func computeMyersMiddle(a, b []string, baseOffset int) []diffLineOp {
	n := len(a)
	m := len(b)
	if n == 0 && m == 0 {
		return nil
	}
	if n == 0 {
		ops := make([]diffLineOp, m)
		for j, line := range b {
			ops[j] = diffLineOp{kind: diffOpInsert, text: line, oldIdx: baseOffset, newIdx: baseOffset + j}
		}
		return ops
	}
	if m == 0 {
		ops := make([]diffLineOp, n)
		for i, line := range a {
			ops[i] = diffLineOp{kind: diffOpDelete, text: line, oldIdx: baseOffset + i, newIdx: baseOffset}
		}
		return ops
	}

	maxD := min(n+m, maxMyersEditDist)
	v := make([]int, 2*maxD+1)
	offset := maxD
	trace := make([][]int, 0, min(maxD+1, 64))

	found := false
	for d := 0; d <= maxD; d++ {
		snap := make([]int, len(v))
		copy(snap, v)
		trace = append(trace, snap)

		for k := -d; k <= d; k += 2 {
			var x int
			if k == -d || (k != d && v[offset+k-1] < v[offset+k+1]) {
				x = v[offset+k+1]
			} else {
				x = v[offset+k-1] + 1
			}
			y := x - k
			for x < n && y < m && a[x] == b[y] {
				x++
				y++
			}
			v[offset+k] = x
			if x >= n && y >= m {
				found = true
				break
			}
		}
		if found {
			break
		}
	}

	if !found {
		ops := make([]diffLineOp, 0, n+m)
		for i, line := range a {
			ops = append(ops, diffLineOp{kind: diffOpDelete, text: line, oldIdx: baseOffset + i, newIdx: baseOffset})
		}
		for j, line := range b {
			ops = append(ops, diffLineOp{kind: diffOpInsert, text: line, oldIdx: baseOffset + n, newIdx: baseOffset + j})
		}
		return ops
	}

	var revOps []diffLineOp
	x, y := n, m
	for d := len(trace) - 1; d > 0; d-- {
		prevV := trace[d]
		k := x - y
		var prevK int
		if k == -d || (k != d && prevV[offset+k-1] < prevV[offset+k+1]) {
			prevK = k + 1
		} else {
			prevK = k - 1
		}
		prevX := prevV[offset+prevK]
		prevY := prevX - prevK

		for x > prevX && y > prevY {
			x--
			y--
			revOps = append(revOps, diffLineOp{
				kind:   diffOpEqual,
				text:   a[x],
				oldIdx: baseOffset + x,
				newIdx: baseOffset + y,
			})
		}
		if x > prevX {
			x--
			revOps = append(revOps, diffLineOp{
				kind:   diffOpDelete,
				text:   a[x],
				oldIdx: baseOffset + x,
				newIdx: baseOffset + y,
			})
		} else if y > prevY {
			y--
			revOps = append(revOps, diffLineOp{
				kind:   diffOpInsert,
				text:   b[y],
				oldIdx: baseOffset + x,
				newIdx: baseOffset + y,
			})
		}
	}
	for x > 0 && y > 0 {
		x--
		y--
		revOps = append(revOps, diffLineOp{
			kind:   diffOpEqual,
			text:   a[x],
			oldIdx: baseOffset + x,
			newIdx: baseOffset + y,
		})
	}

	for l, r := 0, len(revOps)-1; l < r; l, r = l+1, r-1 {
		revOps[l], revOps[r] = revOps[r], revOps[l]
	}
	return revOps
}

func formatUnifiedDiff(oldLabel, newLabel string, oldData, newData []byte) string {
	if bytes.Equal(oldData, newData) {
		return ""
	}
	oldParsed := splitDiffLines(oldData)
	newParsed := splitDiffLines(newData)
	ops := computeLineOps(oldParsed.lines, newParsed.lines)
	if len(ops) == 0 {
		return ""
	}

	const contextLines = 3
	type hunkRange struct {
		start int
		end   int
	}
	var hunks []hunkRange
	for i := 0; i < len(ops); i++ {
		if ops[i].kind == diffOpEqual {
			continue
		}
		hStart := max(0, i-contextLines)
		hEnd := i + 1
		for hEnd < len(ops) {
			if ops[hEnd].kind != diffOpEqual {
				hEnd++
				continue
			}
			nextChange := -1
			limit := min(len(ops), hEnd+2*contextLines+1)
			for j := hEnd; j < limit; j++ {
				if ops[j].kind != diffOpEqual {
					nextChange = j
					break
				}
			}
			if nextChange >= 0 {
				hEnd = nextChange + 1
			} else {
				hEnd = min(len(ops), hEnd+contextLines)
				break
			}
		}
		hunks = append(hunks, hunkRange{start: hStart, end: hEnd})
		i = hEnd - 1
	}
	if len(hunks) == 0 {
		return ""
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "--- %s\n+++ %s\n", oldLabel, newLabel)
	for _, hr := range hunks {
		hOps := ops[hr.start:hr.end]
		oldCount := 0
		newCount := 0
		oldStart := 0
		newStart := 0
		for _, op := range hOps {
			switch op.kind {
			case diffOpEqual:
				if oldCount == 0 {
					oldStart = op.oldIdx + 1
				}
				if newCount == 0 {
					newStart = op.newIdx + 1
				}
				oldCount++
				newCount++
			case diffOpDelete:
				if oldCount == 0 {
					oldStart = op.oldIdx + 1
				}
				if newCount == 0 {
					newStart = op.newIdx
				}
				oldCount++
			case diffOpInsert:
				if oldCount == 0 {
					oldStart = op.oldIdx
				}
				if newCount == 0 {
					newStart = op.newIdx + 1
				}
				newCount++
			}
		}
		fmt.Fprintf(&sb, "@@ -%d,%d +%d,%d @@\n", oldStart, oldCount, newStart, newCount)
		for _, op := range hOps {
			switch op.kind {
			case diffOpEqual:
				fmt.Fprintf(&sb, " %s\n", op.text)
			case diffOpDelete:
				fmt.Fprintf(&sb, "-%s\n", op.text)
				if !oldParsed.endsWithNL && op.oldIdx == len(oldParsed.lines)-1 {
					sb.WriteString("\\ No newline at end of file\n")
				}
			case diffOpInsert:
				fmt.Fprintf(&sb, "+%s\n", op.text)
				if !newParsed.endsWithNL && op.newIdx == len(newParsed.lines)-1 {
					sb.WriteString("\\ No newline at end of file\n")
				}
			}
		}
	}
	return sb.String()
}
