package mcp

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/diffpatch"
)

const (
	defaultWorkspaceBranch = "main"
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

type diffResultJSON struct {
	Mode            string            `json:"mode"`
	DiskID          string            `json:"disk_id"`
	SandboxID       string            `json:"sandbox_id,omitempty"`
	TargetSandboxID string            `json:"target_sandbox_id,omitempty"`
	Branch          string            `json:"branch,omitempty"`
	TargetBranch    string            `json:"target_branch,omitempty"`
	SourceBranch    string            `json:"source_branch,omitempty"`
	BaseCommitID    string            `json:"base_commit_id,omitempty"`
	TargetCommitID  string            `json:"target_commit_id,omitempty"`
	SourceCommitID  string            `json:"source_commit_id,omitempty"`
	Summary         diffpatch.Summary `json:"summary"`
	Entries         []diffpatch.Entry `json:"entries"`
	NextPageToken   string            `json:"next_page_token,omitempty"`
}

type mcpDiffSpec struct {
	mode            diffpatch.Mode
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
	if len(args.PathPrefix) > diffpatch.MaxPathBytes {
		return nil, fmt.Errorf("path_prefix cannot exceed %d bytes", diffpatch.MaxPathBytes)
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
	case diffpatch.ModeBranches:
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
	case diffpatch.ModeCommits:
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
	case diffpatch.ModeWork:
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
		return nil, fmt.Errorf("unsupported diff mode %q", spec.mode.String())
	}

	patchSpec := diffpatch.PatchSpec{
		Mode:           spec.mode,
		DiskID:         spec.diskID,
		Branch:         spec.branch,
		BaseCommitID:   spec.baseCommitID,
		SourceCommitID: spec.sourceCommitID,
	}

	entries := respMsg.GetEntries()
	jsonEntries := make([]diffpatch.Entry, 0, len(entries))
	for _, entry := range entries {
		var patchText string
		if args.Patch {
			p, patchErr := diffpatch.RenderEntryPatch(ctx, s.storage, patchSpec, respMsg, entry)
			if patchErr != nil {
				return nil, fmt.Errorf("read diff content for %s: %w", string(entry.GetPath()), patchErr)
			}
			patchText = p
		}
		jsonEntries = append(jsonEntries, diffpatch.Entry{
			Path:     string(entry.GetPath()),
			Kind:     diffpatch.KindLabel(entry.GetKind()),
			Conflict: diffpatch.ConflictLabel(entry.GetConflict()),
			Base:     diffpatch.ToNodeSummary(entry.GetBase()),
			Target:   diffpatch.ToNodeSummary(entry.GetTarget()),
			Source:   diffpatch.ToNodeSummary(entry.GetSource()),
			Patch:    patchText,
		})
	}

	summary := respMsg.GetSummary()
	return diffResultJSON{
		Mode:            spec.mode.String(),
		DiskID:          spec.diskID,
		SandboxID:       spec.sandboxID,
		TargetSandboxID: spec.targetSandboxID,
		Branch:          spec.branch,
		TargetBranch:    spec.targetBranch,
		SourceBranch:    spec.sourceBranch,
		BaseCommitID:    respMsg.GetBaseCommitId(),
		TargetCommitID:  respMsg.GetTargetCommitId(),
		SourceCommitID:  respMsg.GetSourceCommitId(),
		Summary: diffpatch.Summary{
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
			mode:            diffpatch.ModeBranches,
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
				mode:           diffpatch.ModeCommits,
				diskID:         diskID,
				sandboxID:      sandboxID,
				baseCommitID:   fromRef,
				sourceCommitID: toRef,
			}, nil
		}
		if strings.EqualFold(toRef, "work") {
			return mcpDiffSpec{
				mode:      diffpatch.ModeWork,
				diskID:    diskID,
				sandboxID: sandboxID,
				branch:    fromRef,
			}, nil
		}
		return mcpDiffSpec{
			mode:         diffpatch.ModeBranches,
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
					mode:           diffpatch.ModeCommits,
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
					mode:           diffpatch.ModeCommits,
					diskID:         wsDisk,
					sandboxID:      sandboxID,
					baseCommitID:   snapCommit,
					sourceCommitID: headCommit,
				}, nil
			}
			return mcpDiffSpec{
				mode:         diffpatch.ModeBranches,
				diskID:       wsDisk,
				sandboxID:    sandboxID,
				targetBranch: fromRef,
				sourceBranch: wsBranch,
			}, nil
		}

		return mcpDiffSpec{
			mode:      diffpatch.ModeWork,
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
			mode:   diffpatch.ModeWork,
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
