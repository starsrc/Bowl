package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/diffpatch"
	"github.com/starsrc/bowl/internal/rpc"
)

type sandboxDiffResultJSON struct {
	TargetSandboxID string `json:"target_sandbox_id,omitempty"`
	SourceSandboxID string `json:"source_sandbox_id,omitempty"`
	SandboxID       string `json:"sandbox_id,omitempty"`
	FromSnapshotID  string `json:"from_snapshot_id,omitempty"`
	diffResultJSON
}

func resolveSandboxWorkspaceBranch(sb *computev1.Sandbox) string {
	if br := strings.TrimSpace(sb.GetWorkspaceBranch()); br != "" {
		return br
	}
	return defaultBranch
}

func sealSandboxForDiff(
	ctx context.Context,
	computeClient computev1connect.ComputeServiceClient,
	storageClient storagev1connect.StorageServiceClient,
	sb *computev1.Sandbox,
) (string, error) {
	if sb.GetState() == computev1.SandboxState_SANDBOX_STATE_RUNNING {
		resp, err := computeClient.CheckpointSandbox(ctx, connect.NewRequest(&computev1.CheckpointSandboxRequest{
			SandboxId: sb.GetSandboxId(),
			Label:     "auto-seal-diff",
		}))
		if err != nil {
			return "", mapComputeRPCError(err, "auto-seal sandbox checkpoint failed", sb.GetSandboxId())
		}
		return resp.Msg.GetSnapshot().GetWorkspaceCommitId(), nil
	}

	wsDiskID := sb.GetWorkspaceDiskId()
	wsBranch := resolveSandboxWorkspaceBranch(sb)
	resp, err := storageClient.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  wsDiskID,
		Branch:  wsBranch,
		Message: "auto-seal-diff",
	}))
	if err != nil {
		return "", runtimeExitErr(fmt.Errorf("auto-seal workspace branch %q failed: %w", wsBranch, err))
	}
	return resp.Msg.GetCommit().GetCommitId(), nil
}

func resolveSandboxBranchHeadCommit(
	ctx context.Context,
	storageClient storagev1connect.StorageServiceClient,
	diskID, branch string,
) (string, error) {
	resp, err := storageClient.ListBranches(ctx, connect.NewRequest(&storagev1.ListBranchesRequest{
		DiskId: diskID,
	}))
	if err != nil {
		return "", runtimeExitErr(fmt.Errorf("resolve workspace branch %q head commit failed: %w", branch, err))
	}
	for _, b := range resp.Msg.GetBranches() {
		if b.GetName() == branch {
			if b.GetHeadCommitId() == "" {
				return "", runtimeExitErr(fmt.Errorf("workspace branch %q on disk %s has no head commit", branch, diskID))
			}
			return b.GetHeadCommitId(), nil
		}
	}
	return "", runtimeExitErr(fmt.Errorf("workspace branch %q not found on disk %s", branch, diskID))
}

func findSnapshotForDiff(
	ctx context.Context,
	computeClient computev1connect.ComputeServiceClient,
	snapshotID string,
) (*computev1.Snapshot, error) {
	resp, err := computeClient.ListSnapshots(ctx, connect.NewRequest(&computev1.ListSnapshotsRequest{}))
	if err != nil {
		return nil, mapComputeRPCError(err, "lookup snapshot failed", "")
	}
	for _, s := range resp.Msg.GetSnapshots() {
		if s.GetSnapshotId() == snapshotID {
			return s, nil
		}
	}
	return nil, runtimeExitErr(fmt.Errorf("snapshot %q not found", snapshotID))
}

func toCLIExitErrorFromDiskErr(dErr *diskCLIError) error {
	if dErr == nil {
		return nil
	}
	if dErr.msg != "" {
		return &cliExitError{code: dErr.exitCode, err: errors.New(dErr.msg)}
	}
	if dErr.cause != nil {
		return &cliExitError{code: dErr.exitCode, err: dErr.cause}
	}
	return &cliExitError{code: dErr.exitCode, silent: true}
}

func renderSandboxDiffHuman(w io.Writer, res *sandboxDiffResultJSON, withPatch bool) {
	if res.TargetSandboxID != "" {
		fmt.Fprintf(w, "Target Sandbox: %s\n", res.TargetSandboxID)
	}
	if res.SourceSandboxID != "" {
		fmt.Fprintf(w, "Source Sandbox: %s\n", res.SourceSandboxID)
	}
	if res.SandboxID != "" {
		fmt.Fprintf(w, "Sandbox:        %s\n", res.SandboxID)
	}
	if res.FromSnapshotID != "" {
		fmt.Fprintf(w, "From Snapshot:  %s\n", res.FromSnapshotID)
	}
	renderDiffHuman(w, &res.diffResultJSON, withPatch)
}

func newSandboxDiffCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		patch         bool
		autoSeal      bool
		work          bool
		fromSnapshot  string
		pathPrefix    string
		conflictsOnly bool
		pageSizeRaw   int
		pageToken     string
	)

	cmd := &cobra.Command{
		Use:   "diff <target-sandbox>..<source-sandbox> | <sandbox-id> (--work | --from-snapshot <id>)",
		Short: "Show workspace filesystem differences between sandboxes, a snapshot, or a live working layer",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			specArg := args[0]
			flags := cmd.Flags()
			hasFromSnap := strings.TrimSpace(fromSnapshot) != "" || flags.Changed("from-snapshot")

			if work && hasFromSnap {
				return usageExitErr(errors.New("cannot combine --work and --from-snapshot"), false)
			}
			if work && autoSeal {
				return usageExitErr(errors.New("cannot combine --work and --auto-seal"), false)
			}
			if len(pathPrefix) > diffpatch.MaxPathBytes {
				return usageExitErr(fmt.Errorf("--path cannot exceed %d bytes", diffpatch.MaxPathBytes), false)
			}
			if strings.ContainsRune(pathPrefix, '\x00') {
				return usageExitErr(errors.New("--path cannot contain NUL bytes"), false)
			}
			if len(pageToken) > maxDiffPageTokenBytes {
				return usageExitErr(fmt.Errorf("--page-token cannot exceed %d bytes", maxDiffPageTokenBytes), false)
			}
			if strings.ContainsRune(pageToken, '\x00') {
				return usageExitErr(errors.New("--page-token cannot contain NUL bytes"), false)
			}
			var pageSize uint32
			if flags.Changed("page-size") {
				if pageSizeRaw < 1 || pageSizeRaw > 1000 {
					return usageExitErr(fmt.Errorf("invalid --page-size %d: must be an integer in [1, 1000]", pageSizeRaw), false)
				}
				pageSize = uint32(pageSizeRaw)
			}

			isRange := strings.Contains(specArg, "..")
			if isRange && (work || hasFromSnap) {
				return usageExitErr(errors.New("--work and --from-snapshot require a single <sandbox-id>, not a range"), false)
			}
			if !isRange && !work && !hasFromSnap {
				return usageExitErr(errors.New("specify <target-sandbox>..<source-sandbox>, or <sandbox-id> with --work or --from-snapshot"), true)
			}

			computeClient, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(computeClient)

			storageClient, exitCode, err := rt.newDiskStorageClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseIdleConnections(storageClient)

			ctx := context.Background()
			adapter := &diffAdapter{
				prefix:        pathPrefix,
				conflictsOnly: conflictsOnly,
				patch:         patch,
				pageSize:      pageSize,
				pageToken:     pageToken,
			}
			var resultMeta sandboxDiffResultJSON

			switch {
			case isRange:
				targetID, sourceID, splitErr := splitRangePair(specArg, "sandbox range")
				if splitErr != nil {
					return usageExitErr(splitErr, false)
				}
				if err := validateSandboxID(targetID); err != nil {
					return usageExitErr(fmt.Errorf("invalid target sandbox ID: %w", err), false)
				}
				if err := validateSandboxID(sourceID); err != nil {
					return usageExitErr(fmt.Errorf("invalid source sandbox ID: %w", err), false)
				}
				if targetID == sourceID {
					return usageExitErr(errors.New("target sandbox and source sandbox must be different"), false)
				}

				tgtResp, rpcErr := computeClient.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: targetID}))
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, "get target sandbox failed", targetID)
				}
				srcResp, rpcErr := computeClient.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: sourceID}))
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, "get source sandbox failed", sourceID)
				}
				tgtSB := tgtResp.Msg.GetSandbox()
				srcSB := srcResp.Msg.GetSandbox()
				if tgtSB == nil || srcSB == nil {
					return runtimeExitErr(errors.New("server returned empty sandbox metadata"))
				}
				if tgtSB.GetWorkspaceDiskId() == "" || srcSB.GetWorkspaceDiskId() == "" {
					return runtimeExitErr(errors.New("both sandboxes must have an attached workspace disk to diff"))
				}
				if tgtSB.GetWorkspaceDiskId() != srcSB.GetWorkspaceDiskId() {
					return runtimeExitErr(fmt.Errorf(
						"sandboxes %q and %q do not share the same workspace disk (%s != %s)",
						targetID, sourceID, tgtSB.GetWorkspaceDiskId(), srcSB.GetWorkspaceDiskId(),
					))
				}
				tgtBranch := resolveSandboxWorkspaceBranch(tgtSB)
				srcBranch := resolveSandboxWorkspaceBranch(srcSB)
				if tgtBranch == srcBranch {
					return runtimeExitErr(fmt.Errorf("sandboxes %q and %q share the same workspace branch %q", targetID, sourceID, tgtBranch))
				}
				if autoSeal {
					if _, sealErr := sealSandboxForDiff(ctx, computeClient, storageClient, tgtSB); sealErr != nil {
						return sealErr
					}
					if _, sealErr := sealSandboxForDiff(ctx, computeClient, storageClient, srcSB); sealErr != nil {
						return sealErr
					}
				}
				adapter.diskID = tgtSB.GetWorkspaceDiskId()
				adapter.mode = diffpatch.ModeBranches
				adapter.targetBranch = tgtBranch
				adapter.sourceBranch = srcBranch
				resultMeta.TargetSandboxID = targetID
				resultMeta.SourceSandboxID = sourceID

			case work:
				if err := validateSandboxID(specArg); err != nil {
					return usageExitErr(err, false)
				}
				sbResp, rpcErr := computeClient.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: specArg}))
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, "get sandbox failed", specArg)
				}
				sb := sbResp.Msg.GetSandbox()
				if sb == nil || sb.GetWorkspaceDiskId() == "" {
					return runtimeExitErr(fmt.Errorf("sandbox %q has no attached workspace disk", specArg))
				}
				adapter.diskID = sb.GetWorkspaceDiskId()
				adapter.mode = diffpatch.ModeWork
				adapter.branch = resolveSandboxWorkspaceBranch(sb)
				resultMeta.SandboxID = specArg

			case hasFromSnap:
				if err := validateSandboxID(specArg); err != nil {
					return usageExitErr(err, false)
				}
				if err := validateSnapshotID(fromSnapshot, "--from-snapshot"); err != nil {
					return usageExitErr(err, false)
				}
				sbResp, rpcErr := computeClient.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: specArg}))
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, "get sandbox failed", specArg)
				}
				sb := sbResp.Msg.GetSandbox()
				if sb == nil || sb.GetWorkspaceDiskId() == "" {
					return runtimeExitErr(fmt.Errorf("sandbox %q has no attached workspace disk", specArg))
				}
				snap, snapErr := findSnapshotForDiff(ctx, computeClient, fromSnapshot)
				if snapErr != nil {
					return snapErr
				}
				if snap.GetWorkspaceDiskId() != sb.GetWorkspaceDiskId() {
					return runtimeExitErr(fmt.Errorf(
						"snapshot %q workspace disk (%s) does not match sandbox %q workspace disk (%s)",
						fromSnapshot, snap.GetWorkspaceDiskId(), specArg, sb.GetWorkspaceDiskId(),
					))
				}
				if snap.GetWorkspaceCommitId() == "" {
					return runtimeExitErr(fmt.Errorf("snapshot %q has no workspace commit ID", fromSnapshot))
				}
				var sourceCommitID string
				if autoSeal {
					sealedCommit, sealErr := sealSandboxForDiff(ctx, computeClient, storageClient, sb)
					if sealErr != nil {
						return sealErr
					}
					sourceCommitID = sealedCommit
				}
				if sourceCommitID == "" {
					headCommit, headErr := resolveSandboxBranchHeadCommit(ctx, storageClient, sb.GetWorkspaceDiskId(), resolveSandboxWorkspaceBranch(sb))
					if headErr != nil {
						return headErr
					}
					sourceCommitID = headCommit
				}
				adapter.diskID = sb.GetWorkspaceDiskId()
				adapter.mode = diffpatch.ModeCommits
				adapter.baseCommitID = snap.GetWorkspaceCommitId()
				adapter.sourceCommitID = sourceCommitID
				resultMeta.SandboxID = specArg
				resultMeta.FromSnapshotID = fromSnapshot
			}

			diffCtx, cancel := context.WithTimeout(ctx, diffRPCTimeout)
			defer cancel()

			outcome, dErr := adapter.invoke(diffCtx, storageClient)
			if dErr != nil {
				return toCLIExitErrorFromDiskErr(dErr)
			}
			diffPayload, ok := outcome.jsonPayload.(diffResultJSON)
			if !ok {
				return runtimeExitErr(errors.New("unexpected diff result payload"))
			}
			resultMeta.diffResultJSON = diffPayload

			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), resultMeta); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			renderSandboxDiffHuman(cmd.OutOrStdout(), &resultMeta, patch)
			return nil
		},
	}

	flags := cmd.Flags()
	flags.BoolVarP(&patch, "patch", "p", false, "Render unified line diffs, symlink changes, and binary notices")
	flags.BoolVar(&autoSeal, "auto-seal", false, "Seal dirty sandbox workspace(s) before computing the diff")
	flags.BoolVar(&work, "work", false, "Compare a sandbox live working layer against its workspace branch head commit")
	flags.StringVar(&fromSnapshot, "from-snapshot", "", "Compare a sandbox workspace against a snapshot's workspace commit")
	flags.StringVar(&pathPrefix, "path", "", "Path prefix filter up to 4096 bytes")
	flags.BoolVar(&conflictsOnly, "conflicts-only", false, "Return only entries with merge conflicts")
	flags.IntVar(&pageSizeRaw, "page-size", 0, "Maximum number of entries per page in [1, 1000]")
	flags.StringVar(&pageToken, "page-token", "", "Pagination cursor token")
	return cmd
}
