package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/rpc"
)

const (
	maxSnapshotIDBytes   = 128
	maxSnapshotLabelSize = 256
	maxForkPrefixBytes   = 96
	maxForkCount         = 32
)

type snapshotJSON struct {
	SnapshotID         string            `json:"snapshot_id"`
	ParentSnapshotID   string            `json:"parent_snapshot_id,omitempty"`
	SandboxID          string            `json:"sandbox_id"`
	SandboxInstanceUID string            `json:"sandbox_instance_uid,omitempty"`
	Kind               string            `json:"kind"`
	MemMode            string            `json:"mem_mode"`
	State              string            `json:"state"`
	RootFSDiskID       string            `json:"rootfs_disk_id,omitempty"`
	RootFSBranch       string            `json:"rootfs_branch,omitempty"`
	RootFSCommitID     string            `json:"rootfs_commit_id,omitempty"`
	WorkspaceDiskID    string            `json:"workspace_disk_id,omitempty"`
	WorkspaceBranch    string            `json:"workspace_branch,omitempty"`
	WorkspaceCommitID  string            `json:"workspace_commit_id,omitempty"`
	MemSizeMiB         uint32            `json:"mem_size_mib,omitempty"`
	VCPUs              uint32            `json:"vcpus,omitempty"`
	ChildRefCount      int64             `json:"child_ref_count"`
	CreatedAt          string            `json:"created_at,omitempty"`
	UpdatedAt          string            `json:"updated_at,omitempty"`
	LastError          string            `json:"last_error,omitempty"`
	NetworkMode        string            `json:"network_mode,omitempty"`
	EgressPolicy       *egressPolicyJSON `json:"egress_policy,omitempty"`
}

type snapshotListJSON struct {
	Snapshots []snapshotJSON `json:"snapshots"`
}

type snapshotDeleteJSON struct {
	SnapshotID string `json:"snapshot_id"`
	Deleted    bool   `json:"deleted"`
}

type sandboxForkJSON struct {
	SnapshotID string        `json:"snapshot_id,omitempty"`
	Sandboxes  []sandboxJSON `json:"sandboxes"`
}

type sandboxRewindJSON struct {
	ModeUsed    string       `json:"mode_used"`
	VMRestarted bool         `json:"vm_restarted"`
	Sandbox     *sandboxJSON `json:"sandbox,omitempty"`
}

type sandboxMergeJSON struct {
	SourceSandboxID string `json:"source_sandbox_id"`
	TargetSandboxID string `json:"target_sandbox_id"`
	DryRun          bool   `json:"dry_run"`
	StripPrivBits   bool   `json:"strip_priv_bits"`
	AutoSeal        bool   `json:"auto_seal"`
	BaseCommitID    string `json:"base_commit_id,omitempty"`
	TargetCommitID  string `json:"target_commit_id,omitempty"`
	SourceCommitID  string `json:"source_commit_id,omitempty"`
	CommitID        string `json:"commit_id,omitempty"`
	FastForward     bool   `json:"fast_forward"`
	UpToDate        bool   `json:"up_to_date"`
	StrippedCount   uint64 `json:"stripped_count"`
	Added           uint64 `json:"added"`
	Modified        uint64 `json:"modified"`
	Deleted         uint64 `json:"deleted"`
	Conflicts       uint64 `json:"conflicts"`
	TargetRebound   bool   `json:"target_rebound"`
}

type sandboxHibernateJSON struct {
	Sandbox  *sandboxJSON  `json:"sandbox,omitempty"`
	Snapshot *snapshotJSON `json:"snapshot,omitempty"`
}

func validateSnapshotID(raw, label string) error {
	if raw == "" {
		return fmt.Errorf("%s cannot be empty", label)
	}
	if len(raw) > maxSnapshotIDBytes {
		return fmt.Errorf("%s cannot exceed %d bytes, got %d bytes", label, maxSnapshotIDBytes, len(raw))
	}
	if strings.ContainsRune(raw, '\x00') || strings.ContainsRune(raw, '/') || strings.ContainsRune(raw, '\\') || raw == "." || raw == ".." {
		return fmt.Errorf("%s cannot contain NUL, slash, backslash, or dot segments", label)
	}
	return nil
}

func validateOptionalLabel(raw string) error {
	if len(raw) > maxSnapshotLabelSize {
		return fmt.Errorf("--label cannot exceed %d bytes, got %d bytes", maxSnapshotLabelSize, len(raw))
	}
	if strings.ContainsRune(raw, '\x00') {
		return errors.New("--label cannot contain NUL bytes")
	}
	return nil
}

func parseSnapshotMemModeFlag(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	case "full", "diff":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	default:
		return "", fmt.Errorf("invalid --mem-mode %q: must be auto, full, or diff", raw)
	}
}

func parseSnapshotStateFilter(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "creating", "ready", "deleting":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	default:
		return "", fmt.Errorf("invalid --state %q: must be creating, ready, or deleting", raw)
	}
}

func parseSnapshotKindFilter(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "checkpoint", "hibernate", "fork_base":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	default:
		return "", fmt.Errorf("invalid --kind %q: must be checkpoint, hibernate, or fork_base", raw)
	}
}

func parseRewindModeFlag(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto", "fs", "vm":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	default:
		return "", fmt.Errorf("invalid --mode %q: must be auto, fs, or vm", raw)
	}
}

func parseSandboxMergeStrategy(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "fail", "ours", "theirs":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	default:
		return "", fmt.Errorf("invalid --strategy %q: must be fail, ours, or theirs", raw)
	}
}

func parseSandboxResolveRule(raw string) (pathKey, side string, err error) {
	sep := strings.LastIndex(raw, "=")
	if sep <= 0 {
		return "", "", fmt.Errorf("invalid --resolve %q: expected <path>=fail|ours|theirs", raw)
	}
	pathKey = raw[:sep]
	side = strings.ToLower(strings.TrimSpace(raw[sep+1:]))
	if len(pathKey) > maxMergeResolveKeyLen {
		return "", "", fmt.Errorf("--resolve path cannot exceed %d bytes", maxMergeResolveKeyLen)
	}
	if strings.ContainsRune(pathKey, '\x00') {
		return "", "", errors.New("--resolve path cannot contain NUL bytes")
	}
	switch side {
	case "fail", "ours", "theirs":
		return pathKey, side, nil
	default:
		return "", "", fmt.Errorf("invalid --resolve %q: strategy must be fail, ours, or theirs", raw)
	}
}

func toSnapshotJSON(s *computev1.Snapshot) snapshotJSON {
	var createdAt, updatedAt string
	if s.GetCreatedAt() != nil {
		createdAt = s.GetCreatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	if s.GetUpdatedAt() != nil {
		updatedAt = s.GetUpdatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	return snapshotJSON{
		SnapshotID:         s.GetSnapshotId(),
		ParentSnapshotID:   s.GetParentSnapshotId(),
		SandboxID:          s.GetSandboxId(),
		SandboxInstanceUID: s.GetSandboxInstanceUid(),
		Kind:               s.GetKind(),
		MemMode:            s.GetMemMode(),
		State:              s.GetState(),
		RootFSDiskID:       s.GetRootfsDiskId(),
		RootFSBranch:       s.GetRootfsBranch(),
		RootFSCommitID:     s.GetRootfsCommitId(),
		WorkspaceDiskID:    s.GetWorkspaceDiskId(),
		WorkspaceBranch:    s.GetWorkspaceBranch(),
		WorkspaceCommitID:  s.GetWorkspaceCommitId(),
		MemSizeMiB:         s.GetMemSizeMib(),
		VCPUs:              s.GetVcpus(),
		ChildRefCount:      s.GetChildRefCount(),
		CreatedAt:          createdAt,
		UpdatedAt:          updatedAt,
		LastError:          s.GetLastError(),
		NetworkMode:        networkModeLabel(s.GetNetworkMode()),
		EgressPolicy:       toEgressPolicyJSON(s.GetEgressPolicy()),
	}
}

func printSnapshotDetail(w io.Writer, s *computev1.Snapshot) {
	sj := toSnapshotJSON(s)
	fmt.Fprintf(w, "Snapshot ID:    %s\n", sj.SnapshotID)
	fmt.Fprintf(w, "Sandbox ID:     %s\n", sj.SandboxID)
	if sj.ParentSnapshotID != "" {
		fmt.Fprintf(w, "Parent Snap:    %s\n", sj.ParentSnapshotID)
	}
	fmt.Fprintf(w, "Kind:           %s\n", sj.Kind)
	fmt.Fprintf(w, "Mem Mode:       %s\n", sj.MemMode)
	fmt.Fprintf(w, "State:          %s\n", sj.State)
	if sj.NetworkMode != "" {
		fmt.Fprintf(w, "Network Mode:   %s\n", sj.NetworkMode)
	}
	if sj.RootFSCommitID != "" {
		fmt.Fprintf(w, "RootFS Commit:  %s (disk=%s branch=%s)\n", sj.RootFSCommitID, sj.RootFSDiskID, sj.RootFSBranch)
	}
	if sj.WorkspaceCommitID != "" {
		fmt.Fprintf(w, "Work Commit:    %s (disk=%s branch=%s)\n", sj.WorkspaceCommitID, sj.WorkspaceDiskID, sj.WorkspaceBranch)
	}
	fmt.Fprintf(w, "Children:       %d\n", sj.ChildRefCount)
	if sj.CreatedAt != "" {
		fmt.Fprintf(w, "Created At:     %s\n", sj.CreatedAt)
	}
	if sj.UpdatedAt != "" {
		fmt.Fprintf(w, "Updated At:     %s\n", sj.UpdatedAt)
	}
	if sj.LastError != "" {
		fmt.Fprintf(w, "Last Error:     %s\n", sj.LastError)
	}
}

func renderSnapshotListTable(w io.Writer, items []snapshotJSON) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SNAPSHOT ID\tSANDBOX ID\tKIND\tMEM MODE\tSTATE\tPARENT\tCHILDREN\tUPDATED AT")
	for i := range items {
		sj := &items[i]
		parent := sj.ParentSnapshotID
		if parent == "" {
			parent = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\n",
			sj.SnapshotID,
			sj.SandboxID,
			sj.Kind,
			sj.MemMode,
			sj.State,
			parent,
			sj.ChildRefCount,
			sj.UpdatedAt,
		)
	}
	_ = tw.Flush()
}

func newSandboxCheckpointCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		label   string
		memMode string
	)

	cmd := &cobra.Command{
		Use:   "checkpoint <sandbox-id>",
		Short: "Capture a consistent VM memory and storage snapshot for a running sandbox",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			if err := validateOptionalLabel(label); err != nil {
				return usageExitErr(err, false)
			}
			mode, err := parseSnapshotMemModeFlag(memMode)
			if err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			resp, rpcErr := client.CheckpointSandbox(context.Background(), connect.NewRequest(&computev1.CheckpointSandboxRequest{
				SandboxId: sandboxID,
				Label:     label,
				MemMode:   mode,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "checkpoint sandbox failed", sandboxID)
			}
			snap := resp.Msg.GetSnapshot()
			if snap == nil {
				return runtimeExitErr(errors.New("server returned empty snapshot metadata"))
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), toSnapshotJSON(snap)); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			printSnapshotDetail(cmd.OutOrStdout(), snap)
			return nil
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&label, "label", "", "Optional label or message for the checkpoint")
	flags.StringVar(&memMode, "mem-mode", "auto", "Memory snapshot mode: auto, full, or diff")
	return cmd
}

func newSandboxSnapshotsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		sandboxID string
		parentID  string
		state     string
		kind      string
	)

	cmd := &cobra.Command{
		Use:   "snapshots",
		Short: "List persisted sandbox snapshots",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if sandboxID != "" {
				if err := validateSandboxID(sandboxID); err != nil {
					return usageExitErr(err, false)
				}
			}
			if parentID != "" {
				if err := validateSnapshotID(parentID, "--parent"); err != nil {
					return usageExitErr(err, false)
				}
			}
			normState, err := parseSnapshotStateFilter(state)
			if err != nil {
				return usageExitErr(err, false)
			}
			normKind, err := parseSnapshotKindFilter(kind)
			if err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			resp, rpcErr := client.ListSnapshots(ctx, connect.NewRequest(&computev1.ListSnapshotsRequest{
				SandboxId:        sandboxID,
				ParentSnapshotId: parentID,
				State:            normState,
				Kind:             normKind,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "list snapshots failed", sandboxID)
			}

			snaps := resp.Msg.GetSnapshots()
			items := make([]snapshotJSON, 0, len(snaps))
			for _, s := range snaps {
				items = append(items, toSnapshotJSON(s))
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), snapshotListJSON{Snapshots: items}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			renderSnapshotListTable(cmd.OutOrStdout(), items)
			return nil
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&sandboxID, "sandbox", "", "Filter snapshots by sandbox ID")
	flags.StringVar(&parentID, "parent", "", "Filter snapshots by parent snapshot ID")
	flags.StringVar(&state, "state", "", "Filter snapshots by state: creating, ready, or deleting")
	flags.StringVar(&kind, "kind", "", "Filter snapshots by kind: checkpoint, hibernate, or fork_base")
	return cmd
}

func newSandboxSnapshotRmCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "snapshot-rm <snapshot-id>",
		Short: "Delete an unreferenced sandbox snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			snapshotID := args[0]
			if err := validateSnapshotID(snapshotID, "snapshot-id"); err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			_, rpcErr := client.DeleteSnapshot(context.Background(), connect.NewRequest(&computev1.DeleteSnapshotRequest{
				SnapshotId: snapshotID,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "delete snapshot failed", "")
			}

			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), snapshotDeleteJSON{
					SnapshotID: snapshotID,
					Deleted:    true,
				}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Removed snapshot %s\n", snapshotID)
			return nil
		},
	}
}

func executeForkSandbox(
	rt *cliRuntime,
	rootOpts *rootOptions,
	cmd *cobra.Command,
	req *computev1.ForkSandboxRequest,
) error {
	client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
	if err != nil {
		return &cliExitError{code: exitCode, err: err}
	}
	defer rpc.CloseComputeIdleConnections(client)

	resp, rpcErr := client.ForkSandbox(context.Background(), connect.NewRequest(req))
	if rpcErr != nil {
		return mapComputeRPCError(rpcErr, "fork sandbox failed", req.GetSourceSandboxId())
	}

	sbs := resp.Msg.GetSandboxes()
	items := make([]sandboxJSON, 0, len(sbs))
	for _, sb := range sbs {
		items = append(items, toSandboxJSON(sb))
	}
	payload := sandboxForkJSON{
		SnapshotID: resp.Msg.GetSnapshotId(),
		Sandboxes:  items,
	}
	if rootOpts.jsonOut {
		if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), payload); code != 0 {
			return &cliExitError{code: code, silent: true}
		}
		return nil
	}

	out := cmd.OutOrStdout()
	if payload.SnapshotID != "" {
		fmt.Fprintf(out, "Base Snapshot:  %s\n", payload.SnapshotID)
	}
	if len(sbs) == 1 {
		printSandboxDetail(out, sbs[0])
		return nil
	}
	renderSandboxListTable(out, items)
	return nil
}

func validateForkCommon(sourceID, fromSnapshot, prefix, label string) error {
	if sourceID == "" && fromSnapshot == "" {
		return errors.New("either <source-sandbox-id> or --from-snapshot is required")
	}
	if sourceID != "" {
		if err := validateSandboxID(sourceID); err != nil {
			return err
		}
	}
	if fromSnapshot != "" {
		if err := validateSnapshotID(fromSnapshot, "--from-snapshot"); err != nil {
			return err
		}
	}
	if len(prefix) > maxForkPrefixBytes {
		return fmt.Errorf("--prefix cannot exceed %d bytes, got %d bytes", maxForkPrefixBytes, len(prefix))
	}
	if strings.ContainsRune(prefix, '\x00') || strings.ContainsRune(prefix, '/') {
		return errors.New("--prefix cannot contain NUL or '/' characters")
	}
	return validateOptionalLabel(label)
}

func newSandboxForkCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		asTarget     string
		count        uint32
		prefix       string
		fromSnapshot string
		label        string
		netFlags     sandboxNetworkFlags
	)

	cmd := &cobra.Command{
		Use:   "fork [<source-sandbox-id>]",
		Short: "Fork one or more CoW child sandboxes from a running sandbox or ready snapshot",
		Args:  cobra.RangeArgs(0, 1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var sourceID string
			if len(args) == 1 {
				sourceID = args[0]
			}
			if err := validateForkCommon(sourceID, fromSnapshot, prefix, label); err != nil {
				return usageExitErr(err, false)
			}

			flags := cmd.Flags()
			hasAs := strings.TrimSpace(asTarget) != "" || flags.Changed("as")
			hasCount := count > 0 || flags.Changed("count")
			if hasAs && (hasCount || flags.Changed("prefix")) {
				return usageExitErr(errors.New("cannot combine --as with --count or --prefix"), false)
			}
			if !hasAs && !hasCount {
				return usageExitErr(errors.New("either --as <target-id> or --count <N> is required"), true)
			}

			var targets []string
			if hasAs {
				if err := validateSandboxID(asTarget); err != nil {
					return usageExitErr(fmt.Errorf("invalid --as: %w", err), false)
				}
				targets = []string{asTarget}
			} else if count == 0 || count > maxForkCount {
				return usageExitErr(fmt.Errorf("invalid --count %d: must be in [1, %d]", count, maxForkCount), false)
			}
			networkMode, egressPolicy, err := netFlags.build(flags, true)
			if err != nil {
				return usageExitErr(err, false)
			}

			return executeForkSandbox(rt, rootOpts, cmd, &computev1.ForkSandboxRequest{
				SourceSandboxId:  sourceID,
				Count:            count,
				Prefix:           prefix,
				TargetSandboxIds: targets,
				FromSnapshotId:   fromSnapshot,
				Label:            label,
				NetworkMode:      networkMode,
				EgressPolicy:     egressPolicy,
			})
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&asTarget, "as", "", "Target sandbox ID for a single fork")
	flags.Uint32Var(&count, "count", 0, "Number of forked sandboxes to create (1-32)")
	flags.StringVar(&prefix, "prefix", "", "Prefix for generated forked sandbox IDs")
	flags.StringVar(&fromSnapshot, "from-snapshot", "", "Existing ready snapshot ID to fork from")
	flags.StringVar(&label, "label", "", "Optional label for the fork base snapshot")
	netFlags.bindFlags(flags, "")
	return cmd
}

func newSandboxForkManyCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		count        uint32
		prefix       string
		targets      []string
		fromSnapshot string
		label        string
		netFlags     sandboxNetworkFlags
	)

	cmd := &cobra.Command{
		Use:   "fork-many [<source-sandbox-id>]",
		Short: "Batch-fork multiple CoW child sandboxes from a running sandbox or ready snapshot",
		Args:  cobra.RangeArgs(0, 1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var sourceID string
			if len(args) == 1 {
				sourceID = args[0]
			}
			if err := validateForkCommon(sourceID, fromSnapshot, prefix, label); err != nil {
				return usageExitErr(err, false)
			}

			if len(targets) == 0 && count == 0 {
				return usageExitErr(errors.New("either --count <N> or --targets <id1,id2,...> is required"), true)
			}
			if count > maxForkCount {
				return usageExitErr(fmt.Errorf("invalid --count %d: must not exceed %d", count, maxForkCount), false)
			}
			if len(targets) > maxForkCount {
				return usageExitErr(fmt.Errorf("invalid --targets: cannot exceed %d target IDs", maxForkCount), false)
			}

			seen := make(map[string]struct{}, len(targets))
			for _, id := range targets {
				if err := validateSandboxID(id); err != nil {
					return usageExitErr(fmt.Errorf("invalid target sandbox ID %q: %w", id, err), false)
				}
				if _, dup := seen[id]; dup {
					return usageExitErr(fmt.Errorf("duplicate target sandbox ID %q in --targets", id), false)
				}
				seen[id] = struct{}{}
			}
			if len(targets) > 0 && count > 0 && count != uint32(len(targets)) {
				return usageExitErr(fmt.Errorf("--count (%d) must match --targets length (%d)", count, len(targets)), false)
			}
			networkMode, egressPolicy, err := netFlags.build(cmd.Flags(), true)
			if err != nil {
				return usageExitErr(err, false)
			}

			return executeForkSandbox(rt, rootOpts, cmd, &computev1.ForkSandboxRequest{
				SourceSandboxId:  sourceID,
				Count:            count,
				Prefix:           prefix,
				TargetSandboxIds: targets,
				FromSnapshotId:   fromSnapshot,
				Label:            label,
				NetworkMode:      networkMode,
				EgressPolicy:     egressPolicy,
			})
		},
	}

	flags := cmd.Flags()
	flags.Uint32Var(&count, "count", 0, "Number of forked sandboxes to create (1-32)")
	flags.StringVar(&prefix, "prefix", "", "Prefix for generated forked sandbox IDs")
	flags.StringSliceVar(&targets, "targets", nil, "Comma-separated or repeatable explicit target sandbox IDs")
	flags.StringVar(&fromSnapshot, "from-snapshot", "", "Existing ready snapshot ID to fork from")
	flags.StringVar(&label, "label", "", "Optional label for the fork base snapshot")
	netFlags.bindFlags(flags, "")
	return cmd
}

func newSandboxRewindCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		snapshotID      string
		workspaceCommit string
		mode            string
		allowVMRestart  bool
	)

	cmd := &cobra.Command{
		Use:   "rewind <sandbox-id>",
		Short: "Rewind a running sandbox online at the workspace layer or via full VM snapshot restore",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			if snapshotID == "" && workspaceCommit == "" {
				return usageExitErr(errors.New("either --snapshot or --workspace-commit is required"), true)
			}
			if snapshotID != "" {
				if err := validateSnapshotID(snapshotID, "--snapshot"); err != nil {
					return usageExitErr(err, false)
				}
			}
			if workspaceCommit != "" {
				parsedCommit, err := parseCommitID(workspaceCommit, "--workspace-commit")
				if err != nil {
					return usageExitErr(err, false)
				}
				workspaceCommit = parsedCommit
			}
			normMode, err := parseRewindModeFlag(mode)
			if err != nil {
				return usageExitErr(err, false)
			}
			if normMode == "vm" && snapshotID == "" {
				return usageExitErr(errors.New("--mode vm requires --snapshot"), false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			resp, rpcErr := client.RewindSandbox(context.Background(), connect.NewRequest(&computev1.RewindSandboxRequest{
				SandboxId:               sandboxID,
				TargetSnapshotId:        snapshotID,
				TargetWorkspaceCommitId: workspaceCommit,
				Mode:                    normMode,
				AllowVmRestart:          allowVMRestart,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "rewind sandbox failed", sandboxID)
			}

			var sbPtr *sandboxJSON
			if resp.Msg.GetSandbox() != nil {
				sj := toSandboxJSON(resp.Msg.GetSandbox())
				sbPtr = &sj
			}
			payload := sandboxRewindJSON{
				ModeUsed:    resp.Msg.GetModeUsed(),
				VMRestarted: resp.Msg.GetVmRestarted(),
				Sandbox:     sbPtr,
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), payload); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "Mode Used:      %s\n", payload.ModeUsed)
			fmt.Fprintf(out, "VM Restarted:   %t\n", payload.VMRestarted)
			if resp.Msg.GetSandbox() != nil {
				printSandboxDetail(out, resp.Msg.GetSandbox())
			}
			return nil
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&snapshotID, "snapshot", "", "Target snapshot ID to rewind to")
	flags.StringVar(&workspaceCommit, "workspace-commit", "", "Target workspace commit UUID to rewind to")
	flags.StringVar(&mode, "mode", "auto", "Rewind mode: auto, fs, or vm")
	flags.BoolVar(&allowVMRestart, "allow-vm-restart", false, "Allow VM restart when online fs rewind hits open-file conflicts")
	return cmd
}

func renderSandboxMergeHuman(w io.Writer, res *sandboxMergeJSON) {
	switch {
	case res.DryRun:
		fmt.Fprintln(w, "[Dry Run] Merge check passed with no unresolved conflicts; target sandbox was not modified")
	case res.UpToDate:
		fmt.Fprintln(w, "Already up to date")
	case res.FastForward:
		fmt.Fprintln(w, "Fast-forward merge completed")
	default:
		fmt.Fprintln(w, "Merged successfully")
	}
	fmt.Fprintf(w, "Source Sandbox: %s\n", res.SourceSandboxID)
	fmt.Fprintf(w, "Target Sandbox: %s\n", res.TargetSandboxID)
	if res.BaseCommitID != "" {
		fmt.Fprintf(w, "Base Commit:    %s\n", res.BaseCommitID)
	}
	if res.TargetCommitID != "" {
		fmt.Fprintf(w, "Target Commit:  %s\n", res.TargetCommitID)
	}
	if res.SourceCommitID != "" {
		fmt.Fprintf(w, "Source Commit:  %s\n", res.SourceCommitID)
	}
	if res.CommitID != "" {
		fmt.Fprintf(w, "Commit ID:      %s\n", res.CommitID)
	}
	fmt.Fprintf(w, "Summary:        +%d ~%d -%d (conflicts: %d)\n", res.Added, res.Modified, res.Deleted, res.Conflicts)
	fmt.Fprintf(w, "Stripped Priv:  %d (strip_priv_bits=%t)\n", res.StrippedCount, res.StripPrivBits)
	fmt.Fprintf(w, "Target Rebound: %t\n", res.TargetRebound)
}

func newSandboxMergeCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		intoSandbox   string
		stripPrivBits bool
		strategyRaw   string
		resolveRaw    []string
		dryRun        bool
		autoSeal      bool
		message       string
	)

	cmd := &cobra.Command{
		Use:   "merge <source-sandbox> --into <target-sandbox>",
		Short: "Merge workspace changes from a source sandbox branch into a target sandbox branch",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sourceSandbox := args[0]
			if err := validateSandboxID(sourceSandbox); err != nil {
				return usageExitErr(err, false)
			}
			if strings.TrimSpace(intoSandbox) == "" {
				return usageExitErr(errors.New("--into is required"), true)
			}
			if err := validateSandboxID(intoSandbox); err != nil {
				return usageExitErr(fmt.Errorf("invalid --into: %w", err), false)
			}
			if sourceSandbox == intoSandbox {
				return usageExitErr(errors.New("source sandbox and target sandbox must be different"), false)
			}
			strategy, err := parseSandboxMergeStrategy(strategyRaw)
			if err != nil {
				return usageExitErr(err, false)
			}
			var resolveMap map[string]string
			if len(resolveRaw) > 0 {
				resolveMap = make(map[string]string, len(resolveRaw))
				for _, item := range resolveRaw {
					pathKey, side, pErr := parseSandboxResolveRule(item)
					if pErr != nil {
						return usageExitErr(pErr, false)
					}
					resolveMap[pathKey] = side
					if len(resolveMap) > maxMergeResolvePairs {
						return usageExitErr(fmt.Errorf("--resolve rule count cannot exceed %d", maxMergeResolvePairs), false)
					}
				}
			}
			if msgErr := validateCommitMessage(message); msgErr != nil {
				return usageExitErr(msgErr, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			stripVal := stripPrivBits
			resp, rpcErr := client.MergeSandbox(context.Background(), connect.NewRequest(&computev1.MergeSandboxRequest{
				SourceSandboxId: sourceSandbox,
				TargetSandboxId: intoSandbox,
				StripPrivBits:   &stripVal,
				Strategy:        strategy,
				Resolve:         resolveMap,
				DryRun:          dryRun,
				AutoSeal:        autoSeal,
				Message:         message,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "merge sandbox failed", intoSandbox)
			}

			msg := resp.Msg
			payload := sandboxMergeJSON{
				SourceSandboxID: sourceSandbox,
				TargetSandboxID: intoSandbox,
				DryRun:          dryRun,
				StripPrivBits:   stripPrivBits,
				AutoSeal:        autoSeal,
				BaseCommitID:    msg.GetBaseCommitId(),
				TargetCommitID:  msg.GetTargetCommitId(),
				SourceCommitID:  msg.GetSourceCommitId(),
				CommitID:        msg.GetCommitId(),
				FastForward:     msg.GetFastForward(),
				UpToDate:        msg.GetUpToDate(),
				StrippedCount:   msg.GetStrippedCount(),
				Added:           msg.GetAdded(),
				Modified:        msg.GetModified(),
				Deleted:         msg.GetDeleted(),
				Conflicts:       msg.GetConflicts(),
				TargetRebound:   msg.GetTargetRebound(),
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), payload); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			renderSandboxMergeHuman(cmd.OutOrStdout(), &payload)
			return nil
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&intoSandbox, "into", "", "Required target sandbox ID to merge into")
	flags.BoolVar(&stripPrivBits, "strip-priv-bits", true, "Strip SUID/SGID mode bits and security.capability xattrs from merged entries")
	flags.StringVar(&strategyRaw, "strategy", "fail", "Global conflict resolution strategy: fail, ours, or theirs")
	flags.StringArrayVar(&resolveRaw, "resolve", nil, "Per-path conflict strategy override as <path>=fail|ours|theirs")
	flags.BoolVar(&dryRun, "dry-run", false, "Run conflict checks without modifying the target sandbox")
	flags.BoolVar(&autoSeal, "auto-seal", false, "Automatically seal dirty working layers before merging")
	flags.StringVarP(&message, "message", "m", "", "Optional merge commit message")
	return cmd
}

func newSandboxHibernateCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "hibernate <sandbox-id>",
		Short: "Capture a hibernate snapshot and stop the live VM while keeping sandbox identity",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			resp, rpcErr := client.HibernateSandbox(context.Background(), connect.NewRequest(&computev1.HibernateSandboxRequest{
				SandboxId: sandboxID,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "hibernate sandbox failed", sandboxID)
			}

			var sbPtr *sandboxJSON
			if resp.Msg.GetSandbox() != nil {
				sj := toSandboxJSON(resp.Msg.GetSandbox())
				sbPtr = &sj
			}
			var snapPtr *snapshotJSON
			if resp.Msg.GetSnapshot() != nil {
				sn := toSnapshotJSON(resp.Msg.GetSnapshot())
				snapPtr = &sn
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), sandboxHibernateJSON{
					Sandbox:  sbPtr,
					Snapshot: snapPtr,
				}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			out := cmd.OutOrStdout()
			if resp.Msg.GetSandbox() != nil {
				printSandboxDetail(out, resp.Msg.GetSandbox())
			}
			if resp.Msg.GetSnapshot() != nil {
				fmt.Fprintln(out)
				printSnapshotDetail(out, resp.Msg.GetSnapshot())
			}
			return nil
		},
	}
}

func newSandboxWakeCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "wake <sandbox-id>",
		Short: "Restore a hibernated sandbox from its hibernate snapshot back to running state",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			resp, rpcErr := client.WakeSandbox(context.Background(), connect.NewRequest(&computev1.WakeSandboxRequest{
				SandboxId: sandboxID,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "wake sandbox failed", sandboxID)
			}
			sb := resp.Msg.GetSandbox()
			if sb == nil {
				return runtimeExitErr(errors.New("server returned empty sandbox metadata"))
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), toSandboxJSON(sb)); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			printSandboxDetail(cmd.OutOrStdout(), sb)
			return nil
		},
	}
}
