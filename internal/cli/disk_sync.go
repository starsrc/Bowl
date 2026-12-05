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
	"go.opentelemetry.io/otel/attribute"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/rpc"
)

const defaultDiskSyncTimeout = 15 * time.Minute

type diskSyncErrorPolicy struct {
	diskID              string
	opLabel             string
	defaultOp           string
	notFoundMsg         string
	alreadyExistsMsg    string
	conflictJSONBuilder func(report *syncConflictReportJSON) any
}

type syncBranchConflictJSON struct {
	Branch         string `json:"branch"`
	Kind           string `json:"kind"`
	BaseCommitID   string `json:"base_commit_id,omitempty"`
	LocalCommitID  string `json:"local_commit_id,omitempty"`
	RemoteCommitID string `json:"remote_commit_id,omitempty"`
}

type syncConflictReportJSON struct {
	Conflicts []syncBranchConflictJSON `json:"conflicts"`
}

type resurrectedBranchJSON struct {
	Branch              string `json:"branch"`
	CommitID            string `json:"commit_id"`
	Direction           string `json:"direction"`
	AncestorCloneRescue bool   `json:"ancestor_clone_rescue"`
}

type syncSummaryJSON struct {
	CommitsPulled       uint64                  `json:"commits_pulled"`
	CommitsPushed       uint64                  `json:"commits_pushed"`
	CommitsReplaced     uint64                  `json:"commits_replaced"`
	CommitsPrunedLocal  uint64                  `json:"commits_pruned_local"`
	LocalPacksDeleted   uint64                  `json:"local_packs_deleted"`
	ManifestETag        string                  `json:"manifest_etag,omitempty"`
	ResurrectedBranches []resurrectedBranchJSON `json:"resurrected_branches"`
}

type diskAttachJSON struct {
	DiskID         string                  `json:"disk_id"`
	Disk           *diskJSON               `json:"disk,omitempty"`
	InitialSync    *syncSummaryJSON        `json:"initial_sync,omitempty"`
	ConflictReport *syncConflictReportJSON `json:"conflict_report,omitempty"`
}

type diskSyncJSON struct {
	DiskID              string                  `json:"disk_id"`
	CommitsPulled       uint64                  `json:"commits_pulled"`
	CommitsPushed       uint64                  `json:"commits_pushed"`
	CommitsReplaced     uint64                  `json:"commits_replaced"`
	CommitsPrunedLocal  uint64                  `json:"commits_pruned_local"`
	LocalPacksDeleted   uint64                  `json:"local_packs_deleted"`
	ManifestETag        string                  `json:"manifest_etag,omitempty"`
	ResurrectedBranches []resurrectedBranchJSON `json:"resurrected_branches"`
	ConflictReport      *syncConflictReportJSON `json:"conflict_report,omitempty"`
}

type diskGCJSON struct {
	DiskID               string                  `json:"disk_id"`
	Mode                 string                  `json:"mode,omitempty"`
	CommitsPruned        uint64                  `json:"commits_pruned"`
	LocalPacksReaped     uint64                  `json:"local_packs_reaped"`
	LocalBytesReclaimed  uint64                  `json:"local_bytes_reclaimed"`
	RemoteObjectsDeleted uint64                  `json:"remote_objects_deleted"`
	OrphansDeleted       uint64                  `json:"orphans_deleted"`
	ManifestETag         string                  `json:"manifest_etag,omitempty"`
	PreGCSync            *syncSummaryJSON        `json:"pre_gc_sync,omitempty"`
	ConflictReport       *syncConflictReportJSON `json:"conflict_report,omitempty"`
}

func gcModeLabel(mode storagev1.GCMode) string {
	switch mode {
	case storagev1.GCMode_GC_MODE_LOCAL_FULL:
		return "local_full"
	case storagev1.GCMode_GC_MODE_LOCAL_WORK_ONLY:
		return "local_work_only"
	case storagev1.GCMode_GC_MODE_GLOBAL_S3:
		return "global_s3"
	default:
		return "unspecified"
	}
}

func resolveSyncConflictPolicy(preferLocal, preferRemote bool) (storagev1.SyncConflictPolicy, error) {
	if preferLocal && preferRemote {
		return storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_UNSPECIFIED, errors.New("--prefer-local and --prefer-remote cannot be used together")
	}
	if preferLocal {
		return storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_LOCAL, nil
	}
	if preferRemote {
		return storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_REMOTE, nil
	}
	return storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_DEFAULT, nil
}

func validatePositiveTimeout(d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("invalid --timeout %s: must be positive", d)
	}
	return nil
}

func syncConflictKindLabel(kind storagev1.SyncConflictKind) string {
	switch kind {
	case storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIVERGED:
		return "diverged"
	case storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIRTY_WORK_LAYER:
		return "dirty_work_layer"
	default:
		return "unspecified"
	}
}

func resurrectDirectionLabel(dir storagev1.ResurrectDirection) string {
	switch dir {
	case storagev1.ResurrectDirection_RESURRECT_DIRECTION_LOCAL_TO_REMOTE:
		return "local_to_remote"
	case storagev1.ResurrectDirection_RESURRECT_DIRECTION_REMOTE_TO_LOCAL:
		return "remote_to_local"
	default:
		return "unspecified"
	}
}

func extractSyncConflictReport(connectErr *connect.Error) *storagev1.SyncConflictReport {
	if connectErr == nil {
		return nil
	}
	for _, detail := range connectErr.Details() {
		msg, err := detail.Value()
		if err != nil {
			continue
		}
		if report, ok := msg.(*storagev1.SyncConflictReport); ok {
			return report
		}
	}
	return nil
}

func toSyncConflictReportJSON(report *storagev1.SyncConflictReport) *syncConflictReportJSON {
	if report == nil {
		return &syncConflictReportJSON{Conflicts: []syncBranchConflictJSON{}}
	}
	items := make([]syncBranchConflictJSON, 0, len(report.GetConflicts()))
	for _, c := range report.GetConflicts() {
		items = append(items, syncBranchConflictJSON{
			Branch:         c.GetBranch(),
			Kind:           syncConflictKindLabel(c.GetKind()),
			BaseCommitID:   c.GetBaseCommitId(),
			LocalCommitID:  c.GetLocalCommitId(),
			RemoteCommitID: c.GetRemoteCommitId(),
		})
	}
	return &syncConflictReportJSON{Conflicts: items}
}

func toSyncSummaryJSON(resp *storagev1.SyncDiskResponse) *syncSummaryJSON {
	if resp == nil {
		return nil
	}
	resurrected := make([]resurrectedBranchJSON, 0, len(resp.GetResurrectedBranches()))
	for _, rb := range resp.GetResurrectedBranches() {
		resurrected = append(resurrected, resurrectedBranchJSON{
			Branch:              rb.GetBranch(),
			CommitID:            rb.GetCommitId(),
			Direction:           resurrectDirectionLabel(rb.GetDirection()),
			AncestorCloneRescue: rb.GetAncestorCloneRescue(),
		})
	}
	return &syncSummaryJSON{
		CommitsPulled:       resp.GetCommitsPulled(),
		CommitsPushed:       resp.GetCommitsPushed(),
		CommitsReplaced:     resp.GetCommitsReplaced(),
		CommitsPrunedLocal:  resp.GetCommitsPrunedLocal(),
		LocalPacksDeleted:   resp.GetLocalPacksDeleted(),
		ManifestETag:        resp.GetManifestEtag(),
		ResurrectedBranches: resurrected,
	}
}

func formatOptionalCommitCell(id string) string {
	if id == "" {
		return "-"
	}
	return id
}

func renderSyncSummaryHuman(w io.Writer, summary *syncSummaryJSON) {
	if summary == nil {
		return
	}
	fmt.Fprintf(w, "Commits Pulled:       %d\n", summary.CommitsPulled)
	fmt.Fprintf(w, "Commits Pushed:       %d\n", summary.CommitsPushed)
	fmt.Fprintf(w, "Commits Replaced:     %d\n", summary.CommitsReplaced)
	fmt.Fprintf(w, "Commits Pruned Local: %d\n", summary.CommitsPrunedLocal)
	fmt.Fprintf(w, "Local Packs Deleted:  %d\n", summary.LocalPacksDeleted)
	if summary.ManifestETag != "" {
		fmt.Fprintf(w, "Manifest ETag:        %s\n", summary.ManifestETag)
	}
	if len(summary.ResurrectedBranches) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "Resurrected Branches:")
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "BRANCH\tCOMMIT ID\tDIRECTION\tANCESTOR CLONE RESCUE")
		for _, rb := range summary.ResurrectedBranches {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%t\n",
				rb.Branch,
				formatOptionalCommitCell(rb.CommitID),
				rb.Direction,
				rb.AncestorCloneRescue,
			)
		}
		_ = tw.Flush()
	}
}

func renderSyncConflictHuman(w io.Writer, diskID, opLabel string, report *syncConflictReportJSON) {
	if opLabel == "" {
		opLabel = "sync"
	}
	fmt.Fprintf(w, "Error: %s aborted with ECONFLICT: %d conflicted branch(es) detected\n", opLabel, len(report.Conflicts))
	if len(report.Conflicts) > 0 {
		fmt.Fprintln(w)
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "BRANCH\tKIND\tBASE COMMIT\tLOCAL COMMIT\tREMOTE COMMIT")
		for _, c := range report.Conflicts {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n",
				c.Branch,
				c.Kind,
				formatOptionalCommitCell(c.BaseCommitID),
				formatOptionalCommitCell(c.LocalCommitID),
				formatOptionalCommitCell(c.RemoteCommitID),
			)
		}
		_ = tw.Flush()
	}

	var dirtyBranches []string
	var hasDiverged bool
	for _, c := range report.Conflicts {
		switch c.Kind {
		case "dirty_work_layer":
			dirtyBranches = append(dirtyBranches, c.Branch)
		case "diverged":
			hasDiverged = true
		}
	}

	fmt.Fprintln(w, "\nResolution steps:")
	for _, branch := range dirtyBranches {
		fmt.Fprintf(w, "  - Commit uncommitted work on branch %q with `bowl commit create -d %s --branch %s -m \"...\"` (or discard uncommitted work) before re-syncing.\n", branch, diskID, branch)
	}
	if hasDiverged {
		fmt.Fprintf(w, "  - Resolve diverged branch conflicts with `bowl disk sync %s --prefer-local` or `bowl disk sync %s --prefer-remote`.\n", diskID, diskID)
	}
	if len(dirtyBranches) == 0 && !hasDiverged {
		fmt.Fprintf(w, "  - Commit uncommitted changes with `bowl commit create -d %s --branch <branch> -m \"...\"` (or discard uncommitted work) before re-syncing.\n", diskID)
		fmt.Fprintf(w, "  - Or resolve diverged branches with `bowl disk sync %s --prefer-local` or `bowl disk sync %s --prefer-remote`.\n", diskID, diskID)
	}
}

func mapDiskSyncRPCError(err error, policy diskSyncErrorPolicy) *diskCLIError {
	connectErr, isConnect := errors.AsType[*connect.Error](err)
	reason := rpc.ExtractErrorInfo(err).GetReason()

	if isConnect && connectErr.Code() == connect.CodeAborted && reason == "ECONFLICT" && policy.conflictJSONBuilder != nil {
		reportJSON := toSyncConflictReportJSON(extractSyncConflictReport(connectErr))
		return &diskCLIError{
			exitCode:    1,
			cause:       err,
			jsonPayload: policy.conflictJSONBuilder(reportJSON),
			renderStderr: func(w io.Writer) {
				renderSyncConflictHuman(w, policy.diskID, policy.opLabel, reportJSON)
			},
		}
	}

	switch reason {
	case "ESYNCUNCONFIGURED":
		return &diskCLIError{
			exitCode: 1,
			msg:      fmt.Sprintf("S3 sync is not configured on the storage server (configure STORAGE_S3_* environment variables): %v", err),
			cause:    err,
		}
	case "ENOTSYNCBOUND":
		return &diskCLIError{
			exitCode: 1,
			msg:      fmt.Sprintf("disk %s is not bound to S3 sync; run `bowl disk bind-sync %s` first: %v", policy.diskID, policy.diskID, err),
			cause:    err,
		}
	case "EGCLOCKED":
		return &diskCLIError{
			exitCode: 1,
			msg:      fmt.Sprintf("another node holds the S3 global GC lock for disk %s; retry later: %v", policy.diskID, err),
			cause:    err,
		}
	case "EGCTIMEOUT":
		return &diskCLIError{
			exitCode: 1,
			msg:      fmt.Sprintf("global GC lock hold deadline exceeded for disk %s; safe to retry: %v", policy.diskID, err),
			cause:    err,
		}
	case "EBUSY":
		return &diskCLIError{
			exitCode: 1,
			msg:      fmt.Sprintf("disk %s is currently mounted or another sync/GC operation is in progress; unmount or wait for the active operation to complete and retry: %v", policy.diskID, err),
			cause:    err,
		}
	}

	if isConnect {
		switch connectErr.Code() {
		case connect.CodeDeadlineExceeded:
			return &diskCLIError{
				exitCode: 1,
				msg:      fmt.Sprintf("%s timed out; safe to retry with a larger --timeout: %v", policy.defaultOp, err),
				cause:    err,
			}
		case connect.CodeNotFound:
			if policy.notFoundMsg != "" {
				return &diskCLIError{
					exitCode: 1,
					msg:      policy.notFoundMsg,
					cause:    err,
				}
			}
		case connect.CodeAlreadyExists:
			if policy.alreadyExistsMsg != "" {
				return &diskCLIError{
					exitCode: 1,
					msg:      policy.alreadyExistsMsg,
					cause:    err,
				}
			}
		}
	}

	if errors.Is(err, context.DeadlineExceeded) {
		return &diskCLIError{
			exitCode: 1,
			msg:      fmt.Sprintf("%s timed out; safe to retry with a larger --timeout: %v", policy.defaultOp, err),
			cause:    err,
		}
	}

	return mapDiskRPCError(err, diskRPCErrorPolicy{
		diskID:          policy.diskID,
		defaultOp:       policy.defaultOp,
		checkInvalidArg: true,
	})
}

var diskBindSyncSpec = diskSubcommandSpec{
	use:       "bind-sync <disk-id>",
	short:     "Bind or unbind a virtual disk for remote S3 sync",
	args:      cobra.ExactArgs(1),
	uuidLabel: "disk-id",
	spanName:  "cli.disk.bind_sync",
	timeout:   defaultDiskSyncTimeout,
	buildAdapter: func(cmd *cobra.Command) diskRequestAdapter {
		a := &diskBindSyncAdapter{}
		flags := cmd.Flags()
		flags.BoolVar(&a.unbind, "unbind", false, "Unbind the disk from S3 sync and clear local sync state")
		flags.BoolVarP(&a.yes, "yes", "y", false, "Skip interactive confirmation prompt when using --unbind")
		flags.DurationVar(&a.timeout, "timeout", defaultDiskSyncTimeout, "RPC timeout duration")
		return a
	},
}

type diskBindSyncAdapter struct {
	diskID  string
	unbind  bool
	yes     bool
	timeout time.Duration
}

func (a *diskBindSyncAdapter) finalize(_ *cobra.Command, diskID string, _ []string) (bool, error) {
	a.diskID = diskID
	if err := validatePositiveTimeout(a.timeout); err != nil {
		return false, err
	}
	return false, nil
}

func (a *diskBindSyncAdapter) rpcTimeout() time.Duration {
	return a.timeout
}

func (a *diskBindSyncAdapter) spanAttrs() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("bowl.disk_id", a.diskID),
		attribute.Bool("bowl.sync_bound", !a.unbind),
	}
}

func (a *diskBindSyncAdapter) preRPC(rt *cliRuntime, stderr io.Writer) *diskCLIError {
	if a.unbind && !a.yes {
		prompt := fmt.Sprintf("Unbind virtual disk %s from S3 sync? Local meta:sync_state will be cleared while remote S3 objects remain untouched [y/N]: ", a.diskID)
		return confirmInteractive(rt.diskStdin, stderr, prompt)
	}
	return nil
}

func (a *diskBindSyncAdapter) invoke(ctx context.Context, client storagev1connect.StorageServiceClient) (diskOutcome, *diskCLIError) {
	resp, err := client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       a.diskID,
		Bound:        !a.unbind,
		AttachRemote: false,
	}))
	if err != nil {
		defaultOp := "bind disk sync failed"
		if a.unbind {
			defaultOp = "unbind disk sync failed"
		}
		return diskOutcome{}, mapDiskSyncRPCError(err, diskSyncErrorPolicy{
			diskID:    a.diskID,
			defaultOp: defaultOp,
		})
	}
	disk, cliErr := requireNonNilDisk(resp.Msg.GetDisk())
	if cliErr != nil {
		return diskOutcome{}, cliErr
	}
	return diskOutcome{disk: disk}, nil
}

var diskAttachSpec = diskSubcommandSpec{
	use:       "attach <disk-id>",
	short:     "Attach a remote virtual disk from S3 sync storage",
	args:      cobra.ExactArgs(1),
	uuidLabel: "disk-id",
	spanName:  "cli.disk.attach",
	timeout:   defaultDiskSyncTimeout,
	buildAdapter: func(cmd *cobra.Command) diskRequestAdapter {
		a := &diskAttachAdapter{}
		flags := cmd.Flags()
		flags.StringVar(&a.sizeRaw, "size", "", "Required local capacity quota limit such as 10GiB")
		flags.StringVar(&a.nameRaw, "name", "", "Optional local virtual disk name up to 255 bytes")
		flags.DurationVar(&a.timeout, "timeout", defaultDiskSyncTimeout, "RPC timeout duration")
		return a
	},
}

type diskAttachAdapter struct {
	diskID   string
	sizeRaw  string
	nameRaw  string
	namePtr  *string
	maxBytes uint64
	timeout  time.Duration
}

func (a *diskAttachAdapter) finalize(cmd *cobra.Command, diskID string, _ []string) (bool, error) {
	a.diskID = diskID
	flags := cmd.Flags()
	if !flags.Changed("size") || strings.TrimSpace(a.sizeRaw) == "" {
		return true, errors.New("--size is required")
	}
	maxBytes, err := ParseSize(a.sizeRaw)
	if err != nil {
		return false, fmt.Errorf("invalid --size: %w", err)
	}
	a.maxBytes = maxBytes
	if flags.Changed("name") {
		if err := validateDiskName(a.nameRaw); err != nil {
			return false, err
		}
		nameCopy := a.nameRaw
		a.namePtr = &nameCopy
	}
	if err := validatePositiveTimeout(a.timeout); err != nil {
		return false, err
	}
	return false, nil
}

func (a *diskAttachAdapter) rpcTimeout() time.Duration {
	return a.timeout
}

func (a *diskAttachAdapter) spanAttrs() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("bowl.disk_id", a.diskID),
	}
}

func (a *diskAttachAdapter) preRPC(_ *cliRuntime, _ io.Writer) *diskCLIError {
	return nil
}

func (a *diskAttachAdapter) invoke(ctx context.Context, client storagev1connect.StorageServiceClient) (diskOutcome, *diskCLIError) {
	resp, err := client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       a.diskID,
		Bound:        true,
		AttachRemote: true,
		Name:         a.namePtr,
		MaxBytes:     &a.maxBytes,
	}))
	if err != nil {
		return diskOutcome{}, mapDiskSyncRPCError(err, diskSyncErrorPolicy{
			diskID:           a.diskID,
			opLabel:          "attach",
			defaultOp:        "attach remote disk failed",
			notFoundMsg:      fmt.Sprintf("remote disk manifest not found in S3 for disk %s: %v", a.diskID, err),
			alreadyExistsMsg: fmt.Sprintf("disk %s already exists locally; use `bowl disk sync %s` to synchronize an existing disk: %v", a.diskID, a.diskID, err),
			conflictJSONBuilder: func(report *syncConflictReportJSON) any {
				return diskAttachJSON{
					DiskID:         a.diskID,
					ConflictReport: report,
				}
			},
		})
	}
	disk, cliErr := requireNonNilDisk(resp.Msg.GetDisk())
	if cliErr != nil {
		return diskOutcome{}, cliErr
	}
	dj := toDiskJSON(disk)
	initialSync := toSyncSummaryJSON(resp.Msg.GetInitialSync())
	return diskOutcome{
		disk: disk,
		jsonPayload: diskAttachJSON{
			DiskID:      disk.GetDiskId(),
			Disk:        &dj,
			InitialSync: initialSync,
		},
		renderHuman: func(w io.Writer) {
			printDiskDetail(w, disk)
			if initialSync != nil {
				fmt.Fprintln(w)
				fmt.Fprintln(w, "Initial Sync:")
				renderSyncSummaryHuman(w, initialSync)
			}
		},
	}, nil
}

var diskSyncSpec = diskSubcommandSpec{
	use:       "sync <disk-id>",
	short:     "Synchronize a sync-bound virtual disk with remote S3 storage",
	args:      cobra.ExactArgs(1),
	uuidLabel: "disk-id",
	spanName:  "cli.disk.sync",
	timeout:   defaultDiskSyncTimeout,
	buildAdapter: func(cmd *cobra.Command) diskRequestAdapter {
		a := &diskSyncAdapter{}
		flags := cmd.Flags()
		flags.BoolVar(&a.preferLocal, "prefer-local", false, "Resolve diverged branch conflicts in favor of local commits")
		flags.BoolVar(&a.preferRemote, "prefer-remote", false, "Resolve diverged branch conflicts in favor of remote commits")
		flags.DurationVar(&a.timeout, "timeout", defaultDiskSyncTimeout, "RPC timeout duration")
		return a
	},
}

type diskSyncAdapter struct {
	diskID         string
	preferLocal    bool
	preferRemote   bool
	conflictPolicy storagev1.SyncConflictPolicy
	timeout        time.Duration
}

func (a *diskSyncAdapter) finalize(_ *cobra.Command, diskID string, _ []string) (bool, error) {
	a.diskID = diskID
	policy, err := resolveSyncConflictPolicy(a.preferLocal, a.preferRemote)
	if err != nil {
		return false, err
	}
	a.conflictPolicy = policy
	if err := validatePositiveTimeout(a.timeout); err != nil {
		return false, err
	}
	return false, nil
}

func (a *diskSyncAdapter) rpcTimeout() time.Duration {
	return a.timeout
}

func (a *diskSyncAdapter) spanAttrs() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("bowl.disk_id", a.diskID),
	}
}

func (a *diskSyncAdapter) preRPC(_ *cliRuntime, _ io.Writer) *diskCLIError {
	return nil
}

func (a *diskSyncAdapter) invoke(ctx context.Context, client storagev1connect.StorageServiceClient) (diskOutcome, *diskCLIError) {
	resp, err := client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
		DiskId:         a.diskID,
		ConflictPolicy: a.conflictPolicy,
	}))
	if err != nil {
		return diskOutcome{}, mapDiskSyncRPCError(err, diskSyncErrorPolicy{
			diskID:    a.diskID,
			opLabel:   "sync",
			defaultOp: "sync disk failed",
			conflictJSONBuilder: func(report *syncConflictReportJSON) any {
				return diskSyncJSON{
					DiskID:              a.diskID,
					ResurrectedBranches: []resurrectedBranchJSON{},
					ConflictReport:      report,
				}
			},
		})
	}
	summary := toSyncSummaryJSON(resp.Msg)
	payload := diskSyncJSON{
		DiskID:              a.diskID,
		CommitsPulled:       summary.CommitsPulled,
		CommitsPushed:       summary.CommitsPushed,
		CommitsReplaced:     summary.CommitsReplaced,
		CommitsPrunedLocal:  summary.CommitsPrunedLocal,
		LocalPacksDeleted:   summary.LocalPacksDeleted,
		ManifestETag:        summary.ManifestETag,
		ResurrectedBranches: summary.ResurrectedBranches,
	}
	return diskOutcome{
		jsonPayload: payload,
		renderHuman: func(w io.Writer) {
			fmt.Fprintf(w, "Disk ID:              %s\n", a.diskID)
			renderSyncSummaryHuman(w, summary)
		},
	}, nil
}

func renderDiskGCHuman(w io.Writer, res *diskGCJSON) {
	fmt.Fprintf(w, "Disk ID:                %s\n", res.DiskID)
	fmt.Fprintf(w, "Mode:                   %s\n", res.Mode)
	fmt.Fprintf(w, "Commits Pruned:         %d\n", res.CommitsPruned)
	fmt.Fprintf(w, "Local Packs Reaped:     %d\n", res.LocalPacksReaped)
	fmt.Fprintf(w, "Local Bytes Reclaimed:  %d (%s)\n", res.LocalBytesReclaimed, FormatSize(res.LocalBytesReclaimed))
	fmt.Fprintf(w, "Remote Objects Deleted: %d\n", res.RemoteObjectsDeleted)
	fmt.Fprintf(w, "Orphans Deleted:        %d\n", res.OrphansDeleted)
	if res.ManifestETag != "" {
		fmt.Fprintf(w, "Manifest ETag:          %s\n", res.ManifestETag)
	}
	if res.PreGCSync != nil {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "Pre-GC Sync:")
		renderSyncSummaryHuman(w, res.PreGCSync)
	}
}

var diskGCSpec = diskSubcommandSpec{
	use:       "gc <disk-id>",
	short:     "Run garbage collection on a virtual disk",
	args:      cobra.ExactArgs(1),
	uuidLabel: "disk-id",
	spanName:  "cli.disk.gc",
	timeout:   defaultDiskSyncTimeout,
	buildAdapter: func(cmd *cobra.Command) diskRequestAdapter {
		a := &diskGCAdapter{}
		flags := cmd.Flags()
		flags.BoolVar(&a.localOnly, "local-only", false, "Run local-only garbage collection without modifying remote S3 objects")
		flags.BoolVar(&a.preferLocal, "prefer-local", false, "Resolve diverged branch conflicts during pre-GC sync in favor of local commits")
		flags.BoolVar(&a.preferRemote, "prefer-remote", false, "Resolve diverged branch conflicts during pre-GC sync in favor of remote commits")
		flags.DurationVar(&a.timeout, "timeout", defaultDiskSyncTimeout, "RPC timeout duration")
		return a
	},
}

type diskGCAdapter struct {
	diskID         string
	localOnly      bool
	preferLocal    bool
	preferRemote   bool
	conflictPolicy storagev1.SyncConflictPolicy
	timeout        time.Duration
}

func (a *diskGCAdapter) finalize(_ *cobra.Command, diskID string, _ []string) (bool, error) {
	a.diskID = diskID
	policy, err := resolveSyncConflictPolicy(a.preferLocal, a.preferRemote)
	if err != nil {
		return false, err
	}
	a.conflictPolicy = policy
	if err := validatePositiveTimeout(a.timeout); err != nil {
		return false, err
	}
	return false, nil
}

func (a *diskGCAdapter) rpcTimeout() time.Duration {
	return a.timeout
}

func (a *diskGCAdapter) spanAttrs() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("bowl.disk_id", a.diskID),
		attribute.Bool("bowl.gc_local_only", a.localOnly),
	}
}

func (a *diskGCAdapter) preRPC(_ *cliRuntime, _ io.Writer) *diskCLIError {
	return nil
}

func (a *diskGCAdapter) invoke(ctx context.Context, client storagev1connect.StorageServiceClient) (diskOutcome, *diskCLIError) {
	resp, err := client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:         a.diskID,
		LocalOnly:      a.localOnly,
		ConflictPolicy: a.conflictPolicy,
	}))
	if err != nil {
		return diskOutcome{}, mapDiskSyncRPCError(err, diskSyncErrorPolicy{
			diskID:    a.diskID,
			opLabel:   "gc",
			defaultOp: "run disk gc failed",
			conflictJSONBuilder: func(report *syncConflictReportJSON) any {
				return diskGCJSON{
					DiskID:         a.diskID,
					ConflictReport: report,
				}
			},
		})
	}
	msg := resp.Msg
	payload := diskGCJSON{
		DiskID:               a.diskID,
		Mode:                 gcModeLabel(msg.GetMode()),
		CommitsPruned:        msg.GetCommitsPruned(),
		LocalPacksReaped:     msg.GetLocalPacksReaped(),
		LocalBytesReclaimed:  msg.GetLocalBytesReclaimed(),
		RemoteObjectsDeleted: msg.GetRemoteObjectsDeleted(),
		OrphansDeleted:       msg.GetOrphansDeleted(),
		ManifestETag:         msg.GetManifestEtag(),
		PreGCSync:            toSyncSummaryJSON(msg.GetPreGcSync()),
	}
	return diskOutcome{
		jsonPayload: payload,
		renderHuman: func(w io.Writer) {
			renderDiskGCHuman(w, &payload)
		},
	}, nil
}
