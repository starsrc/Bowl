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
	"github.com/starsrc/bowl/internal/diffpatch"
	"github.com/starsrc/bowl/internal/rpc"
)

const (
	diffRPCTimeout        = 60 * time.Second
	maxDiffPageTokenBytes = 4096
)

type diffResultJSON struct {
	Mode           string            `json:"mode"`
	DiskID         string            `json:"disk_id"`
	Branch         string            `json:"branch,omitempty"`
	TargetBranch   string            `json:"target_branch,omitempty"`
	SourceBranch   string            `json:"source_branch,omitempty"`
	BaseCommitID   string            `json:"base_commit_id,omitempty"`
	TargetCommitID string            `json:"target_commit_id,omitempty"`
	SourceCommitID string            `json:"source_commit_id,omitempty"`
	Summary        diffpatch.Summary `json:"summary"`
	Entries        []diffpatch.Entry `json:"entries"`
	NextPageToken  string            `json:"next_page_token"`
}

func newDiffCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return newDiskSubcommand(rt, &diffCmdSpec, rootOpts)
}

var diffCmdSpec = diskSubcommandSpec{
	use:              "diff [<target>..<source>]",
	short:            "Show differences between branches, commits, or a branch working layer",
	args:             cobra.MaximumNArgs(1),
	requireDiskScope: true,
	spanName:         "cli.diff",
	timeout:          diffRPCTimeout,
	buildAdapter: func(cmd *cobra.Command) diskRequestAdapter {
		a := &diffAdapter{}
		flags := cmd.Flags()
		flags.StringVar(&a.commitsRaw, "commits", "", "Compare two commits as <base>..<source>")
		flags.BoolVar(&a.work, "work", false, "Compare a branch working layer against its head commit")
		flags.StringVar(&a.branch, "branch", defaultBranch, "Branch name for --work diff mode")
		flags.StringVar(&a.prefix, "prefix", "", "Path prefix filter up to 4096 bytes")
		flags.BoolVar(&a.conflictsOnly, "conflicts-only", false, "Return only entries with conflicts")
		flags.BoolVarP(&a.patch, "patch", "p", false, "Render unified line diffs, symlink changes, and binary notices")
		flags.IntVar(&a.limit, "limit", 0, "Maximum number of entries per page in [1, 1000]")
		flags.StringVar(&a.pageToken, "page-token", "", "Pagination cursor token")
		return a
	},
}

type diffAdapter struct {
	diskID         string
	mode           diffpatch.Mode
	targetBranch   string
	sourceBranch   string
	commitsRaw     string
	baseCommitID   string
	sourceCommitID string
	work           bool
	branch         string
	prefix         string
	conflictsOnly  bool
	patch          bool
	limit          int
	pageSize       uint32
	pageToken      string
}

func splitRangePair(raw, label string) (left, right string, err error) {
	if strings.Count(raw, "..") != 1 {
		return "", "", fmt.Errorf("invalid %s %q: expected <left>..<right>", label, raw)
	}
	left, right, _ = strings.Cut(raw, "..")
	if left == "" || right == "" {
		return "", "", fmt.Errorf("invalid %s %q: both sides of '..' are required", label, raw)
	}
	return left, right, nil
}

func (a *diffAdapter) finalize(cmd *cobra.Command, diskID string, posArgs []string) (bool, error) {
	a.diskID = diskID
	flags := cmd.Flags()

	hasPos := len(posArgs) > 0
	hasCommits := flags.Changed("commits")
	hasWork := a.work

	modeCount := 0
	if hasPos {
		modeCount++
	}
	if hasCommits {
		modeCount++
	}
	if hasWork {
		modeCount++
	}
	if modeCount == 0 {
		return true, errors.New("specify one diff mode: <target>..<source>, --commits <base>..<source>, or --work")
	}
	if modeCount > 1 {
		return false, errors.New("cannot combine <target>..<source>, --commits, and --work")
	}
	if flags.Changed("branch") && !hasWork {
		return false, errors.New("--branch can only be used with --work")
	}

	switch {
	case hasPos:
		target, source, err := splitRangePair(posArgs[0], "branch range")
		if err != nil {
			return false, err
		}
		if err := validateBranchName(target, "target branch"); err != nil {
			return false, err
		}
		if err := validateBranchName(source, "source branch"); err != nil {
			return false, err
		}
		if target == source {
			return false, errors.New("target branch and source branch must be different")
		}
		a.mode = diffpatch.ModeBranches
		a.targetBranch = target
		a.sourceBranch = source
	case hasCommits:
		baseRaw, sourceRaw, err := splitRangePair(a.commitsRaw, "--commits")
		if err != nil {
			return false, err
		}
		baseID, err := parseCommitID(baseRaw, "base commit ID")
		if err != nil {
			return false, err
		}
		sourceID, err := parseCommitID(sourceRaw, "source commit ID")
		if err != nil {
			return false, err
		}
		if baseID == sourceID {
			return false, errors.New("base commit ID and source commit ID must be different")
		}
		a.mode = diffpatch.ModeCommits
		a.baseCommitID = baseID
		a.sourceCommitID = sourceID
	case hasWork:
		if err := validateBranchName(a.branch, "--branch"); err != nil {
			return false, err
		}
		a.mode = diffpatch.ModeWork
	}

	if len(a.prefix) > diffpatch.MaxPathBytes {
		return false, fmt.Errorf("--prefix cannot exceed %d bytes", diffpatch.MaxPathBytes)
	}
	if strings.Contains(a.prefix, "\x00") {
		return false, errors.New("--prefix cannot contain NUL bytes")
	}
	if len(a.pageToken) > maxDiffPageTokenBytes {
		return false, fmt.Errorf("--page-token cannot exceed %d bytes", maxDiffPageTokenBytes)
	}
	if strings.Contains(a.pageToken, "\x00") {
		return false, errors.New("--page-token cannot contain NUL bytes")
	}
	if flags.Changed("limit") {
		if a.limit < 1 || a.limit > 1000 {
			return false, fmt.Errorf("invalid --limit %d: must be an integer in [1, 1000]", a.limit)
		}
		a.pageSize = uint32(a.limit)
	}
	return false, nil
}

func (a *diffAdapter) spanAttrs() []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("bowl.disk_id", a.diskID),
		attribute.String("bowl.diff_mode", a.mode.String()),
	}
	switch a.mode {
	case diffpatch.ModeBranches:
		attrs = append(attrs,
			attribute.String("bowl.target_branch", a.targetBranch),
			attribute.String("bowl.source_branch", a.sourceBranch),
		)
	case diffpatch.ModeCommits:
		attrs = append(attrs,
			attribute.String("bowl.base_commit_id", a.baseCommitID),
			attribute.String("bowl.source_commit_id", a.sourceCommitID),
		)
	case diffpatch.ModeWork:
		attrs = append(attrs, attribute.String("bowl.branch", a.branch))
	}
	return attrs
}

func (a *diffAdapter) preRPC(_ *cliRuntime, _ io.Writer) *diskCLIError {
	return nil
}

func (a *diffAdapter) invoke(ctx context.Context, client storagev1connect.StorageServiceClient) (diskOutcome, *diskCLIError) {
	var prefixBytes []byte
	if a.prefix != "" {
		prefixBytes = []byte(a.prefix)
	}

	var (
		msg *storagev1.DiffResponse
		err error
	)
	switch a.mode {
	case diffpatch.ModeBranches:
		var resp *connect.Response[storagev1.DiffResponse]
		resp, err = client.DiffBranches(ctx, connect.NewRequest(&storagev1.DiffBranchesRequest{
			DiskId:        a.diskID,
			SourceBranch:  a.sourceBranch,
			TargetBranch:  a.targetBranch,
			PathPrefix:    prefixBytes,
			ConflictsOnly: a.conflictsOnly,
			PageSize:      a.pageSize,
			PageToken:     a.pageToken,
		}))
		if err == nil {
			msg = resp.Msg
		}
	case diffpatch.ModeCommits:
		var resp *connect.Response[storagev1.DiffResponse]
		resp, err = client.DiffCommits(ctx, connect.NewRequest(&storagev1.DiffCommitsRequest{
			DiskId:         a.diskID,
			BaseCommitId:   a.baseCommitID,
			SourceCommitId: a.sourceCommitID,
			PathPrefix:     prefixBytes,
			ConflictsOnly:  a.conflictsOnly,
			PageSize:       a.pageSize,
			PageToken:      a.pageToken,
		}))
		if err == nil {
			msg = resp.Msg
		}
	case diffpatch.ModeWork:
		var resp *connect.Response[storagev1.DiffResponse]
		resp, err = client.DiffWork(ctx, connect.NewRequest(&storagev1.DiffWorkRequest{
			DiskId:        a.diskID,
			Branch:        a.branch,
			PathPrefix:    prefixBytes,
			ConflictsOnly: a.conflictsOnly,
			PageSize:      a.pageSize,
			PageToken:     a.pageToken,
		}))
		if err == nil {
			msg = resp.Msg
		}
	}
	if err != nil {
		if rpc.ExtractErrorInfo(err).GetReason() == "EDISKKIND" {
			return diskOutcome{}, &diskCLIError{
				exitCode: 1,
				msg:      fmt.Sprintf("diff is not supported for rootfs disk %s because rootfs disks are opaque block images", a.diskID),
				cause:    err,
			}
		}
		return diskOutcome{}, mapDiskRPCError(err, diskRPCErrorPolicy{
			diskID:          a.diskID,
			branch:          a.branch,
			defaultOp:       "diff failed",
			checkInvalidArg: true,
		})
	}

	entries := msg.GetEntries()
	summary := msg.GetSummary()

	patches := make([]string, len(entries))
	if a.patch {
		spec := diffpatch.PatchSpec{
			Mode:           a.mode,
			DiskID:         a.diskID,
			Branch:         a.branch,
			BaseCommitID:   a.baseCommitID,
			SourceCommitID: a.sourceCommitID,
		}
		for idx, entry := range entries {
			patchStr, patchErr := diffpatch.RenderEntryPatch(ctx, client, spec, msg, entry)
			if patchErr != nil {
				return diskOutcome{}, mapDiskRPCError(patchErr, diskRPCErrorPolicy{
					diskID:    a.diskID,
					defaultOp: fmt.Sprintf("read diff content for %s failed", string(entry.GetPath())),
				})
			}
			patches[idx] = patchStr
		}
	}

	jsonEntries := make([]diffpatch.Entry, 0, len(entries))
	for idx, entry := range entries {
		jsonEntries = append(jsonEntries, diffpatch.Entry{
			Path:     string(entry.GetPath()),
			Kind:     diffpatch.KindLabel(entry.GetKind()),
			Conflict: diffpatch.ConflictLabel(entry.GetConflict()),
			Base:     diffpatch.ToNodeSummary(entry.GetBase()),
			Target:   diffpatch.ToNodeSummary(entry.GetTarget()),
			Source:   diffpatch.ToNodeSummary(entry.GetSource()),
			Patch:    patches[idx],
		})
	}

	payload := diffResultJSON{
		Mode:           a.mode.String(),
		DiskID:         a.diskID,
		BaseCommitID:   msg.GetBaseCommitId(),
		TargetCommitID: msg.GetTargetCommitId(),
		SourceCommitID: msg.GetSourceCommitId(),
		Summary: diffpatch.Summary{
			Added:     summary.GetAdded(),
			Modified:  summary.GetModified(),
			Deleted:   summary.GetDeleted(),
			Conflicts: summary.GetConflicts(),
		},
		Entries:       jsonEntries,
		NextPageToken: msg.GetNextPageToken(),
	}
	switch a.mode {
	case diffpatch.ModeBranches:
		payload.TargetBranch = a.targetBranch
		payload.SourceBranch = a.sourceBranch
	case diffpatch.ModeWork:
		payload.Branch = a.branch
	}

	return diskOutcome{
		jsonPayload: payload,
		renderHuman: func(w io.Writer) {
			renderDiffHuman(w, &payload, a.patch)
		},
	}, nil
}

func diffKindCode(k string) string {
	switch k {
	case "added":
		return "A"
	case "modified":
		return "M"
	case "deleted":
		return "D"
	default:
		return "?"
	}
}

func renderDiffHuman(w io.Writer, res *diffResultJSON, withPatch bool) {
	if res.BaseCommitID != "" {
		fmt.Fprintf(w, "Base Commit:   %s\n", res.BaseCommitID)
	}
	if res.TargetCommitID != "" {
		fmt.Fprintf(w, "Target Commit: %s\n", res.TargetCommitID)
	}
	if res.SourceCommitID != "" {
		fmt.Fprintf(w, "Source Commit: %s\n", res.SourceCommitID)
	}
	fmt.Fprintf(
		w,
		"Summary:       +%d ~%d -%d (conflicts: %d)\n",
		res.Summary.Added,
		res.Summary.Modified,
		res.Summary.Deleted,
		res.Summary.Conflicts,
	)

	if len(res.Entries) > 0 {
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "KIND\tCONFLICT\tPATH")
		for _, entry := range res.Entries {
			conflictCol := entry.Conflict
			if conflictCol == "" {
				conflictCol = "-"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\n", diffKindCode(entry.Kind), conflictCol, entry.Path)
		}
		_ = tw.Flush()
	}

	if withPatch {
		for _, entry := range res.Entries {
			if entry.Patch != "" {
				fmt.Fprintf(w, "\n%s", entry.Patch)
				if !strings.HasSuffix(entry.Patch, "\n") {
					fmt.Fprintln(w)
				}
			}
		}
	}

	if res.NextPageToken != "" {
		fmt.Fprintf(w, "\nNext Page Token: %s\n", res.NextPageToken)
	}
}
