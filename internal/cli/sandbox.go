package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/internal/rpc"
)

const (
	maxSandboxIDBytes        = 128
	defaultSandboxRPCTimeout = 15 * time.Second
)

type sandboxJSON struct {
	SandboxID           string               `json:"sandbox_id"`
	SandboxInstanceUID  string               `json:"sandbox_instance_uid"`
	State               string               `json:"state"`
	RootFSDiskID        string               `json:"rootfs_disk_id"`
	RootFSBranch        string               `json:"rootfs_branch"`
	OwnsRootFSDisk      bool                 `json:"owns_rootfs_disk"`
	WorkspaceDiskID     string               `json:"workspace_disk_id"`
	WorkspaceBranch     string               `json:"workspace_branch"`
	OwnsWorkspaceDisk   bool                 `json:"owns_workspace_disk"`
	JailerUID           uint32               `json:"jailer_uid"`
	JailerGID           uint32               `json:"jailer_gid"`
	UblkDevID           *int32               `json:"ublk_dev_id,omitempty"`
	VMPID               int32                `json:"vm_pid"`
	CreatedAt           string               `json:"created_at,omitempty"`
	UpdatedAt           string               `json:"updated_at,omitempty"`
	LastError           string               `json:"last_error,omitempty"`
	HibernateSnapshotID string               `json:"hibernate_snapshot_id,omitempty"`
	SourceSnapshotID    string               `json:"source_snapshot_id,omitempty"`
	ParentSandboxID     string               `json:"parent_sandbox_id,omitempty"`
	Network             *sandboxNetworkJSON  `json:"network,omitempty"`
	SecretNames         []string             `json:"secret_names,omitempty"`
	MITMEnabled         bool                 `json:"mitm_enabled,omitempty"`
	TraceEnabled        bool                 `json:"trace_enabled,omitempty"`
	CanaryIncidents     []canaryIncidentJSON `json:"canary_incidents,omitempty"`
}

type sandboxListJSON struct {
	Sandboxes []sandboxJSON `json:"sandboxes"`
}

type sandboxDeleteJSON struct {
	SandboxID        string `json:"sandbox_id"`
	Deleted          bool   `json:"deleted"`
	ForceDeleteDisks bool   `json:"force_delete_disks"`
}

type sandboxProcessJSON struct {
	ProcID     string   `json:"proc_id"`
	PID        int32    `json:"pid"`
	Command    []string `json:"command"`
	State      string   `json:"state"`
	ExitCode   int32    `json:"exit_code"`
	Signal     int32    `json:"signal"`
	IsPTY      bool     `json:"is_pty"`
	Background bool     `json:"background"`
}

type sandboxProcessListJSON struct {
	SandboxID string               `json:"sandbox_id"`
	Processes []sandboxProcessJSON `json:"processes"`
}

func (rt *cliRuntime) newComputeClient(endpoint, token string) (computev1connect.ComputeServiceClient, int, error) {
	resolvedEndpoint, err := rpc.ResolveEndpoint(endpoint)
	if err != nil {
		return nil, 2, fmt.Errorf("invalid endpoint: %w", err)
	}
	httpCli := rt.computeHTTPClient
	if httpCli == nil {
		httpCli = rt.diskHTTPClient
	}
	client, err := rpc.NewComputeClientFromConfig(rpc.ClientConfig{
		Endpoint:   resolvedEndpoint,
		Token:      token,
		HTTPClient: httpCli,
	})
	if err != nil {
		return nil, 1, fmt.Errorf("create compute RPC client: %w", err)
	}
	return client, 0, nil
}

func (rt *cliRuntime) withComputeClient(
	rootOpts *rootOptions,
	fn func(client computev1connect.ComputeServiceClient) error,
) error {
	client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
	if err != nil {
		return &cliExitError{code: exitCode, err: err}
	}
	defer rpc.CloseComputeIdleConnections(client)
	return fn(client)
}

func (rt *cliRuntime) withComputeClientContext(
	rootOpts *rootOptions,
	timeout time.Duration,
	fn func(ctx context.Context, client computev1connect.ComputeServiceClient) error,
) error {
	return rt.withComputeClient(rootOpts, func(client computev1connect.ComputeServiceClient) error {
		if timeout > 0 {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			return fn(ctx, client)
		}
		return fn(context.Background(), client)
	})
}

func writeSandboxJSON(cmd *cobra.Command, payload any) error {
	if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), payload); code != 0 {
		return &cliExitError{code: code, silent: true}
	}
	return nil
}

func writeSandboxOutput(cmd *cobra.Command, rootOpts *rootOptions, payload any, renderHuman func(io.Writer)) error {
	if rootOpts.jsonOut {
		return writeSandboxJSON(cmd, payload)
	}
	if renderHuman != nil {
		renderHuman(cmd.OutOrStdout())
	}
	return nil
}

func writeSandboxDetail(cmd *cobra.Command, rootOpts *rootOptions, sb *computev1.Sandbox) error {
	if sb == nil {
		return runtimeExitErr(errors.New("server returned empty sandbox metadata"))
	}
	return writeSandboxOutput(cmd, rootOpts, toSandboxJSON(sb), func(w io.Writer) {
		printSandboxDetail(w, sb)
	})
}

type singleSandboxCmdSpec struct {
	use     string
	aliases []string
	short   string
	timeout time.Duration
	errOp   string
	invoke  func(ctx context.Context, client computev1connect.ComputeServiceClient, sandboxID string) (*computev1.Sandbox, error)
}

func newSingleSandboxCmd(rt *cliRuntime, rootOpts *rootOptions, spec singleSandboxCmdSpec) *cobra.Command {
	return &cobra.Command{
		Use:     spec.use,
		Aliases: spec.aliases,
		Short:   spec.short,
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			return rt.withComputeClientContext(rootOpts, spec.timeout, func(ctx context.Context, client computev1connect.ComputeServiceClient) error {
				sb, rpcErr := spec.invoke(ctx, client, sandboxID)
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, spec.errOp, sandboxID)
				}
				return writeSandboxDetail(cmd, rootOpts, sb)
			})
		},
	}
}

func validateSandboxID(raw string) error {
	if raw == "" {
		return errors.New("sandbox-id cannot be empty")
	}
	if len(raw) > maxSandboxIDBytes {
		return fmt.Errorf("sandbox-id cannot exceed %d bytes, got %d bytes", maxSandboxIDBytes, len(raw))
	}
	if strings.ContainsRune(raw, '\x00') || strings.ContainsRune(raw, '/') {
		return errors.New("sandbox-id cannot contain NUL or '/' characters")
	}
	return nil
}

func validateProcID(raw string) error {
	if raw == "" {
		return errors.New("proc-id cannot be empty")
	}
	if len(raw) > maxSandboxIDBytes {
		return fmt.Errorf("proc-id cannot exceed %d bytes, got %d bytes", maxSandboxIDBytes, len(raw))
	}
	if strings.ContainsRune(raw, '\x00') {
		return errors.New("proc-id cannot contain NUL bytes")
	}
	return nil
}

func validateEnvPairs(pairs []string) ([]string, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(pairs))
	for _, entry := range pairs {
		if strings.ContainsRune(entry, '\x00') {
			return nil, errors.New("invalid --env entry: cannot contain NUL bytes")
		}
		key, _, hasEq := strings.Cut(entry, "=")
		if !hasEq || key == "" {
			return nil, fmt.Errorf("invalid --env %q: must be in KEY=VALUE format", entry)
		}
		out = append(out, entry)
	}
	return out, nil
}

func sandboxStateLabel(st computev1.SandboxState) string {
	switch st {
	case computev1.SandboxState_SANDBOX_STATE_SPAWNING:
		return "spawning"
	case computev1.SandboxState_SANDBOX_STATE_RUNNING:
		return "running"
	case computev1.SandboxState_SANDBOX_STATE_STOPPING:
		return "stopping"
	case computev1.SandboxState_SANDBOX_STATE_STOPPED:
		return "stopped"
	case computev1.SandboxState_SANDBOX_STATE_FAILED:
		return "failed"
	case computev1.SandboxState_SANDBOX_STATE_ORPHANED:
		return "orphaned"
	case computev1.SandboxState_SANDBOX_STATE_HIBERNATED:
		return "hibernated"
	default:
		return "unspecified"
	}
}

func toSandboxJSON(sb *computev1.Sandbox) sandboxJSON {
	var createdAt, updatedAt string
	if sb.GetCreatedAt() != nil {
		createdAt = sb.GetCreatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	if sb.GetUpdatedAt() != nil {
		updatedAt = sb.GetUpdatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	var ublkID *int32
	if sb.UblkDevId != nil {
		v := sb.GetUblkDevId()
		ublkID = &v
	}
	return sandboxJSON{
		SandboxID:           sb.GetSandboxId(),
		SandboxInstanceUID:  sb.GetSandboxInstanceUid(),
		State:               sandboxStateLabel(sb.GetState()),
		RootFSDiskID:        sb.GetRootfsDiskId(),
		RootFSBranch:        sb.GetRootfsBranch(),
		OwnsRootFSDisk:      sb.GetOwnsRootfsDisk(),
		WorkspaceDiskID:     sb.GetWorkspaceDiskId(),
		WorkspaceBranch:     sb.GetWorkspaceBranch(),
		OwnsWorkspaceDisk:   sb.GetOwnsWorkspaceDisk(),
		JailerUID:           sb.GetJailerUid(),
		JailerGID:           sb.GetJailerGid(),
		UblkDevID:           ublkID,
		VMPID:               sb.GetVmPid(),
		CreatedAt:           createdAt,
		UpdatedAt:           updatedAt,
		LastError:           sb.GetLastError(),
		HibernateSnapshotID: sb.GetHibernateSnapshotId(),
		SourceSnapshotID:    sb.GetSourceSnapshotId(),
		ParentSandboxID:     sb.GetParentSandboxId(),
		Network:             toSandboxNetworkJSON(sb.GetNetwork()),
		SecretNames:         append([]string(nil), sb.GetSecretNames()...),
		MITMEnabled:         sb.GetMitmEnabled(),
		TraceEnabled:        sb.GetTraceEnabled(),
		CanaryIncidents:     toCanaryIncidentJSONList(sb.GetCanaryIncidents()),
	}
}

func printSandboxDetail(w io.Writer, sb *computev1.Sandbox) {
	sj := toSandboxJSON(sb)
	fmt.Fprintf(w, "Sandbox ID:     %s\n", sj.SandboxID)
	fmt.Fprintf(w, "Instance UID:   %s\n", sj.SandboxInstanceUID)
	fmt.Fprintf(w, "State:          %s\n", sj.State)
	fmt.Fprintf(w, "RootFS Disk:    %s (branch=%s owned=%t)\n", sj.RootFSDiskID, sj.RootFSBranch, sj.OwnsRootFSDisk)
	fmt.Fprintf(w, "Workspace Disk: %s (branch=%s owned=%t)\n", sj.WorkspaceDiskID, sj.WorkspaceBranch, sj.OwnsWorkspaceDisk)
	fmt.Fprintf(w, "VM PID:         %d\n", sj.VMPID)
	printSandboxNetworkDetail(w, sj.Network)
	printSandboxSecurityDetail(w, &sj)
	if sj.UblkDevID != nil {
		fmt.Fprintf(w, "Ublk Dev ID:    %d\n", *sj.UblkDevID)
	}
	if sj.ParentSandboxID != "" {
		fmt.Fprintf(w, "Parent Sandbox: %s\n", sj.ParentSandboxID)
	}
	if sj.SourceSnapshotID != "" {
		fmt.Fprintf(w, "Source Snap:    %s\n", sj.SourceSnapshotID)
	}
	if sj.HibernateSnapshotID != "" {
		fmt.Fprintf(w, "Hibernate Snap: %s\n", sj.HibernateSnapshotID)
	}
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

func renderSandboxListTable(w io.Writer, items []sandboxJSON) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SANDBOX ID\tINSTANCE UID\tSTATE\tNETWORK\tROOTFS DISK\tWORKSPACE DISK\tVM PID\tUPDATED AT")
	for i := range items {
		sj := &items[i]
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\n",
			sj.SandboxID,
			sj.SandboxInstanceUID,
			sj.State,
			formatSandboxNetworkSummary(sj.Network),
			sj.RootFSDiskID,
			sj.WorkspaceDiskID,
			sj.VMPID,
			sj.UpdatedAt,
		)
	}
	_ = tw.Flush()
}

func processTypeLabel(p *computev1.SandboxProcess) string {
	switch {
	case p.GetIsPty():
		return "pty"
	case p.GetBackground():
		return "bg"
	default:
		return "fg"
	}
}

func renderSandboxProcessTable(w io.Writer, procs []*computev1.SandboxProcess) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "PROC ID\tPID\tSTATE\tTYPE\tEXIT\tCOMMAND")
	for _, p := range procs {
		exitStr := "-"
		if p.GetSignal() > 0 {
			exitStr = fmt.Sprintf("sig:%d", p.GetSignal())
		} else if p.GetState() != "running" {
			exitStr = strconv.Itoa(int(p.GetExitCode()))
		}
		fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\t%s\n",
			p.GetProcId(),
			p.GetPid(),
			p.GetState(),
			processTypeLabel(p),
			exitStr,
			strings.Join(p.GetCommand(), " "),
		)
	}
	_ = tw.Flush()
}

func isComputeDisabledError(err error) bool {
	if connectErr, ok := errors.AsType[*connect.Error](err); ok {
		if connectErr.Code() != connect.CodeFailedPrecondition {
			return false
		}
		lower := strings.ToLower(connectErr.Message())
		return strings.Contains(lower, "bowl_compute_enabled") ||
			strings.Contains(lower, "storage-only") ||
			strings.Contains(lower, "compute service is disabled")
	}
	return false
}

func hasOtherNotFoundResource(lowerMsg string) bool {
	return strings.Contains(lowerMsg, "snapshot") ||
		strings.Contains(lowerMsg, "process") ||
		strings.Contains(lowerMsg, "disk") ||
		strings.Contains(lowerMsg, "branch") ||
		strings.Contains(lowerMsg, "commit") ||
		strings.Contains(lowerMsg, "secret") ||
		strings.Contains(lowerMsg, "approval") ||
		strings.Contains(lowerMsg, "preview")
}

func mapComputeRPCError(err error, op, sandboxID string) *cliExitError {
	if isComputeDisabledError(err) {
		return &cliExitError{
			code: 1,
			err:  fmt.Errorf("%s: compute service is disabled on bowld; set BOWL_COMPUTE_ENABLED=true and restart bowld without --storage-only", op),
		}
	}
	if connectErr, ok := errors.AsType[*connect.Error](err); ok {
		lower := strings.ToLower(connectErr.Message())
		switch connectErr.Code() {
		case connect.CodeUnauthenticated:
			return &cliExitError{
				code: 1,
				err:  fmt.Errorf("%s: authentication failed: set %s or pass --token and verify the token matches bowld configuration: %w", op, rpc.EnvToken, err),
			}
		case connect.CodeNotFound:
			if sandboxID != "" && !hasOtherNotFoundResource(lower) && !strings.Contains(lower, "not found") {
				return &cliExitError{
					code: 1,
					err:  fmt.Errorf("%s: sandbox %q not found: %w", op, sandboxID, err),
				}
			}
			return &cliExitError{
				code: 1,
				err:  fmt.Errorf("%s: %w", op, err),
			}
		case connect.CodeFailedPrecondition:
			switch {
			case strings.Contains(lower, "rewind requires vm restart"):
				return &cliExitError{
					code: 1,
					err:  fmt.Errorf("%s: %w; hint: re-run with --allow-vm-restart or --mode vm", op, err),
				}
			case strings.Contains(lower, "hibernated") && strings.Contains(lower, "not woken"):
				wakeCmd := "bowl sandbox wake <sandbox-id>"
				if sandboxID != "" {
					wakeCmd = "bowl sandbox wake " + sandboxID
				}
				return &cliExitError{
					code: 1,
					err:  fmt.Errorf("%s: %w; hint: run `%s` first", op, err, wakeCmd),
				}
			default:
				return &cliExitError{
					code: 1,
					err:  fmt.Errorf("%s: %w", op, err),
				}
			}
		case connect.CodeAborted:
			if strings.Contains(lower, "merge conflict") {
				return &cliExitError{
					code: 1,
					err:  fmt.Errorf("%s: %w; hint: re-run with --strategy ours|theirs or --resolve <path>=ours|theirs", op, err),
				}
			}
			return &cliExitError{
				code: 1,
				err:  fmt.Errorf("%s: %w", op, err),
			}
		}
	}
	return &cliExitError{
		code: 1,
		err:  fmt.Errorf("%s: %w", op, err),
	}
}

func processExitToExitCode(exit *computev1.ProcessExit) int {
	if exit == nil {
		return 0
	}
	if exit.GetSignal() > 0 {
		return 128 + int(exit.GetSignal())
	}
	if exit.GetExitCode() != 0 {
		return int(exit.GetExitCode())
	}
	return 0
}

func newSandboxCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	groupCmd := &cobra.Command{
		Use:   "sandbox",
		Short: "Manage Firecracker sandboxes and run commands inside them",
		Args: func(cmd *cobra.Command, posArgs []string) error {
			if len(posArgs) > 0 {
				return fmt.Errorf("unknown command %q for %q", posArgs[0], cmd.CommandPath())
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			fmt.Fprint(cmd.ErrOrStderr(), cmd.UsageString())
			return &cliExitError{code: 2, silent: true}
		},
	}

	groupCmd.AddCommand(
		newSandboxCreateCmd(rt, rootOpts),
		newSandboxGetCmd(rt, rootOpts),
		newSandboxLsCmd(rt, rootOpts),
		newSandboxExecCmd(rt, rootOpts),
		newSandboxPTYCmd(rt, rootOpts),
		newSandboxPsCmd(rt, rootOpts),
		newSandboxLogsCmd(rt, rootOpts),
		newSandboxStopCmd(rt, rootOpts),
		newSandboxRmCmd(rt, rootOpts),
		newSandboxCheckpointCmd(rt, rootOpts),
		newSandboxSnapshotsCmd(rt, rootOpts),
		newSandboxSnapshotRmCmd(rt, rootOpts),
		newSandboxForkCmd(rt, rootOpts),
		newSandboxForkManyCmd(rt, rootOpts),
		newSandboxRewindCmd(rt, rootOpts),
		newSandboxDiffCmd(rt, rootOpts),
		newSandboxMergeCmd(rt, rootOpts),
		newSandboxHibernateCmd(rt, rootOpts),
		newSandboxWakeCmd(rt, rootOpts),
		newSandboxSecretCmd(rt, rootOpts),
		newSandboxApprovalCmd(rt, rootOpts),
		newSandboxCanaryCmd(rt, rootOpts),
		newSandboxPreviewCmd(rt, rootOpts),
	)
	return groupCmd
}

func newSandboxCreateCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		rootfsDisk      string
		rootfsBranch    string
		rootfsSizeRaw   string
		workspaceDisk   string
		workspaceBranch string
		workspaceRO     bool
		vcpus           uint32
		memMiB          uint32
		netFlags        sandboxNetworkFlags
		secFlags        sandboxSecurityFlags
	)

	cmd := &cobra.Command{
		Use:   "create <sandbox-id>",
		Short: "Create and boot a new sandbox",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			if rootfsDisk != "" {
				if _, err := parseNonNilUUID(rootfsDisk, "rootfs-disk"); err != nil {
					return usageExitErr(err, false)
				}
			}
			if err := validateOptionalBranchName(rootfsBranch, "rootfs-branch"); err != nil {
				return usageExitErr(err, false)
			}
			var rootfsBytes uint64
			if cmd.Flags().Changed("rootfs-size") || strings.TrimSpace(rootfsSizeRaw) != "" {
				sz, err := ParseSize(rootfsSizeRaw)
				if err != nil {
					return usageExitErr(fmt.Errorf("invalid --rootfs-size: %w", err), false)
				}
				if sz < rootFSMinVirtualSize {
					return usageExitErr(fmt.Errorf("invalid --rootfs-size: must be at least %d bytes", rootFSMinVirtualSize), false)
				}
				if sz%rootFSSectorSize != 0 {
					return usageExitErr(fmt.Errorf("invalid --rootfs-size: must be %d-byte aligned", rootFSSectorSize), false)
				}
				rootfsBytes = sz
			}
			if workspaceDisk != "" {
				if _, err := parseNonNilUUID(workspaceDisk, "workspace-disk"); err != nil {
					return usageExitErr(err, false)
				}
			}
			if err := validateOptionalBranchName(workspaceBranch, "workspace-branch"); err != nil {
				return usageExitErr(err, false)
			}
			networkMode, egressPolicy, err := netFlags.build(cmd.Flags(), false)
			if err != nil {
				return usageExitErr(err, false)
			}
			secretNames, hitlRules, mitmEnabled, traceEnabled, err := secFlags.build()
			if err != nil {
				return usageExitErr(err, false)
			}

			return rt.withComputeClient(rootOpts, func(client computev1connect.ComputeServiceClient) error {
				req := &computev1.CreateSandboxRequest{
					SandboxId:         sandboxID,
					RootfsDiskId:      rootfsDisk,
					RootfsBranch:      rootfsBranch,
					RootfsBytes:       rootfsBytes,
					RootfsMaxBytes:    rootfsBytes,
					WorkspaceDiskId:   workspaceDisk,
					WorkspaceBranch:   workspaceBranch,
					WorkspaceReadOnly: workspaceRO,
					Vcpus:             vcpus,
					MemSizeMib:        memMiB,
					NetworkMode:       networkMode,
					EgressPolicy:      egressPolicy,
					SecretNames:       secretNames,
					HitlRules:         hitlRules,
					MitmEnabled:       mitmEnabled,
					TraceEnabled:      traceEnabled,
				}
				resp, rpcErr := client.CreateSandbox(context.Background(), connect.NewRequest(req))
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, "create sandbox failed", sandboxID)
				}
				return writeSandboxDetail(cmd, rootOpts, resp.Msg.GetSandbox())
			})
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&rootfsDisk, "rootfs-disk", "", "Existing RootFS disk UUID to attach (optional)")
	flags.StringVar(&rootfsBranch, "rootfs-branch", "", "RootFS disk branch name (optional)")
	flags.StringVar(&rootfsSizeRaw, "rootfs-size", "", "Managed RootFS virtual size such as 2GiB (optional)")
	flags.StringVar(&workspaceDisk, "workspace-disk", "", "Existing Workspace disk UUID to attach (optional)")
	flags.StringVar(&workspaceBranch, "workspace-branch", "", "Workspace disk branch name (optional)")
	flags.BoolVar(&workspaceRO, "workspace-ro", false, "Mount workspace read-only inside the sandbox")
	flags.Uint32Var(&vcpus, "vcpus", 0, "Number of vCPUs for the sandbox VM (optional)")
	flags.Uint32Var(&memMiB, "mem-mib", 0, "Memory size in MiB for the sandbox VM (optional)")
	netFlags.bindFlags(flags, "none")
	secFlags.bindFlags(flags)
	return cmd
}

func newSandboxGetCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return newSingleSandboxCmd(rt, rootOpts, singleSandboxCmdSpec{
		use:     "get <sandbox-id>",
		aliases: []string{"view"},
		short:   "Show details of a sandbox",
		timeout: defaultSandboxRPCTimeout,
		errOp:   "get sandbox failed",
		invoke: func(ctx context.Context, client computev1connect.ComputeServiceClient, sandboxID string) (*computev1.Sandbox, error) {
			resp, err := client.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{
				SandboxId: sandboxID,
			}))
			if err != nil {
				return nil, err
			}
			return resp.Msg.GetSandbox(), nil
		},
	})
}

func newSandboxLsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var includeAll bool

	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List sandboxes",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return rt.withComputeClientContext(rootOpts, defaultSandboxRPCTimeout, func(ctx context.Context, client computev1connect.ComputeServiceClient) error {
				resp, rpcErr := client.ListSandboxes(ctx, connect.NewRequest(&computev1.ListSandboxesRequest{
					IncludeAll: includeAll,
				}))
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, "list sandboxes failed", "")
				}

				sandboxes := resp.Msg.GetSandboxes()
				items := make([]sandboxJSON, 0, len(sandboxes))
				for _, sb := range sandboxes {
					items = append(items, toSandboxJSON(sb))
				}
				return writeSandboxOutput(cmd, rootOpts, sandboxListJSON{Sandboxes: items}, func(w io.Writer) {
					renderSandboxListTable(w, items)
				})
			})
		},
	}
	cmd.Flags().BoolVar(&includeAll, "all", false, "Include full sandbox history instead of only active and latest records")
	return cmd
}

func newSandboxPsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "ps <sandbox-id>",
		Short: "List processes running or recently exited inside a sandbox",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			return rt.withComputeClientContext(rootOpts, defaultSandboxRPCTimeout, func(ctx context.Context, client computev1connect.ComputeServiceClient) error {
				resp, rpcErr := client.ListSandboxProcesses(ctx, connect.NewRequest(&computev1.ListSandboxProcessesRequest{
					SandboxId: sandboxID,
				}))
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, "list sandbox processes failed", sandboxID)
				}

				procs := resp.Msg.GetProcesses()
				if rootOpts.jsonOut {
					items := make([]sandboxProcessJSON, 0, len(procs))
					for _, p := range procs {
						items = append(items, sandboxProcessJSON{
							ProcID:     p.GetProcId(),
							PID:        p.GetPid(),
							Command:    append([]string(nil), p.GetCommand()...),
							State:      p.GetState(),
							ExitCode:   p.GetExitCode(),
							Signal:     p.GetSignal(),
							IsPTY:      p.GetIsPty(),
							Background: p.GetBackground(),
						})
					}
					return writeSandboxJSON(cmd, sandboxProcessListJSON{
						SandboxID: sandboxID,
						Processes: items,
					})
				}
				renderSandboxProcessTable(cmd.OutOrStdout(), procs)
				return nil
			})
		},
	}
}

func newSandboxStopCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return newSingleSandboxCmd(rt, rootOpts, singleSandboxCmdSpec{
		use:   "stop <sandbox-id>",
		short: "Gracefully stop a running sandbox",
		errOp: "stop sandbox failed",
		invoke: func(ctx context.Context, client computev1connect.ComputeServiceClient, sandboxID string) (*computev1.Sandbox, error) {
			resp, err := client.StopSandbox(ctx, connect.NewRequest(&computev1.StopSandboxRequest{
				SandboxId: sandboxID,
			}))
			if err != nil {
				return nil, err
			}
			return resp.Msg.GetSandbox(), nil
		},
	})
}

func newSandboxRmCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		deleteDisks bool
		yes         bool
	)

	cmd := &cobra.Command{
		Use:     "rm <sandbox-id>",
		Aliases: []string{"delete"},
		Short:   "Remove a sandbox (preserving user-attached disks unless --delete-disks is confirmed)",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			return rt.withComputeClient(rootOpts, func(client computev1connect.ComputeServiceClient) error {
				if deleteDisks && !yes {
					prompt := buildSandboxForceDeletePrompt(client, sandboxID)
					if cliErr := confirmInteractive(rt.diskStdin, cmd.ErrOrStderr(), prompt); cliErr != nil {
						if cliErr.msg != "" {
							return &cliExitError{code: cliErr.exitCode, err: errors.New(cliErr.msg)}
						}
						return &cliExitError{code: cliErr.exitCode, silent: true}
					}
				}

				_, rpcErr := client.DeleteSandbox(context.Background(), connect.NewRequest(&computev1.DeleteSandboxRequest{
					SandboxId:        sandboxID,
					ForceDeleteDisks: deleteDisks,
				}))
				if rpcErr != nil {
					return mapComputeRPCError(rpcErr, "remove sandbox failed", sandboxID)
				}

				return writeSandboxOutput(cmd, rootOpts, sandboxDeleteJSON{
					SandboxID:        sandboxID,
					Deleted:          true,
					ForceDeleteDisks: deleteDisks,
				}, func(w io.Writer) {
					fmt.Fprintf(w, "Removed sandbox %s\n", sandboxID)
				})
			})
		},
	}

	flags := cmd.Flags()
	flags.BoolVar(&deleteDisks, "delete-disks", false, "Force delete all attached disks including non-owned user-attached disks")
	flags.BoolVarP(&yes, "yes", "y", false, "Skip interactive confirmation prompt when using --delete-disks")
	return cmd
}

func buildSandboxForceDeletePrompt(client computev1connect.ComputeServiceClient, sandboxID string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := client.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: sandboxID,
	}))
	if err == nil && resp.Msg.GetSandbox() != nil {
		sb := resp.Msg.GetSandbox()
		var userDisks []string
		if !sb.GetOwnsRootfsDisk() && sb.GetRootfsDiskId() != "" {
			userDisks = append(userDisks, "rootfs="+sb.GetRootfsDiskId())
		}
		if !sb.GetOwnsWorkspaceDisk() && sb.GetWorkspaceDiskId() != "" {
			userDisks = append(userDisks, "workspace="+sb.GetWorkspaceDiskId())
		}
		if len(userDisks) > 0 {
			return fmt.Sprintf("Remove sandbox %s AND permanently delete user-attached disk(s) (%s)? This action is irreversible [y/N]: ", sandboxID, strings.Join(userDisks, ", "))
		}
	}
	return fmt.Sprintf("Remove sandbox %s and force delete all attached disks? This action is irreversible [y/N]: ", sandboxID)
}
