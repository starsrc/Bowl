package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/pkg/hostmount"
)

const defaultHostBlkTimeout = 30 * time.Second

type blkAttachOptions struct {
	branch     string
	readOnly   bool
	force      bool
	hostSocket string
	timeout    time.Duration
}

type blkDetachOptions struct {
	force      bool
	hostSocket string
	timeout    time.Duration
}

type blkListOptions struct {
	hostSocket string
	timeout    time.Duration
}

func newBlkCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	blkCmd := &cobra.Command{
		Use:   "blk",
		Short: "Attach, detach, and list RootFS ublk block devices via the host daemon",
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

	blkCmd.AddCommand(
		newBlkAttachCmd(rt, rootOpts),
		newBlkDetachCmd(rt, rootOpts),
		newBlkLsCmd(rt, rootOpts),
	)
	return blkCmd
}

func newBlkAttachCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	opts := blkAttachOptions{
		branch:  defaultBranch,
		timeout: defaultHostBlkTimeout,
	}

	cmd := &cobra.Command{
		Use:   "attach <disk-id>",
		Short: "Attach a RootFS disk branch as a host /dev/ublkbN block device",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, posArgs []string) error {
			return rt.runBlkAttach(cmd, posArgs[0], &opts, rootOpts.jsonOut)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&opts.branch, "branch", defaultBranch, "Target branch name to attach")
	flags.BoolVar(&opts.readOnly, "read-only", false, "Attach the block device in read-only mode")
	flags.BoolVar(&opts.force, "force", false, "Preempt an active read-write mount lease on the branch")
	flags.StringVar(&opts.hostSocket, "host-socket", "", "Host daemon Unix socket path, defaults to $BOWL_HOST_SOCKET or "+hostmount.DefaultSocketPath)
	flags.DurationVar(&opts.timeout, "timeout", defaultHostBlkTimeout, "Timeout for host daemon block attach request")
	return cmd
}

func newBlkDetachCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	opts := blkDetachOptions{
		timeout: defaultHostBlkTimeout,
	}

	cmd := &cobra.Command{
		Use:   "detach <device-path|mount-id>",
		Short: "Detach a host ublk block device by /dev/ublkbN path or mount UUID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, posArgs []string) error {
			return rt.runBlkDetach(cmd, posArgs[0], &opts, rootOpts.jsonOut)
		},
	}

	flags := cmd.Flags()
	flags.BoolVarP(&opts.force, "force", "f", false, "Force detach the block device immediately without waiting for flush")
	flags.StringVar(&opts.hostSocket, "host-socket", "", "Host daemon Unix socket path, defaults to $BOWL_HOST_SOCKET or "+hostmount.DefaultSocketPath)
	flags.DurationVar(&opts.timeout, "timeout", defaultHostBlkTimeout, "Timeout for host daemon block detach request")
	return cmd
}

func newBlkLsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	opts := blkListOptions{
		timeout: defaultHostBlkTimeout,
	}

	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List active host ublk block devices tracked by the host daemon",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return rt.runBlkList(cmd, &opts, rootOpts.jsonOut)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&opts.hostSocket, "host-socket", "", "Host daemon Unix socket path, defaults to $BOWL_HOST_SOCKET or "+hostmount.DefaultSocketPath)
	flags.DurationVar(&opts.timeout, "timeout", defaultHostBlkTimeout, "Timeout for host daemon block list request")
	return cmd
}

func mapBlkAttachError(diskID, branch, sockPath string, err error) error {
	if apiErr, ok := errors.AsType[*hostmount.APIError](err); ok {
		switch apiErr.Code {
		case hostmount.CodeNoDevice:
			return fmt.Errorf(
				"ublk block device unavailable (%s); ensure Linux 6.5+ kernel support is enabled and run `modprobe ublk_drv`",
				apiErr.Message,
			)
		case hostmount.CodeBusy:
			return fmt.Errorf(
				"cannot attach disk %s branch %q (%s); stop any VM using this branch or retry with `--force`",
				diskID, branch, apiErr.Message,
			)
		case hostmount.CodeNotFound:
			return fmt.Errorf("disk %s branch %q not found: %s", diskID, branch, apiErr.Message)
		case hostmount.CodePermissionDenied:
			return fmt.Errorf("block attach permission denied: %s", apiErr.Message)
		case hostmount.CodeInvalidArgument:
			lower := strings.ToLower(apiErr.Message)
			if strings.Contains(lower, "workspace") || strings.Contains(lower, "disk kind") {
				return fmt.Errorf(
					"cannot attach workspace disk %s as a block device; workspace disks use POSIX FUSE — use `bowl mount` instead",
					diskID,
				)
			}
			return fmt.Errorf("invalid block attach request: %s", apiErr.Message)
		default:
			return fmt.Errorf("block attach failed: %s", apiErr.Message)
		}
	}
	return formatHostSocketConnError(sockPath, err)
}

func mapBlkDetachError(target, sockPath string, err error) error {
	if apiErr, ok := errors.AsType[*hostmount.APIError](err); ok {
		switch apiErr.Code {
		case hostmount.CodeNoDevice:
			return fmt.Errorf(
				"ublk block device manager unavailable (%s); ensure Linux 6.5+ kernel support is enabled and run `modprobe ublk_drv`",
				apiErr.Message,
			)
		case hostmount.CodeBusy:
			return fmt.Errorf(
				"block device %q is busy (%s); stop any VM using this device or retry with `--force`",
				target, apiErr.Message,
			)
		case hostmount.CodeNotFound:
			return fmt.Errorf("block device %q is not an active bowl block attachment tracked by the host daemon", target)
		case hostmount.CodePermissionDenied:
			return fmt.Errorf("block detach permission denied: %s", apiErr.Message)
		case hostmount.CodeInvalidArgument:
			return fmt.Errorf("invalid block detach request: %s", apiErr.Message)
		default:
			return fmt.Errorf("block detach failed: %s", apiErr.Message)
		}
	}
	return formatHostSocketConnError(sockPath, err)
}

func mapBlkListError(sockPath string, err error) error {
	if apiErr, ok := errors.AsType[*hostmount.APIError](err); ok {
		switch apiErr.Code {
		case hostmount.CodeNoDevice:
			return fmt.Errorf(
				"ublk block device manager unavailable (%s); ensure Linux 6.5+ kernel support is enabled and run `modprobe ublk_drv`",
				apiErr.Message,
			)
		case hostmount.CodePermissionDenied:
			return fmt.Errorf("block list permission denied: %s", apiErr.Message)
		default:
			return fmt.Errorf("list block devices failed: %s", apiErr.Message)
		}
	}
	return formatHostSocketConnError(sockPath, err)
}

func printBlkDeviceDetail(w io.Writer, info hostmount.BlkDeviceInfo) {
	mode := mountModeRW
	if info.ReadOnly {
		mode = mountModeRO
	}
	fmt.Fprintf(w, "Device:       %s\n", info.DevicePath)
	fmt.Fprintf(w, "Mount ID:     %s\n", info.MountID)
	fmt.Fprintf(w, "Disk ID:      %s\n", info.DiskID)
	fmt.Fprintf(w, "Branch:       %s\n", info.Branch)
	fmt.Fprintf(w, "Virtual Size: %s\n", FormatSize(info.VirtualSizeBytes))
	fmt.Fprintf(w, "Mode:         %s\n", mode)
	if info.Epoch > 0 {
		fmt.Fprintf(w, "Epoch:        %d\n", info.Epoch)
	}
}

func renderBlkDeviceTable(w io.Writer, items []hostmount.BlkDeviceInfo) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "DEVICE\tMOUNT ID\tDISK ID\tBRANCH\tVIRTUAL SIZE\tMODE\tFENCED")
	for i := range items {
		dev := &items[i]
		mode := mountModeRW
		if dev.ReadOnly {
			mode = mountModeRO
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%t\n",
			dev.DevicePath,
			dev.MountID,
			dev.DiskID,
			dev.Branch,
			FormatSize(dev.VirtualSizeBytes),
			mode,
			dev.Fenced,
		)
	}
	_ = tw.Flush()
}

func (rt *cliRuntime) runBlkAttach(cmd *cobra.Command, rawDiskID string, opts *blkAttachOptions, asJSON bool) error {
	if err := validateBranchName(opts.branch, "--branch"); err != nil {
		return usageExitErr(err, false)
	}
	if opts.timeout <= 0 {
		return usageExitErr(fmt.Errorf("invalid --timeout %v: must be > 0", opts.timeout), false)
	}
	if opts.readOnly && opts.force {
		return usageExitErr(errors.New("--force cannot be set with --read-only"), false)
	}

	diskID, err := parseNonNilUUID(strings.TrimSpace(rawDiskID), "disk-id")
	if err != nil {
		return usageExitErr(err, false)
	}

	sockPath := hostmount.ResolveSocketPath(opts.hostSocket)
	client := rt.hostMountClientFn(sockPath)
	defer client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()

	info, attachErr := client.AttachBlock(ctx, hostmount.BlkAttachRequest{
		DiskID:   diskID,
		Branch:   opts.branch,
		ReadOnly: opts.readOnly,
		Force:    opts.force,
	})
	if attachErr != nil {
		return runtimeExitErr(mapBlkAttachError(diskID, opts.branch, sockPath, attachErr))
	}

	if asJSON {
		if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), info); code != 0 {
			return &cliExitError{code: code, silent: true}
		}
		return nil
	}
	printBlkDeviceDetail(cmd.OutOrStdout(), info)
	return nil
}

func parseBlkDetachTarget(raw string) (devicePath, mountID string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", errors.New("target must be a block device path (e.g. /dev/ublkb0) or non-nil mount UUID")
	}
	if parsed, parseErr := uuid.Parse(trimmed); parseErr == nil && parsed != uuid.Nil {
		return "", trimmed, nil
	}
	if filepath.IsAbs(trimmed) && !strings.Contains(trimmed, "\x00") {
		return filepath.Clean(trimmed), "", nil
	}
	return "", "", fmt.Errorf("invalid target %q: must be an absolute device path (e.g. /dev/ublkb0) or non-nil mount UUID", raw)
}

func (rt *cliRuntime) runBlkDetach(cmd *cobra.Command, rawTarget string, opts *blkDetachOptions, asJSON bool) error {
	if opts.timeout <= 0 {
		return usageExitErr(fmt.Errorf("invalid --timeout %v: must be > 0", opts.timeout), false)
	}

	devicePath, mountID, err := parseBlkDetachTarget(rawTarget)
	if err != nil {
		return usageExitErr(err, false)
	}

	sockPath := hostmount.ResolveSocketPath(opts.hostSocket)
	client := rt.hostMountClientFn(sockPath)
	defer client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()

	resp, detachErr := client.DetachBlock(ctx, hostmount.BlkDetachRequest{
		DevicePath: devicePath,
		MountID:    mountID,
		Force:      opts.force,
	})
	if detachErr != nil {
		return runtimeExitErr(mapBlkDetachError(rawTarget, sockPath, detachErr))
	}

	if asJSON {
		if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), resp); code != 0 {
			return &cliExitError{code: code, silent: true}
		}
		return nil
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Detached %s (mount_id=%s)\n", resp.DevicePath, resp.MountID)
	return nil
}

func (rt *cliRuntime) runBlkList(cmd *cobra.Command, opts *blkListOptions, asJSON bool) error {
	if opts.timeout <= 0 {
		return usageExitErr(fmt.Errorf("invalid --timeout %v: must be > 0", opts.timeout), false)
	}

	sockPath := hostmount.ResolveSocketPath(opts.hostSocket)
	client := rt.hostMountClientFn(sockPath)
	defer client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()

	devices, listErr := client.ListBlockDevices(ctx)
	if listErr != nil {
		return runtimeExitErr(mapBlkListError(sockPath, listErr))
	}
	if devices == nil {
		devices = []hostmount.BlkDeviceInfo{}
	}

	if asJSON {
		payload := hostmount.BlkListDevicesResponse{Devices: devices}
		if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), payload); code != 0 {
			return &cliExitError{code: code, silent: true}
		}
		return nil
	}
	renderBlkDeviceTable(cmd.OutOrStdout(), devices)
	return nil
}
