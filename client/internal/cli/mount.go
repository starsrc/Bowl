package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/pkg/hostmount"
)

const (
	defaultHostMountTimeout = 30 * time.Second
	mountModeRW             = "rw"
	mountModeRO             = "ro"
)

type mountOptions struct {
	branch     string
	mode       string
	directIO   bool
	allowOther bool
	force      bool
	statsFile  bool
	debug      bool
	hostSocket string
	timeout    time.Duration
}

type legacyMountFlags struct {
	stageSize                string
	stageDir                 string
	unmountTimeout           string
	unmountStageTimeout      string
	unmountStageStallTimeout string
	unmountFsyncTimeout      string
	foreground               bool
	logFile                  string
	adminAddr                string
}

func newMountCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	opts := mountOptions{
		branch:    defaultBranch,
		mode:      mountModeRW,
		statsFile: true,
		timeout:   defaultHostMountTimeout,
	}
	var legacy legacyMountFlags

	cmd := &cobra.Command{
		Use:   "mount <disk-id> <mountpoint>",
		Short: "Mount a virtual disk branch to a local directory via the host daemon",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, posArgs []string) error {
			return rt.runMount(cmd, posArgs, &opts, rootOpts.jsonOut)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&opts.branch, "branch", defaultBranch, "Target branch name to mount")
	flags.StringVar(&opts.mode, "mode", mountModeRW, "Mount mode: rw or ro; defaults to $BOWL_MOUNT_MODE or rw")
	flags.BoolVar(&opts.directIO, "direct-io", false, "Bypass kernel page cache for direct data I/O")
	flags.BoolVar(&opts.allowOther, "allow-other", false, "Allow other local users to access the mountpoint")
	flags.BoolVar(&opts.force, "force", false, "Preempt an active read-write mount lease on the branch")
	flags.BoolVar(&opts.statsFile, "stats-file", true, "Expose hidden virtual .stats file at the mount root")
	flags.BoolVar(&opts.debug, "debug", false, "Enable FUSE protocol debug logging")
	flags.StringVar(&opts.hostSocket, "host-socket", "", "Host daemon Unix socket path, defaults to $BOWL_HOST_SOCKET or "+hostmount.DefaultSocketPath)
	flags.DurationVar(&opts.timeout, "timeout", defaultHostMountTimeout, "Timeout for host daemon mount request")

	flags.StringVar(&legacy.stageSize, "stage-size", "", "")
	flags.StringVar(&legacy.stageDir, "stage-dir", "", "")
	flags.StringVar(&legacy.unmountTimeout, "unmount-timeout", "", "")
	flags.StringVar(&legacy.unmountStageTimeout, "unmount-stage-timeout", "", "")
	flags.StringVar(&legacy.unmountStageStallTimeout, "unmount-stage-stall-timeout", "", "")
	flags.StringVar(&legacy.unmountFsyncTimeout, "unmount-fsync-timeout", "", "")
	flags.BoolVarP(&legacy.foreground, "foreground", "f", false, "")
	flags.StringVar(&legacy.logFile, "log-file", "", "")
	flags.StringVar(&legacy.adminAddr, "admin-addr", "", "")
	for _, hidden := range []string{
		"stage-size",
		"stage-dir",
		"unmount-timeout",
		"unmount-stage-timeout",
		"unmount-stage-stall-timeout",
		"unmount-fsync-timeout",
		"foreground",
		"log-file",
		"admin-addr",
	} {
		_ = flags.MarkHidden(hidden)
	}

	return cmd
}

func checkRemovedMountFlags(cmd *cobra.Command) error {
	flags := cmd.Flags()
	removedHints := []struct {
		name string
		hint string
	}{
		{
			name: "stage-size",
			hint: "--stage-size was removed; local staging was replaced by host in-process VFS with kernel writeback cache (use --mode rw or --mode ro)",
		},
		{
			name: "stage-dir",
			hint: "--stage-dir was removed; local staging was replaced by host in-process VFS with kernel writeback cache (use --mode rw or --mode ro)",
		},
		{
			name: "unmount-timeout",
			hint: "--unmount-timeout was removed; unmount draining is managed by storage-service (use bowl umount --timeout)",
		},
		{
			name: "unmount-stage-timeout",
			hint: "--unmount-stage-timeout was removed; local staging was replaced by host in-process VFS (use bowl umount --timeout)",
		},
		{
			name: "unmount-stage-stall-timeout",
			hint: "--unmount-stage-stall-timeout was removed; local staging was replaced by host in-process VFS (use bowl umount --timeout)",
		},
		{
			name: "unmount-fsync-timeout",
			hint: "--unmount-fsync-timeout was removed; unmount WAL sync is managed by storage-service (use bowl umount --timeout)",
		},
		{
			name: "foreground",
			hint: "-f/--foreground was removed; bowl mount now delegates directly to the storage-service host daemon over UDS (--host-socket)",
		},
		{
			name: "log-file",
			hint: "--log-file was removed; mount logs are emitted by storage-service",
		},
		{
			name: "admin-addr",
			hint: "--admin-addr was removed; inspect mount stats via bowl stats <mountpoint> or storage-service admin endpoints",
		},
	}
	for _, item := range removedHints {
		if flags.Changed(item.name) {
			return errors.New(item.hint)
		}
	}
	return nil
}

func validateMountOptions(cmd *cobra.Command, opts *mountOptions) (bool, error) {
	if err := checkRemovedMountFlags(cmd); err != nil {
		return false, err
	}
	if err := validateBranchName(opts.branch, "--branch"); err != nil {
		return false, err
	}
	if opts.timeout <= 0 {
		return false, fmt.Errorf("invalid --timeout %v: must be > 0", opts.timeout)
	}

	rawMode := opts.mode
	if !cmd.Flags().Changed("mode") {
		if envMode := firstNonEmptyEnv("BOWL_MOUNT_MODE"); envMode != "" {
			rawMode = envMode
		}
	}
	mode := strings.ToLower(strings.TrimSpace(rawMode))
	switch mode {
	case mountModeRW:
		return false, nil
	case mountModeRO:
		if opts.force {
			return false, errors.New("--force cannot be set with --mode=ro")
		}
		return true, nil
	case "staged", "sync":
		return false, fmt.Errorf("mount mode %q was removed; use --mode rw (kernel writeback cache) or --mode ro", mode)
	default:
		return false, fmt.Errorf("invalid --mode %q: must be rw or ro", rawMode)
	}
}

func formatHostSocketConnError(sockPath string, err error) error {
	return fmt.Errorf(
		"failed to connect to host daemon socket %q (start storage-service with STORAGE_HOST_SOCKET and pass --host-socket or set %s): %w",
		sockPath,
		hostmount.EnvHostSocket,
		err,
	)
}

func mapHostMountError(diskID, branch, mountPoint, sockPath string, err error) error {
	if apiErr, ok := errors.AsType[*hostmount.APIError](err); ok {
		switch apiErr.Code {
		case hostmount.CodeBusy:
			return fmt.Errorf(
				"cannot mount disk %s branch %q at %q (%s); unmount the existing mount first or pass --force to preempt",
				diskID, branch, mountPoint, apiErr.Message,
			)
		case hostmount.CodeNotFound:
			return fmt.Errorf("disk %s branch %q not found: %s", diskID, branch, apiErr.Message)
		case hostmount.CodePermissionDenied:
			return fmt.Errorf("mount permission denied: %s", apiErr.Message)
		case hostmount.CodeInvalidArgument:
			if strings.Contains(strings.ToLower(apiErr.Message), "rootfs") {
				return fmt.Errorf(
					"cannot mount rootfs disk %s via POSIX FUSE; rootfs disks are opaque block devices — use `bowl blk attach` instead",
					diskID,
				)
			}
			return fmt.Errorf("invalid mount request: %s", apiErr.Message)
		default:
			return fmt.Errorf("mount failed: %s", apiErr.Message)
		}
	}
	return formatHostSocketConnError(sockPath, err)
}

func printHostMountDetail(w io.Writer, info hostmount.MountInfo) {
	mode := mountModeRW
	if info.ReadOnly {
		mode = mountModeRO
	}
	fmt.Fprintf(w, "Mount ID:   %s\n", info.MountID)
	fmt.Fprintf(w, "Disk ID:    %s\n", info.DiskID)
	fmt.Fprintf(w, "Branch:     %s\n", info.Branch)
	fmt.Fprintf(w, "Mountpoint: %s\n", info.MountPoint)
	fmt.Fprintf(w, "Mode:       %s\n", mode)
	fmt.Fprintf(w, "Direct IO:  %t\n", info.DirectIO)
	if info.Epoch > 0 {
		fmt.Fprintf(w, "Epoch:      %d\n", info.Epoch)
	}
}

func (rt *cliRuntime) runMount(cmd *cobra.Command, posArgs []string, opts *mountOptions, asJSON bool) error {
	readOnly, err := validateMountOptions(cmd, opts)
	if err != nil {
		return usageExitErr(err, false)
	}

	diskID, err := parseNonNilUUID(strings.TrimSpace(posArgs[0]), "disk-id")
	if err != nil {
		return usageExitErr(err, false)
	}

	absMP, err := filepath.Abs(posArgs[1])
	if err != nil {
		return usageExitErr(fmt.Errorf("failed to resolve mountpoint path: %w", err), false)
	}
	absMP = filepath.Clean(absMP)

	sockPath := hostmount.ResolveSocketPath(opts.hostSocket)
	client := rt.hostMountClientFn(sockPath)
	defer client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()

	info, mountErr := client.Mount(ctx, hostmount.MountRequest{
		DiskID:          diskID,
		Branch:          opts.branch,
		MountPoint:      absMP,
		ReadOnly:        readOnly,
		DirectIO:        opts.directIO,
		AllowOther:      opts.allowOther,
		Force:           opts.force,
		EnableStatsFile: opts.statsFile,
		Debug:           opts.debug,
	})
	if mountErr != nil {
		return runtimeExitErr(mapHostMountError(diskID, opts.branch, absMP, sockPath, mountErr))
	}

	if asJSON {
		if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), info); code != 0 {
			return &cliExitError{code: code, silent: true}
		}
		return nil
	}
	printHostMountDetail(cmd.OutOrStdout(), info)
	return nil
}
