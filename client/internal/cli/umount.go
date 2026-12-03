package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/pkg/hostmount"
)

const defaultHostUmountTimeout = 30 * time.Second

func newUmountCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		force      bool
		hostSocket string
		timeout    time.Duration
	)

	cmd := &cobra.Command{
		Use:     "umount <mountpoint>",
		Aliases: []string{"unmount"},
		Short:   "Unmount a locally mounted virtual disk via the host daemon",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, posArgs []string) error {
			return rt.runUmount(cmd, posArgs[0], force, hostSocket, timeout, rootOpts.jsonOut)
		},
	}

	flags := cmd.Flags()
	flags.BoolVarP(&force, "force", "f", false, "Force or lazy unmount a busy mountpoint")
	flags.StringVar(&hostSocket, "host-socket", "", "Host daemon Unix socket path, defaults to $BOWL_HOST_SOCKET or "+hostmount.DefaultSocketPath)
	flags.DurationVar(&timeout, "timeout", defaultHostUmountTimeout, "Timeout waiting for host daemon flush and unmount")
	return cmd
}

func mapHostUmountError(mountPoint, sockPath string, err error) error {
	if apiErr, ok := errors.AsType[*hostmount.APIError](err); ok {
		switch apiErr.Code {
		case hostmount.CodeBusy:
			return fmt.Errorf("mountpoint %q is busy (%s); close open files or retry with --force", mountPoint, apiErr.Message)
		case hostmount.CodeNotFound:
			return fmt.Errorf("mountpoint %q is not an active bowl mount tracked by the host daemon", mountPoint)
		case hostmount.CodePermissionDenied:
			return fmt.Errorf("unmount permission denied: %s", apiErr.Message)
		case hostmount.CodeInvalidArgument:
			return fmt.Errorf("invalid unmount request: %s", apiErr.Message)
		default:
			return fmt.Errorf("unmount failed: %s", apiErr.Message)
		}
	}
	return formatHostSocketConnError(sockPath, err)
}

func (rt *cliRuntime) runUmount(cmd *cobra.Command, mountpoint string, force bool, hostSocket string, timeout time.Duration, asJSON bool) error {
	if timeout <= 0 {
		return usageExitErr(fmt.Errorf("invalid --timeout %v: must be > 0", timeout), false)
	}

	absMP, err := filepath.Abs(mountpoint)
	if err != nil {
		return usageExitErr(fmt.Errorf("failed to resolve mountpoint path: %w", err), false)
	}
	absMP = filepath.Clean(absMP)

	sockPath := hostmount.ResolveSocketPath(hostSocket)
	client := rt.hostMountClientFn(sockPath)
	defer client.CloseIdleConnections()

	stderr := cmd.ErrOrStderr()
	fmt.Fprintf(stderr, "Flushing local writes and unmounting %s...\n", absMP)

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	resp, umountErr := client.Unmount(ctx, hostmount.UnmountRequest{
		MountPoint: absMP,
		Force:      force,
	})
	if umountErr != nil {
		return runtimeExitErr(mapHostUmountError(absMP, sockPath, umountErr))
	}

	if asJSON {
		if code := writeDiskJSON(cmd.OutOrStdout(), stderr, resp); code != 0 {
			return &cliExitError{code: code, silent: true}
		}
		return nil
	}
	fmt.Fprintf(stderr, "Unmounted %s (local writes flushed)\n", absMP)
	return nil
}
