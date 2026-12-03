package cli

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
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

func runLocalFUSEUnmount(ctx context.Context, mountPoint string, force bool) error {
	bin, err := exec.LookPath("fusermount3")
	if err != nil {
		bin, err = exec.LookPath("fusermount")
		if err != nil {
			return fmt.Errorf("local FUSE unmount requires fusermount3 or fusermount in PATH: %w", err)
		}
	}
	args := []string{"-u", mountPoint}
	if force {
		args = []string{"-uz", mountPoint}
	}
	out, runErr := exec.CommandContext(ctx, bin, args...).CombinedOutput()
	if runErr != nil {
		msg := strings.TrimSpace(string(out))
		if msg != "" {
			return fmt.Errorf("%s %s failed: %s: %w", filepath.Base(bin), strings.Join(args, " "), msg, runErr)
		}
		return fmt.Errorf("%s %s failed: %w", filepath.Base(bin), strings.Join(args, " "), runErr)
	}
	return nil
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

func (rt *cliRuntime) finishLocalFUSEUnmount(ctx context.Context, cmd *cobra.Command, targetMP string, force, asJSON bool) error {
	stderr := cmd.ErrOrStderr()
	if force {
		fmt.Fprintf(stderr, "Falling back to local FUSE lazy unmount for %s...\n", targetMP)
	} else {
		fmt.Fprintf(stderr, "Falling back to local FUSE unmount for %s...\n", targetMP)
	}
	unmountFn := rt.localFUSEUnmount
	if unmountFn == nil {
		unmountFn = runLocalFUSEUnmount
	}
	if err := unmountFn(ctx, targetMP, force); err != nil {
		return runtimeExitErr(err)
	}
	if asJSON {
		resp := hostmount.UnmountResponse{
			MountPoint: targetMP,
			Unmounted:  true,
		}
		if code := writeDiskJSON(cmd.OutOrStdout(), stderr, resp); code != 0 {
			return &cliExitError{code: code, silent: true}
		}
		return nil
	}
	if force {
		fmt.Fprintf(stderr, "Lazy-unmounted %s via local FUSE\n", targetMP)
	} else {
		fmt.Fprintf(stderr, "Unmounted %s via local FUSE\n", targetMP)
	}
	return nil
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
		apiErr, isAPI := errors.AsType[*hostmount.APIError](umountErr)
		isConnErr := !isAPI
		isNotFound := isAPI && apiErr.Code == hostmount.CodeNotFound
		explicitHostSocket := cmd.Flags().Changed("host-socket")

		if isConnErr || isNotFound {
			mpInfo, mounted, mpErr := rt.resolveMountPointInfo(absMP)
			if mpErr == nil && mounted && mpInfo.IsBowl() {
				return rt.finishLocalFUSEUnmount(ctx, cmd, mpInfo.Path, force, asJSON)
			}
			if isConnErr && !explicitHostSocket {
				if mpErr == nil && mounted && !mpInfo.IsBowl() {
					return runtimeExitErr(fmt.Errorf("mountpoint %q is mounted as %q, not a mounted bowl filesystem", absMP, mpInfo.FSType))
				}
				return rt.finishLocalFUSEUnmount(ctx, cmd, absMP, force, asJSON)
			}
		}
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
