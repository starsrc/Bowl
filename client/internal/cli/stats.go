package cli

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/pkg/hostmount"
)

const (
	statsFileName       = ".stats"
	statsRequestTimeout = 10 * time.Second
)

type statsOpJSON struct {
	Calls   uint64  `json:"calls"`
	Errors  uint64  `json:"errors"`
	TotalNS uint64  `json:"total_ns"`
	AvgUS   float64 `json:"avg_us"`
}

type statsJSON struct {
	MountPoint string                 `json:"mount_point"`
	ReadBytes  uint64                 `json:"read_bytes"`
	WriteBytes uint64                 `json:"write_bytes"`
	Ops        map[string]statsOpJSON `json:"ops"`
}

func newStatsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		raw        bool
		hostSocket string
		timeout    time.Duration
		adminAddr  string
	)

	cmd := &cobra.Command{
		Use:   "stats [mountpoint]",
		Short: "Show VFS statistics from a mountpoint's virtual .stats file",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, posArgs []string) error {
			return rt.runStats(cmd, posArgs, rootOpts.jsonOut, raw, hostSocket, timeout)
		},
	}

	flags := cmd.Flags()
	flags.BoolVar(&raw, "raw", false, "Output raw .stats file content")
	flags.StringVar(&hostSocket, "host-socket", "", "Host daemon Unix socket path for auto-discovery when mountpoint is omitted")
	flags.DurationVar(&timeout, "timeout", statsRequestTimeout, "Timeout for host daemon mount discovery")
	flags.StringVar(&adminAddr, "admin-addr", "", "")
	_ = flags.MarkHidden("admin-addr")
	return cmd
}

func (rt *cliRuntime) resolveStatsMountPoint(posArgs []string, hostSocket string, timeout time.Duration) (string, error) {
	if len(posArgs) == 1 {
		absMP, err := filepath.Abs(posArgs[0])
		if err != nil {
			return "", fmt.Errorf("failed to resolve mountpoint path: %w", err)
		}
		return filepath.Clean(absMP), nil
	}

	sockPath := hostmount.ResolveSocketPath(hostSocket)
	client := rt.hostMountClientFn(sockPath)
	defer client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	mounts, err := client.ListMounts(ctx)
	if err != nil {
		return "", formatHostSocketConnError(sockPath, err)
	}
	switch len(mounts) {
	case 0:
		return "", errors.New("no active bowl mounts found")
	case 1:
		return mounts[0].MountPoint, nil
	default:
		mps := make([]string, 0, len(mounts))
		for _, m := range mounts {
			mps = append(mps, m.MountPoint)
		}
		return "", fmt.Errorf("multiple active mounts found; specify a mountpoint: %s", strings.Join(mps, ", "))
	}
}

func parseVFSStats(mountPoint string, data []byte) statsJSON {
	out := statsJSON{
		MountPoint: mountPoint,
		Ops:        make(map[string]statsOpJSON),
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		switch {
		case key == "vfs.read_bytes":
			if parsed, err := strconv.ParseUint(val, 10, 64); err == nil {
				out.ReadBytes = parsed
			}
		case key == "vfs.write_bytes":
			if parsed, err := strconv.ParseUint(val, 10, 64); err == nil {
				out.WriteBytes = parsed
			}
		case strings.HasPrefix(key, "op."):
			opName := strings.TrimPrefix(key, "op.")
			var op statsOpJSON
			for field := range strings.FieldsSeq(val) {
				fk, fv, hasEq := strings.Cut(field, "=")
				if !hasEq {
					continue
				}
				switch fk {
				case "calls":
					if v, err := strconv.ParseUint(fv, 10, 64); err == nil {
						op.Calls = v
					}
				case "errors":
					if v, err := strconv.ParseUint(fv, 10, 64); err == nil {
						op.Errors = v
					}
				case "total_ns":
					if v, err := strconv.ParseUint(fv, 10, 64); err == nil {
						op.TotalNS = v
					}
				case "avg_us":
					if v, err := strconv.ParseFloat(fv, 64); err == nil {
						op.AvgUS = v
					}
				}
			}
			out.Ops[opName] = op
		}
	}
	return out
}

func (rt *cliRuntime) runStats(cmd *cobra.Command, posArgs []string, asJSON, raw bool, hostSocket string, timeout time.Duration) error {
	if cmd.Flags().Changed("admin-addr") {
		return usageExitErr(errors.New("--admin-addr was removed; bowl stats now reads <mountpoint>/.stats directly"), false)
	}
	if asJSON && raw {
		return usageExitErr(errors.New("--json and --raw cannot be used together"), false)
	}
	if timeout <= 0 {
		return usageExitErr(fmt.Errorf("invalid --timeout %v: must be > 0", timeout), false)
	}

	mountPoint, err := rt.resolveStatsMountPoint(posArgs, hostSocket, timeout)
	if err != nil {
		return runtimeExitErr(err)
	}

	statsPath := filepath.Join(mountPoint, statsFileName)
	data, err := rt.statsReadFile(statsPath)
	if err != nil {
		return runtimeExitErr(fmt.Errorf("read %q (ensure mount is active with --stats-file enabled): %w", statsPath, err))
	}

	if asJSON {
		payload := parseVFSStats(mountPoint, data)
		if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), payload); code != 0 {
			return &cliExitError{code: code, silent: true}
		}
		return nil
	}

	stdout := cmd.OutOrStdout()
	_, _ = stdout.Write(data)
	if len(data) > 0 && data[len(data)-1] != '\n' {
		fmt.Fprintln(stdout)
	}
	return nil
}
