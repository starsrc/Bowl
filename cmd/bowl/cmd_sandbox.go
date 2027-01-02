package main

import (
	"context"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newSandboxCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "sandbox",
		Aliases: []string{"sb"},
		Short:   "Manage Firecracker microVM sandboxes",
	}

	var (
		createReq           api.CreateSandboxRequest
		createIdleTimeout   string
		createOnTimeout     string
		createAutoResume    bool
		createEnv           []string
		createMeta          []string
		createAllowInternet bool
		createAllowOut      []string
		createDenyOut       []string
		idempotencyKey      string
	)
	createCmd := &cobra.Command{
		Use:   "create <env[:version]>",
		Short: "Create and start a sandbox from an environment",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			createReq.EnvName, createReq.EnvVersion, _ = strings.Cut(args[0], ":")
			if cmd.Flags().Changed("idle-timeout") {
				createReq.IdleTimeout = &createIdleTimeout
			}
			if cmd.Flags().Changed("on-timeout") || cmd.Flags().Changed("auto-resume") {
				createReq.Lifecycle = &api.SandboxLifecyclePolicy{
					OnTimeout:  createOnTimeout,
					AutoResume: createAutoResume,
				}
			}
			var err error
			if createReq.Env, err = parseKVFlags(createEnv, "--env"); err != nil {
				return err
			}
			if createReq.Metadata, err = parseKVFlags(createMeta, "--metadata"); err != nil {
				return err
			}
			if cmd.Flags().Changed("allow-internet") || len(createAllowOut) > 0 || len(createDenyOut) > 0 {
				createReq.Network = &api.SandboxNetworkPolicy{
					AllowInternetAccess: createAllowInternet,
					AllowOut:            createAllowOut,
					DenyOut:             createDenyOut,
				}
			}
			sb, err := c.CreateSandbox(cmd.Context(), createReq, idempotencyKey)
			if err != nil {
				return err
			}
			return a.printSandbox(sb)
		}),
	}
	createCmd.Flags().IntVar(&createReq.VCPU, "vcpu", 0, "vCPU count")
	createCmd.Flags().IntVar(&createReq.MemoryMB, "memory-mb", 0, "Memory in MiB")
	createCmd.Flags().Int64Var(&createReq.RootfsSizeBytes, "rootfs-size", 0, "Rootfs size in bytes")
	createCmd.Flags().StringVar(&createReq.TTL, "ttl", "", "Maximum sandbox lifetime (e.g. 1h, 30m)")
	createCmd.Flags().StringVar(&createIdleTimeout, "idle-timeout", "", "Idle auto-stop timeout (default 5m; 0s disables)")
	createCmd.Flags().StringVar(&createOnTimeout, "on-timeout", "", "Action on TTL/idle timeout: kill or pause (default kill)")
	createCmd.Flags().BoolVar(&createAutoResume, "auto-resume", false, "Automatically resume sandbox on incoming runtime requests")
	createCmd.Flags().StringArrayVar(&createEnv, "env", nil, "Environment variable k=v (repeatable)")
	createCmd.Flags().StringArrayVar(&createMeta, "metadata", nil, "Metadata label k=v (repeatable)")
	createCmd.Flags().BoolVar(&createAllowInternet, "allow-internet", false, "Allow outbound internet access")
	createCmd.Flags().StringSliceVar(&createAllowOut, "allow-out", nil, "Allowed outbound CIDR, domain, or host:port:tcp|udp (repeatable/comma-separated)")
	createCmd.Flags().StringSliceVar(&createDenyOut, "deny-out", nil, "Denied outbound IPv4/CIDR (repeatable/comma-separated)")
	createCmd.Flags().StringVar(&idempotencyKey, "idempotency-key", "", "Optional Idempotency-Key header")

	var (
		listStates []string
		listEnv    string
		listMeta   []string
	)
	lsCmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List sandboxes",
		Args:    cobra.NoArgs,
		RunE: a.exec(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			meta, err := parseKVFlags(listMeta, "--metadata")
			if err != nil {
				return err
			}
			items, err := c.ListSandboxes(cmd.Context(), client.ListSandboxesOptions{
				States:   listStates,
				Env:      listEnv,
				Metadata: meta,
			})
			if err != nil {
				return err
			}
			return writeListOutput(
				a, items,
				func(s api.SandboxInfo) string { return s.ID },
				[]string{"ID", "ENV", "STATE", "HOST_IP", "INTERNET", "VCPU", "MEM_MB", "CREATED_AT", "IDLE_TIMEOUT", "EXPIRES_AT"},
				func(s api.SandboxInfo) []string {
					return []string{
						s.ID,
						s.EnvName + ":" + s.EnvVersion,
						s.State,
						dash(s.HostIP),
						strconv.FormatBool(s.Network.AllowInternetAccess),
						strconv.Itoa(s.VCPU),
						strconv.Itoa(s.MemoryMB),
						formatTime(s.CreatedAt),
						dash(s.IdleTimeout),
						formatTime(s.ExpiresAt),
					}
				},
			)
		}),
	}
	lsCmd.Flags().StringSliceVar(&listStates, "state", nil, "Filter by state (repeatable/comma-separated)")
	lsCmd.Flags().StringVar(&listEnv, "env", "", "Filter by environment name")
	lsCmd.Flags().StringArrayVar(&listMeta, "metadata", nil, "Filter by metadata k=v (repeatable)")

	var (
		execReq    api.ExecSandboxRequest
		execEnv    []string
		execStream bool
		execBG     bool
	)
	execCmd := &cobra.Command{
		Use:   "exec <id> [--cmd <shell-cmd> | -- <args...>]",
		Short: "Execute a command inside a running sandbox",
		Args:  cobra.MinimumNArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			execReq.Args = args[1:]
			var err error
			if execReq.Env, err = parseKVFlags(execEnv, "--env"); err != nil {
				return err
			}
			if execBG || execStream {
				cmdReq := api.StartCommandRequest{
					Cmd:        execReq.Cmd,
					Args:       execReq.Args,
					Env:        execReq.Env,
					Cwd:        execReq.Cwd,
					User:       execReq.User,
					TimeoutSec: execReq.TimeoutSec,
				}
				if execBG {
					proc, err := c.StartCommand(cmd.Context(), args[0], cmdReq)
					if err != nil {
						return err
					}
					return a.writeKV(proc, strconv.Itoa(proc.PID), [][2]string{
						{"PID", strconv.Itoa(proc.PID)},
						{"CMD", proc.Cmd},
						{"RUNNING", strconv.FormatBool(proc.Running)},
					})
				}
				return a.consumeCommandStream(func(onEvent func(api.CommandEvent) error) error {
					return c.StreamCommand(cmd.Context(), args[0], cmdReq, onEvent)
				})
			}
			resp, err := c.ExecSandbox(cmd.Context(), args[0], execReq)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.stdout, resp)
			}
			if _, err := io.WriteString(a.deps.stdout, resp.Stdout); err != nil {
				return err
			}
			if !a.quiet && resp.Stderr != "" {
				if _, err := io.WriteString(a.deps.stderr, resp.Stderr); err != nil {
					return err
				}
			}
			if resp.ExitCode != 0 {
				return exitCodeErr{code: resp.ExitCode}
			}
			return nil
		}),
	}
	execCmd.Flags().StringVar(&execReq.Cmd, "cmd", "", "Shell command string (/bin/sh -c)")
	execCmd.Flags().StringArrayVar(&execEnv, "env", nil, "Environment variable k=v (repeatable)")
	execCmd.Flags().StringVar(&execReq.Cwd, "cwd", "", "Working directory")
	execCmd.Flags().StringVar(&execReq.User, "user", "", "User name or uid[:gid]")
	execCmd.Flags().IntVar(&execReq.TimeoutSec, "timeout", 0, "Command timeout in seconds")
	execCmd.Flags().BoolVar(&execStream, "stream", false, "Stream stdout/stderr in real time")
	execCmd.Flags().BoolVarP(&execBG, "background", "b", false, "Run command in background and return PID")

	psCmd := &cobra.Command{
		Use:   "ps <id>",
		Short: "List managed commands and PTYs in a sandbox",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			items, err := c.ListCommands(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return writeListOutput(
				a, items,
				func(p api.ProcessInfo) string { return strconv.Itoa(p.PID) },
				[]string{"PID", "RUNNING", "EXIT_CODE", "CMD"},
				func(p api.ProcessInfo) []string {
					code := "-"
					if p.ExitCode != nil {
						code = strconv.Itoa(*p.ExitCode)
					}
					return []string{
						strconv.Itoa(p.PID),
						strconv.FormatBool(p.Running),
						code,
						p.Cmd,
					}
				},
			)
		}),
	}

	attachCmd := &cobra.Command{
		Use:   "attach <id> <pid>",
		Short: "Attach to a managed command output stream",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			pid, err := strconv.Atoi(args[1])
			if err != nil || pid <= 0 {
				return usageError("invalid pid %q", args[1])
			}
			return a.consumeCommandStream(func(onEvent func(api.CommandEvent) error) error {
				return c.AttachCommand(cmd.Context(), args[0], pid, onEvent)
			})
		}),
	}

	var killSignal string
	killCmd := &cobra.Command{
		Use:   "kill <id> <pid>",
		Short: "Send a signal to a managed command or PTY",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			pid, err := strconv.Atoi(args[1])
			if err != nil || pid <= 0 {
				return usageError("invalid pid %q", args[1])
			}
			return c.KillCommand(cmd.Context(), args[0], pid, killSignal)
		}),
	}
	killCmd.Flags().StringVar(&killSignal, "signal", "", "Signal name or number (default: SIGKILL)")

	var (
		ptyReq api.CreatePTYRequest
		ptyEnv []string
	)
	ptyCmd := &cobra.Command{
		Use:   "pty <id> [-- <args...>]",
		Short: "Start and attach to an interactive PTY session",
		Args:  cobra.MinimumNArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ptyReq.Args = args[1:]
			var err error
			if ptyReq.Env, err = parseKVFlags(ptyEnv, "--env"); err != nil {
				return err
			}
			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()

			var pid atomic.Int64
			ttyCols, ttyRows, restore := setupLocalTTY(ctx, a.deps.stdin, func(cols, rows uint16) {
				if p := int(pid.Load()); p > 0 {
					_ = c.ResizePTY(ctx, args[0], p, cols, rows)
				}
			})
			defer restore()
			if ptyReq.Cols == 0 {
				ptyReq.Cols = ttyCols
			}
			if ptyReq.Rows == 0 {
				ptyReq.Rows = ttyRows
			}

			proc, err := c.CreatePTY(ctx, args[0], ptyReq)
			if err != nil {
				return err
			}
			pid.Store(int64(proc.PID))
			ws, err := c.DialPTY(ctx, args[0], proc.PID)
			if err != nil {
				return err
			}
			defer ws.Close()

			go func() {
				_, _ = io.Copy(ws, a.deps.stdin)
			}()
			_, _ = io.Copy(a.deps.stdout, ws)
			return nil
		}),
	}
	ptyCmd.Flags().StringVar(&ptyReq.Cmd, "cmd", "", "Shell command string (/bin/sh -c)")
	ptyCmd.Flags().StringArrayVar(&ptyEnv, "env", nil, "Environment variable k=v (repeatable)")
	ptyCmd.Flags().StringVar(&ptyReq.Cwd, "cwd", "", "Working directory")
	ptyCmd.Flags().StringVar(&ptyReq.User, "user", "", "User name or uid[:gid]")
	ptyCmd.Flags().Uint16Var(&ptyReq.Cols, "cols", 0, "Terminal columns")
	ptyCmd.Flags().Uint16Var(&ptyReq.Rows, "rows", 0, "Terminal rows")

	var (
		metricsStart int64
		metricsEnd   int64
		metricsIDs   []string
	)
	metricsCmd := &cobra.Command{
		Use:   "metrics [id]",
		Short: "Query sandbox resource metrics",
		Args:  cobra.MaximumNArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if len(metricsIDs) > 0 && len(args) == 0 {
				batch, err := c.BatchSandboxMetrics(cmd.Context(), metricsIDs)
				if err != nil {
					return err
				}
				if a.jsonOut {
					return writeJSON(a.deps.stdout, batch)
				}
				ids := slices.Sorted(maps.Keys(batch))
				return writeListOutput(
					a, ids,
					func(id string) string { return id },
					[]string{"ID", "TIMESTAMP", "CPU%", "MEM_USED", "MEM_TOTAL", "DISK_USED", "HOST_RSS", "COW_DELTA", "OOM_KILLS"},
					func(id string) []string {
						p := batch[id]
						return []string{
							id,
							dash(p.Timestamp),
							fmt.Sprintf("%.1f", p.CPUUsedPct),
							strconv.FormatInt(p.MemUsed, 10),
							strconv.FormatInt(p.MemTotal, 10),
							strconv.FormatInt(p.DiskUsed, 10),
							strconv.FormatInt(p.HostMemRSS, 10),
							strconv.FormatInt(p.CoWDeltaBytes, 10),
							strconv.FormatUint(p.GuestOOMKills, 10),
						}
					},
				)
			}
			if len(args) != 1 || len(metricsIDs) > 0 {
				return usageError("specify either <id> or --ids")
			}
			points, err := c.SandboxMetrics(cmd.Context(), args[0], metricsStart, metricsEnd)
			if err != nil {
				return err
			}
			return writeListOutput(
				a, points,
				func(p api.SandboxMetricPoint) string { return strconv.FormatInt(p.TimestampUnix, 10) },
				[]string{"TIMESTAMP", "CPU%", "MEM_USED", "MEM_TOTAL", "DISK_USED", "HOST_RSS", "COW_DELTA", "OOM_KILLS"},
				func(p api.SandboxMetricPoint) []string {
					return []string{
						dash(p.Timestamp),
						fmt.Sprintf("%.1f", p.CPUUsedPct),
						strconv.FormatInt(p.MemUsed, 10),
						strconv.FormatInt(p.MemTotal, 10),
						strconv.FormatInt(p.DiskUsed, 10),
						strconv.FormatInt(p.HostMemRSS, 10),
						strconv.FormatInt(p.CoWDeltaBytes, 10),
						strconv.FormatUint(p.GuestOOMKills, 10),
					}
				},
			)
		}),
	}
	metricsCmd.Flags().Int64Var(&metricsStart, "start", 0, "Start Unix timestamp (seconds)")
	metricsCmd.Flags().Int64Var(&metricsEnd, "end", 0, "End Unix timestamp (seconds)")
	metricsCmd.Flags().StringSliceVar(&metricsIDs, "ids", nil, "Batch query latest metrics for sandbox IDs")

	var (
		netAllowInternet bool
		netAllowOut      []string
		netDenyOut       []string
	)
	networkCmd := &cobra.Command{
		Use:   "network <id>",
		Short: "Replace sandbox egress network policy",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if !cmd.Flags().Changed("allow-internet") {
				return usageError("--allow-internet is required (true or false)")
			}
			sb, err := c.UpdateSandboxNetwork(cmd.Context(), args[0], api.UpdateSandboxNetworkRequest{
				AllowInternetAccess: &netAllowInternet,
				AllowOut:            netAllowOut,
				DenyOut:             netDenyOut,
			})
			if err != nil {
				return err
			}
			return a.printSandbox(sb)
		}),
	}
	networkCmd.Flags().BoolVar(&netAllowInternet, "allow-internet", false, "Allow outbound internet access (required)")
	networkCmd.Flags().StringSliceVar(&netAllowOut, "allow-out", nil, "Allowed outbound CIDR, domain, or host:port:tcp|udp (repeatable/comma-separated)")
	networkCmd.Flags().StringSliceVar(&netDenyOut, "deny-out", nil, "Denied outbound IPv4/CIDR (repeatable/comma-separated)")

	sshKeyCmd := &cobra.Command{
		Use:   "ssh-key",
		Short: "Manage authorized SSH public keys for a sandbox",
	}
	var sshKeyFile string
	sshKeyAddCmd := &cobra.Command{
		Use:   "add <sandbox-id> [public-key]",
		Short: "Authorize an SSH public key for a sandbox",
		Args:  cobra.RangeArgs(1, 2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			var pubKey string
			switch {
			case sshKeyFile != "" && len(args) == 2:
				return usageError("specify either [public-key] or --file")
			case sshKeyFile != "":
				raw, err := os.ReadFile(sshKeyFile)
				if err != nil {
					return err
				}
				pubKey = strings.TrimSpace(string(raw))
			case len(args) == 2:
				pubKey = args[1]
			default:
				return usageError("public-key argument or --file is required")
			}
			key, err := c.AddSandboxSSHKey(cmd.Context(), args[0], pubKey)
			if err != nil {
				return err
			}
			return a.writeKV(key, key.ID, [][2]string{
				{"ID", key.ID},
				{"FINGERPRINT", key.Fingerprint},
				{"PUBLIC_KEY", key.PublicKey},
				{"CREATED_AT", formatTime(key.CreatedAt)},
			})
		}),
	}
	sshKeyAddCmd.Flags().StringVarP(&sshKeyFile, "file", "f", "", "Read SSH public key from file")
	sshKeyCmd.AddCommand(
		sshKeyAddCmd,
		&cobra.Command{
			Use:     "ls <sandbox-id>",
			Aliases: []string{"list"},
			Short:   "List authorized SSH public keys for a sandbox",
			Args:    cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				keys, err := c.ListSandboxSSHKeys(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return writeListOutput(
					a, keys,
					func(k api.SandboxSSHKeyInfo) string { return k.ID },
					[]string{"ID", "FINGERPRINT", "CREATED_AT"},
					func(k api.SandboxSSHKeyInfo) []string {
						return []string{k.ID, k.Fingerprint, formatTime(k.CreatedAt)}
					},
				)
			}),
		},
		&cobra.Command{
			Use:     "rm <sandbox-id> <key-id>",
			Aliases: []string{"remove", "delete"},
			Short:   "Revoke an authorized SSH public key from a sandbox",
			Args:    cobra.ExactArgs(2),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				if err := c.DeleteSandboxSSHKey(cmd.Context(), args[0], args[1]); err != nil {
					return err
				}
				if a.jsonOut {
					return writeJSON(a.deps.stdout, map[string]any{"deleted": true, "id": args[1]})
				}
				_, err := fmt.Fprintln(a.deps.stdout, args[1])
				return err
			}),
		},
	)

	var snapshotReq api.SnapshotSandboxRequest
	snapshotCmd := &cobra.Command{
		Use:   "snapshot <id>",
		Short: "Capture a sandbox snapshot and publish it as an immutable environment version",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ver, err := c.SnapshotSandbox(cmd.Context(), args[0], snapshotReq)
			if err != nil {
				return err
			}
			return a.printEnvVersion(ver)
		}),
	}
	snapshotCmd.Flags().StringVar(&snapshotReq.EnvName, "env", "", "Target environment name (defaults to sandbox env)")
	snapshotCmd.Flags().StringVar(&snapshotReq.EnvVersion, "version", "", "Target environment version (defaults to snap-<id>)")

	rollbackCmd := &cobra.Command{
		Use:   "rollback <id> <env[:version]>",
		Short: "Reset a sandbox in-place to a target environment golden snapshot",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			envName, envVersion, _ := strings.Cut(args[1], ":")
			sb, err := c.RollbackSandbox(cmd.Context(), args[0], api.RollbackSandboxRequest{
				EnvName:    envName,
				EnvVersion: envVersion,
			})
			if err != nil {
				return err
			}
			return a.printSandbox(sb)
		}),
	}

	cmd.AddCommand(
		createCmd,
		lsCmd,
		&cobra.Command{
			Use:     "get <id>",
			Aliases: []string{"inspect"},
			Short:   "Inspect a sandbox",
			Args:    cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				sb, err := c.GetSandbox(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return a.printSandbox(sb)
			}),
		},
		&cobra.Command{
			Use:   "pause <id>",
			Short: "Pause a running sandbox and seal its private instance state",
			Args:  cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				sb, err := c.PauseSandbox(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return a.printSandbox(sb)
			}),
		},
		&cobra.Command{
			Use:   "resume <id>",
			Short: "Resume a paused sandbox from its private instance state",
			Args:  cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				sb, err := c.ResumeSandbox(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return a.printSandbox(sb)
			}),
		},
		snapshotCmd,
		rollbackCmd,
		&cobra.Command{
			Use:     "rm <id>",
			Aliases: []string{"remove", "delete"},
			Short:   "Stop and remove a sandbox",
			Args:    cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				if err := c.DeleteSandbox(cmd.Context(), args[0]); err != nil {
					return err
				}
				if a.jsonOut {
					return writeJSON(a.deps.stdout, map[string]any{"deleted": true, "id": args[0]})
				}
				_, err := fmt.Fprintln(a.deps.stdout, args[0])
				return err
			}),
		},
		networkCmd,
		sshKeyCmd,
		execCmd,
		psCmd,
		attachCmd,
		killCmd,
		ptyCmd,
		metricsCmd,
	)

	return cmd
}

func (a *app) consumeCommandStream(run func(func(api.CommandEvent) error) error) error {
	exitCode := 0
	err := run(func(ev api.CommandEvent) error {
		if a.jsonOut {
			return writeJSON(a.deps.stdout, ev)
		}
		switch ev.Type {
		case api.CommandEventStdout:
			_, err := io.WriteString(a.deps.stdout, ev.Data)
			return err
		case api.CommandEventStderr:
			if !a.quiet {
				_, err := io.WriteString(a.deps.stderr, ev.Data)
				return err
			}
		case api.CommandEventExit:
			if ev.ExitCode != nil {
				exitCode = *ev.ExitCode
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if exitCode != 0 {
		return exitCodeErr{code: exitCode}
	}
	return nil
}

func (a *app) printSandbox(sb api.SandboxInfo) error {
	rows := [][2]string{
		{"ID", sb.ID},
		{"ENV", sb.EnvName + ":" + sb.EnvVersion},
		{"STATE", sb.State},
		{"HOST_IP", dash(sb.HostIP)},
		{"ALLOW_INTERNET", strconv.FormatBool(sb.Network.AllowInternetAccess)},
		{"VCPU", strconv.Itoa(sb.VCPU)},
		{"MEMORY_MB", strconv.Itoa(sb.MemoryMB)},
		{"ROOTFS_SIZE_BYTES", strconv.FormatInt(sb.RootfsSizeBytes, 10)},
		{"TTL", dash(sb.TTL)},
		{"IDLE_TIMEOUT", dash(sb.IdleTimeout)},
		{"ON_TIMEOUT", dash(sb.Lifecycle.OnTimeout)},
		{"AUTO_RESUME", strconv.FormatBool(sb.Lifecycle.AutoResume)},
		{"CREATED_AT", formatTime(sb.CreatedAt)},
		{"LAST_ACTIVE_AT", formatTime(sb.LastActiveAt)},
		{"PAUSED_AT", formatTime(sb.PausedAt)},
		{"EXPIRES_AT", formatTime(sb.ExpiresAt)},
	}
	if len(sb.Network.AllowOut) > 0 {
		rows = append(rows, [2]string{"ALLOW_OUT", strings.Join(sb.Network.AllowOut, ",")})
	}
	if len(sb.Network.DenyOut) > 0 {
		rows = append(rows, [2]string{"DENY_OUT", strings.Join(sb.Network.DenyOut, ",")})
	}
	if sb.AccessToken != "" {
		rows = append(rows, [2]string{"ACCESS_TOKEN", sb.AccessToken})
	}
	if sb.ErrorReason != "" {
		rows = append(rows, [2]string{"ERROR_REASON", sb.ErrorReason})
	}
	return a.writeKV(sb, sb.ID, rows)
}

func parseKVFlags(items []string, flagName string) (map[string]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(items))
	for _, item := range items {
		k, v, ok := strings.Cut(item, "=")
		if !ok || k == "" {
			return nil, usageError("%s must be key=value, got %q", flagName, item)
		}
		out[k] = v
	}
	return out, nil
}
