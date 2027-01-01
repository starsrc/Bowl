package main

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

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
	createCmd.Flags().IntVar(&createReq.TimeoutSec, "timeout", 0, "Lifetime timeout in seconds")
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
				[]string{"ID", "ENV", "STATE", "HOST_IP", "INTERNET", "VCPU", "MEM_MB", "CREATED_AT", "EXPIRES_AT"},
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
		execReq api.ExecSandboxRequest
		execEnv []string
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
			Use:     "rm <id>",
			Aliases: []string{"remove", "delete", "kill"},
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
		&cobra.Command{
			Use:   "timeout <id> <duration-or-sec>",
			Short: "Update sandbox lifetime timeout",
			Args:  cobra.ExactArgs(2),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				sec, err := strconv.Atoi(args[1])
				if err != nil {
					d, dErr := time.ParseDuration(args[1])
					if dErr != nil {
						return usageError("invalid timeout %q: expected seconds or Go duration", args[1])
					}
					sec = int(d / time.Second)
				}
				if sec <= 0 {
					return usageError("timeout must be > 0")
				}
				sb, err := c.SetSandboxTimeout(cmd.Context(), args[0], sec)
				if err != nil {
					return err
				}
				return a.printSandbox(sb)
			}),
		},
		networkCmd,
		execCmd,
		metricsCmd,
	)

	return cmd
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
		{"CREATED_AT", formatTime(sb.CreatedAt)},
		{"EXPIRES_AT", formatTime(sb.ExpiresAt)},
	}
	if len(sb.Network.AllowOut) > 0 {
		rows = append(rows, [2]string{"ALLOW_OUT", strings.Join(sb.Network.AllowOut, ",")})
	}
	if len(sb.Network.DenyOut) > 0 {
		rows = append(rows, [2]string{"DENY_OUT", strings.Join(sb.Network.DenyOut, ",")})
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
