package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/pkg/version"
)

const (
	exitOK       = 0
	exitGeneral  = 1
	exitUsage    = 2
	exitNotFound = 3
	exitConflict = 4
)

type deps struct {
	stdin       io.Reader
	stdout      io.Writer
	stderr      io.Writer
	lookupEnv   func(string) (string, bool)
	searchPaths []string
}

type app struct {
	deps       deps
	configPath string
	host       string
	socket     string
	jsonOut    bool
	quiet      bool
	enteredRun bool
}

type usageErr struct {
	err error
}

func (e usageErr) Error() string { return e.err.Error() }

type exitCodeErr struct {
	code int
}

func (e exitCodeErr) Error() string { return fmt.Sprintf("exit status %d", e.code) }

func usageError(format string, args ...any) error {
	return usageErr{err: fmt.Errorf(format, args...)}
}

func run(ctx context.Context, args []string, d deps) int {
	a := &app{deps: d}

	cmd := &cobra.Command{
		Use:           "bowl",
		Short:         "CLI for the Bowl control plane",
		Version:       version.String("bowl"),
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	cmd.SetVersionTemplate("{{.Version}}\n")
	cmd.SetIn(d.stdin)
	cmd.SetOut(d.stdout)
	cmd.SetErr(d.stderr)
	cmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return usageError("%v", err)
	})

	pf := cmd.PersistentFlags()
	pf.StringVarP(&a.configPath, "config", "c", "", "Path to YAML config file (env: BOWL_CONFIG)")
	pf.StringVar(&a.host, "host", "", "Control plane HTTP/HTTPS base URL (env: BOWL_HOST)")
	pf.StringVar(&a.socket, "socket", "", "Control plane Unix domain socket path (env: BOWL_SOCKET, default: "+config.DefaultUnixSocket+")")
	pf.BoolVar(&a.jsonOut, "json", false, "Output raw JSON (env: BOWL_JSON)")
	pf.BoolVarP(&a.quiet, "quiet", "q", false, "Output primary IDs/names only (env: BOWL_QUIET)")

	cmd.AddCommand(
		&cobra.Command{
			Use:   "version",
			Short: "Show bowl CLI version",
			Args:  cobra.NoArgs,
			RunE: func(_ *cobra.Command, _ []string) error {
				info := version.Get()
				return a.writeKV(info, info.Version, [][2]string{
					{"VERSION", info.Version},
					{"COMMIT", dash(info.Commit)},
					{"DATE", dash(info.Date)},
					{"GO_VERSION", info.GoVersion},
					{"PLATFORM", info.Platform},
				})
			},
		},
		&cobra.Command{
			Use:   "health",
			Short: "Check control plane health",
			Args:  cobra.NoArgs,
			RunE: a.exec(func(cmd *cobra.Command, _ []string, c *client.Client) error {
				resp, err := c.Health(cmd.Context())
				if err != nil {
					return err
				}
				rows := [][2]string{{"STATUS", dash(resp.Status)}}
				if resp.Version != "" {
					rows = append(rows, [2]string{"VERSION", resp.Version})
				}
				rows = append(rows, [2]string{"DATABASE", dash(resp.Database)})
				if resp.DBPool != nil {
					rows = append(rows, [2]string{
						"DB_POOL",
						fmt.Sprintf("acquired=%d idle=%d total=%d max=%d empty_acquire=%d",
							resp.DBPool.AcquiredConns,
							resp.DBPool.IdleConns,
							resp.DBPool.TotalConns,
							resp.DBPool.MaxConns,
							resp.DBPool.EmptyAcquire,
						),
					})
				}
				return a.writeKV(resp, resp.Status, rows)
			}),
		},
		a.newVolumeCmd(),
		a.newLayerCmd(),
		a.newEnvCmd(),
		a.newSandboxCmd(),
	)

	cmd.SetArgs(args)
	err := cmd.ExecuteContext(ctx)
	if err == nil {
		return exitOK
	}
	if ec, ok := errors.AsType[exitCodeErr](err); ok {
		return ec.code
	}
	if _, ok := errors.AsType[usageErr](err); ok {
		fmt.Fprintf(d.stderr, "bowl: %s\n", err)
		return exitUsage
	}
	if apiErr, ok := errors.AsType[*client.APIError](err); ok {
		fmt.Fprintf(d.stderr, "bowl: %s\n", apiErr)
		for _, c := range apiErr.Conflicts {
			if c.Reason != "" {
				fmt.Fprintf(d.stderr, "conflict: %s (%s)\n", c.Path, c.Reason)
			} else {
				fmt.Fprintf(d.stderr, "conflict: %s\n", c.Path)
			}
		}
		switch apiErr.StatusCode {
		case http.StatusBadRequest:
			return exitUsage
		case http.StatusNotFound:
			return exitNotFound
		case http.StatusConflict:
			return exitConflict
		default:
			return exitGeneral
		}
	}
	fmt.Fprintf(d.stderr, "bowl: %s\n", err)
	if !a.enteredRun {
		return exitUsage
	}
	return exitGeneral
}

func (a *app) exec(fn func(cmd *cobra.Command, args []string, c *client.Client) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		a.enteredRun = true
		cfg, err := config.Load(config.LoadOptions{
			ConfigPath:  a.configPath,
			DisableFile: cmd.Flags().Changed("config") && a.configPath == "",
			LookupEnv:   a.deps.lookupEnv,
			SearchPaths: a.deps.searchPaths,
		})
		if err != nil {
			return usageError("%v", err)
		}
		if !cmd.Flags().Changed("json") {
			a.jsonOut = cfg.Client.JSON
		}
		if !cmd.Flags().Changed("quiet") {
			a.quiet = cfg.Client.Quiet
		}
		if a.jsonOut && a.quiet {
			return usageError("cannot specify both --json and --quiet")
		}

		if a.host != "" && a.socket != "" {
			return usageError("cannot specify both --host and --socket")
		}
		var opts client.Options
		switch {
		case a.host != "":
			opts.BaseURL = a.host
		case a.socket != "":
			opts.SocketPath = a.socket
		case cfg.Client.Host != "" && cfg.Client.Socket != "":
			return usageError("cannot specify both client.host and client.socket")
		case cfg.Client.Host != "":
			opts.BaseURL = cfg.Client.Host
		case cfg.Client.Socket != "":
			opts.SocketPath = cfg.Client.Socket
		default:
			opts.SocketPath = cfg.UnixSocket
		}

		c, err := client.New(opts)
		if err != nil {
			return usageError("%v", err)
		}
		return fn(cmd, args, c)
	}
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func (a *app) writeKV(v any, quietVal string, pairs [][2]string) error {
	if a.jsonOut {
		return writeJSON(a.deps.stdout, v)
	}
	if a.quiet {
		_, err := fmt.Fprintln(a.deps.stdout, quietVal)
		return err
	}
	tw := tabwriter.NewWriter(a.deps.stdout, 0, 0, 2, ' ', 0)
	for _, pair := range pairs {
		if _, err := fmt.Fprintf(tw, "%s\t%s\n", pair[0], pair[1]); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func writeListOutput[T any](a *app, items []T, quietID func(T) string, headers []string, row func(T) []string) error {
	if a.jsonOut {
		return writeJSON(a.deps.stdout, items)
	}
	if a.quiet {
		for _, item := range items {
			if _, err := fmt.Fprintln(a.deps.stdout, quietID(item)); err != nil {
				return err
			}
		}
		return nil
	}
	tw := tabwriter.NewWriter(a.deps.stdout, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, strings.Join(headers, "\t")); err != nil {
		return err
	}
	for _, item := range items {
		if _, err := fmt.Fprintln(tw, strings.Join(row(item), "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
