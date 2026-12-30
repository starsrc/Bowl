package main

import (
	"context"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/version"
)

type Deps struct {
	Stdin       io.Reader
	Stdout      io.Writer
	Stderr      io.Writer
	Getenv      func(string) string
	SearchPaths []string
	NewClient   func(client.Options) (*client.Client, error)
}

type app struct {
	deps       Deps
	configPath string
	host       string
	socket     string
	jsonOut    bool
	quiet      bool
	enteredRun bool
}

func newRoot(deps Deps) (*app, *cobra.Command) {
	if deps.Stdin == nil {
		deps.Stdin = os.Stdin
	}
	if deps.Stdout == nil {
		deps.Stdout = os.Stdout
	}
	if deps.Stderr == nil {
		deps.Stderr = os.Stderr
	}
	customEnv := deps.Getenv != nil
	if deps.Getenv == nil {
		deps.Getenv = os.Getenv
	}
	if deps.SearchPaths == nil && !customEnv {
		deps.SearchPaths = config.DefaultSearchPaths()
	}
	if deps.NewClient == nil {
		deps.NewClient = client.New
	}

	a := &app{deps: deps}

	cmd := &cobra.Command{
		Use:           "bowl",
		Short:         "CLI for the Bowl control plane",
		Version:       version.String("bowl"),
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	cmd.SetVersionTemplate("{{.Version}}\n")

	cmd.SetIn(deps.Stdin)
	cmd.SetOut(deps.Stdout)
	cmd.SetErr(deps.Stderr)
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
		a.newVersionCmd(),
		a.newHealthCmd(),
		a.newVolumeCmd(),
		a.newLayerCmd(),
		a.newEnvCmd(),
	)

	return a, cmd
}

func Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return RunWithDeps(ctx, args, Deps{
		Stdin:       stdin,
		Stdout:      stdout,
		Stderr:      stderr,
		SearchPaths: config.DefaultSearchPaths(),
	})
}

func RunWithDeps(ctx context.Context, args []string, deps Deps) int {
	a, cmd := newRoot(deps)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(ctx)
	return handleError(a.deps.Stderr, err, a.enteredRun)
}

func (a *app) run(fn func(cmd *cobra.Command, args []string, c *client.Client) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		a.enteredRun = true
		cfg, err := a.loadConfig(cmd)
		if err != nil {
			return err
		}
		if !cmd.Flags().Changed("json") {
			a.jsonOut = cfg.Client.JSON
		}
		if !cmd.Flags().Changed("quiet") {
			a.quiet = cfg.Client.Quiet
		}
		if cmd.Flags().Changed("quiet") && a.quiet && !cmd.Flags().Changed("json") {
			a.jsonOut = false
		}
		c, err := a.buildClient(cmd, cfg)
		if err != nil {
			return err
		}
		return fn(cmd, args, c)
	}
}

func (a *app) newSingleIDRmCmd(use, short string, del func(*client.Client, context.Context, string) error) *cobra.Command {
	return &cobra.Command{
		Use:     use,
		Aliases: []string{"remove", "delete"},
		Short:   short,
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := del(c, cmd.Context(), args[0]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{"deleted": true, "id": args[0]})
			}
			return writeQuiet(a.deps.Stdout, args[0])
		}),
	}
}

func (a *app) loadConfig(cmd *cobra.Command) (config.Config, error) {
	lookup := func(key string) (string, bool) {
		val := a.deps.Getenv(key)
		if strings.TrimSpace(val) == "" {
			return "", false
		}
		return val, true
	}

	cfg, err := config.Load(config.LoadOptions{
		ConfigPath:  a.configPath,
		DisableFile: cmd.Flags().Changed("config") && a.configPath == "",
		LookupEnv:   lookup,
		SearchPaths: a.deps.SearchPaths,
	})
	if err != nil {
		return config.Config{}, usageError("%v", err)
	}
	return cfg, nil
}

func (a *app) buildClient(cmd *cobra.Command, cfg config.Config) (*client.Client, error) {
	var opts client.Options
	switch {
	case cmd.Flags().Changed("host") && strings.TrimSpace(a.host) != "":
		opts.BaseURL = normalizeHost(a.host)
	case cmd.Flags().Changed("socket") && strings.TrimSpace(a.socket) != "":
		opts.SocketPath = strings.TrimSpace(a.socket)
	case strings.TrimSpace(a.deps.Getenv("BOWL_HOST")) != "":
		opts.BaseURL = normalizeHost(a.deps.Getenv("BOWL_HOST"))
	case strings.TrimSpace(a.deps.Getenv("BOWL_SOCKET")) != "":
		opts.SocketPath = strings.TrimSpace(a.deps.Getenv("BOWL_SOCKET"))
	case strings.TrimSpace(cfg.Client.Host) != "":
		opts.BaseURL = normalizeHost(cfg.Client.Host)
	case strings.TrimSpace(cfg.Client.Socket) != "":
		opts.SocketPath = strings.TrimSpace(cfg.Client.Socket)
	case strings.TrimSpace(cfg.UnixSocket) != "":
		opts.SocketPath = strings.TrimSpace(cfg.UnixSocket)
	default:
		opts.SocketPath = config.DefaultUnixSocket
	}

	c, err := a.deps.NewClient(opts)
	if err != nil {
		return nil, usageError("%v", err)
	}
	return c, nil
}

func normalizeHost(raw string) string {
	h := strings.TrimSpace(raw)
	if h == "" {
		return ""
	}
	if !strings.Contains(h, "://") {
		return "http://" + h
	}
	return h
}
