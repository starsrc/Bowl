package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/starsrc/bowl/internal/guestagent"
	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/version"
)

type mountRunnerFunc func(ctx context.Context, cfg guestfs.Config, stderr io.Writer) error

type initConfig struct {
	ControlAddr string
	DataAddr    string
	Bootstrap   guestagent.BootstrapConfig
}

type initRunnerFunc func(ctx context.Context, cfg initConfig, stderr io.Writer) error

const usageText = `Usage: bowl-guest <subcommand> [flags]

Subcommands:
  mount-fs    Mount a Bowl workspace inside the guest via FUSE
  init        Run the Bowl guest PID 1 agent runtime
  version     Print guest agent version information

Flags:
  -v, --version  Print guest agent version information
  -h, --help     Show this help message

Run 'bowl-guest mount-fs --help' or 'bowl-guest init --help' for options.
`

func main() {
	os.Exit(runMainWithDeps(os.Getpid, os.Args[1:], os.Getenv, os.Stdout, os.Stderr, guestfs.Run, runInitAgent))
}

func runMain(args []string, getenv func(string) string, stdout, stderr io.Writer, runMount mountRunnerFunc) int {
	return runMainWithDeps(os.Getpid, args, getenv, stdout, stderr, runMount, runInitAgent)
}

func runMainWithDeps(
	getpid func() int,
	args []string,
	getenv func(string) string,
	stdout, stderr io.Writer,
	runMount mountRunnerFunc,
	runInit initRunnerFunc,
) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if getpid == nil {
		getpid = os.Getpid
	}

	if getpid() == 1 {
		initArgs := args
		if len(initArgs) > 0 && initArgs[0] == "init" {
			initArgs = initArgs[1:]
		}
		return dispatchInit(initArgs, stderr, runInit)
	}

	if len(args) == 0 {
		_, _ = io.WriteString(stderr, usageText)
		return 2
	}

	first := args[0]
	var mountArgs []string
	switch {
	case first == "-h" || first == "--help":
		_, _ = io.WriteString(stdout, usageText)
		return 0
	case first == "version" || first == "-v" || first == "--version":
		if len(args) > 1 {
			fmt.Fprintf(stderr, "bowl-guest: unexpected argument %q\n\n%s", args[1], usageText)
			return 2
		}
		fmt.Fprintln(stdout, version.Format("bowl-guest"))
		return 0
	case first == "init":
		return dispatchInit(args[1:], stderr, runInit)
	case first == "mount-fs":
		mountArgs = args[1:]
	case strings.HasPrefix(first, "-"):
		mountArgs = args
	default:
		fmt.Fprintf(stderr, "bowl-guest: unknown subcommand %q\n\n%s", first, usageText)
		return 2
	}

	cfg, err := guestfs.ParseConfig(mountArgs, getenv, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "bowl-guest: %v\n", err)
		return 2
	}

	if runMount == nil {
		runMount = guestfs.Run
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runMount(ctx, cfg, stderr); err != nil {
		fmt.Fprintf(stderr, "bowl-guest: %v\n", err)
		return 1
	}
	return 0
}

func parseInitConfig(args []string, stderr io.Writer) (initConfig, error) {
	defaultCtrl := "vsock://" + strconv.FormatUint(uint64(guestproto.DefaultControlPort), 10)
	defaultData := "vsock://" + strconv.FormatUint(uint64(guestproto.DefaultDataPort), 10)

	var cfg initConfig
	fs := flag.NewFlagSet("bowl-guest init", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&cfg.ControlAddr, "control-addr", defaultCtrl, "Control channel listen address (vsock://<port>, unix://<path>, tcp://<addr>)")
	fs.StringVar(&cfg.DataAddr, "data-addr", defaultData, "Data channel listen address (vsock://<port>, unix://<path>, tcp://<addr>)")
	fs.BoolVar(&cfg.Bootstrap.SkipPseudoFS, "skip-pseudo-fs", false, "Skip mounting Linux pseudo-filesystems during bootstrap")
	fs.StringVar(&cfg.Bootstrap.WorkloadCgroupDir, "workload-cgroup-dir", "", "Cgroup v2 directory for isolating guest workloads")
	fs.BoolVar(&cfg.Bootstrap.MountOverlay, "mount-overlay", false, "Assemble OverlayFS root with detached lower ext4 FD")
	fs.StringVar(&cfg.Bootstrap.LowerSource, "lower-source", "", "RO EROFS lower block/pmem device path")
	fs.StringVar(&cfg.Bootstrap.LowerFSType, "lower-fstype", "erofs", "RO lower filesystem type")
	fs.StringVar(&cfg.Bootstrap.LowerMountDir, "lower-mount-dir", "/mnt/lower", "RO lower mount directory")
	fs.StringVar(&cfg.Bootstrap.UpperSource, "upper-source", "", "Writable ext4 upper block device path")
	fs.StringVar(&cfg.Bootstrap.UpperFSType, "upper-fstype", "ext4", "Writable upper filesystem type")
	fs.StringVar(&cfg.Bootstrap.UpperMountDir, "upper-mount-dir", "/mnt/upper", "Writable upper mount directory")
	fs.StringVar(&cfg.Bootstrap.OverlayMountDir, "overlay-mount-dir", "/mnt/root", "Assembled OverlayFS mount directory")
	fs.BoolVar(&cfg.Bootstrap.PivotRoot, "pivot-root", false, "Pivot root into assembled OverlayFS mount")

	if err := fs.Parse(args); err != nil {
		return initConfig{}, err
	}
	if fs.NArg() > 0 {
		return initConfig{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return cfg, nil
}

func dispatchInit(args []string, stderr io.Writer, runInit initRunnerFunc) int {
	cfg, err := parseInitConfig(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "bowl-guest: %v\n", err)
		return 2
	}
	if runInit == nil {
		runInit = runInitAgent
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runInit(ctx, cfg, stderr); err != nil {
		fmt.Fprintf(stderr, "bowl-guest: %v\n", err)
		return 1
	}
	return 0
}

func runInitAgent(ctx context.Context, cfg initConfig, stderr io.Writer) error {
	agent, err := guestagent.NewAgent(guestagent.AgentConfig{
		Bootstrap: cfg.Bootstrap,
		Stderr:    stderr,
	})
	if err != nil {
		return err
	}
	if bootErr := agent.Bootstrap(); bootErr != nil {
		return bootErr
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = agent.Shutdown(shutCtx)
	}()

	ctrlLn, err := guestagent.ListenAddr(cfg.ControlAddr)
	if err != nil {
		return fmt.Errorf("listen control %q: %w", cfg.ControlAddr, err)
	}
	defer func() { _ = ctrlLn.Close() }()

	dataLn, err := guestagent.ListenAddr(cfg.DataAddr)
	if err != nil {
		return fmt.Errorf("listen data %q: %w", cfg.DataAddr, err)
	}
	defer func() { _ = dataLn.Close() }()

	return agent.ServeListeners(ctx, ctrlLn, dataLn)
}
