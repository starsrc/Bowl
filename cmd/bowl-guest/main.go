package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/starsrc/bowl/internal/guestfs"
)

type mountRunnerFunc func(ctx context.Context, cfg guestfs.Config, stderr io.Writer) error

const usageText = `Usage: bowl-guest <subcommand> [flags]

Subcommands:
  mount-fs    Mount a Bowl workspace inside the guest via FUSE

Run 'bowl-guest mount-fs --help' for mount-fs options.
`

func main() {
	os.Exit(runMain(os.Args[1:], os.Getenv, os.Stdout, os.Stderr, guestfs.Run))
}

func runMain(args []string, getenv func(string) string, stdout, stderr io.Writer, runMount mountRunnerFunc) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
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
