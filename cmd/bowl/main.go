package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/starsrc/bowl/internal/config"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], deps{
		stdin:       os.Stdin,
		stdout:      os.Stdout,
		stderr:      os.Stderr,
		lookupEnv:   os.LookupEnv,
		searchPaths: config.DefaultSearchPaths(),
	}))
}
