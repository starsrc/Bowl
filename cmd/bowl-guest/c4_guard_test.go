package main

import (
	"bytes"
	"context"
	"io"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/guestfs"
)

func TestC4Step28_BowlGuest_GivenPID1_WhenInvokedWithEmptyArgs_ThenEntersInitRuntime(t *testing.T) {
	var (
		stdout, stderr bytes.Buffer
		initCalled     bool
		mountCalled    bool
		gotInitCfg     initConfig
	)
	code := runMainWithDeps(
		func() int { return 1 },
		nil,
		func(string) string { return "" },
		&stdout,
		&stderr,
		func(_ context.Context, _ guestfs.Config, _ io.Writer) error {
			mountCalled = true
			return nil
		},
		func(_ context.Context, cfg initConfig, _ io.Writer) error {
			initCalled = true
			gotInitCfg = cfg
			return nil
		},
	)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.True(t, initCalled)
	require.False(t, mountCalled)
	require.Equal(t, "vsock://512", gotInitCfg.ControlAddr)
	require.Equal(t, "vsock://513", gotInitCfg.DataAddr)
}

func TestC4Step28_BowlGuest_GivenNonPID1InitSubcommand_WhenInvoked_ThenParsesFlagsAndEntersInitRuntime(t *testing.T) {
	var (
		stdout, stderr bytes.Buffer
		initCalled     bool
		gotInitCfg     initConfig
	)
	code := runMainWithDeps(
		func() int { return 42 },
		[]string{"init", "--control-addr", "unix:///tmp/c.sock", "--data-addr", "unix:///tmp/d.sock", "--skip-pseudo-fs"},
		func(string) string { return "" },
		&stdout,
		&stderr,
		func(_ context.Context, _ guestfs.Config, _ io.Writer) error {
			t.Fatal("mount runner must not be called for init subcommand")
			return nil
		},
		func(_ context.Context, cfg initConfig, _ io.Writer) error {
			initCalled = true
			gotInitCfg = cfg
			return nil
		},
	)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.True(t, initCalled)
	require.Equal(t, "unix:///tmp/c.sock", gotInitCfg.ControlAddr)
	require.Equal(t, "unix:///tmp/d.sock", gotInitCfg.DataAddr)
	require.True(t, gotInitCfg.Bootstrap.SkipPseudoFS)

	stdout.Reset()
	stderr.Reset()
	code = runMainWithDeps(
		func() int { return 42 },
		[]string{"init", "--help"},
		func(string) string { return "" },
		&stdout,
		&stderr,
		nil,
		func(_ context.Context, _ initConfig, _ io.Writer) error {
			t.Fatal("init runner must not be called on --help")
			return nil
		},
	)
	require.Equal(t, 0, code)
}

func TestC4Step29_DepGuard_BowlGuestBinaryHasZeroForbiddenServerStorageOrComputeDeps(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "github.com/starsrc/bowl/cmd/bowl-guest")
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOOS=linux", "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go list -deps failed: %s", string(out))

	forbiddenPrefixes := []string{
		"github.com/starsrc/bowl/internal/disk",
		"github.com/starsrc/bowl/internal/blk",
		"github.com/starsrc/bowl/internal/api",
		"github.com/starsrc/bowl/internal/config",
		"github.com/starsrc/bowl/internal/computestore",
		"github.com/starsrc/bowl/internal/firecracker",
		"github.com/starsrc/bowl/internal/sandbox",
		"github.com/starsrc/bowl/internal/syncer",
		"github.com/starsrc/bowl/internal/uffd",
	}
	var forbidden []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" {
			continue
		}
		if strings.Contains(pkg, "pebble") || strings.Contains(pkg, "prometheus") {
			forbidden = append(forbidden, pkg)
			continue
		}
		for _, prefix := range forbiddenPrefixes {
			if pkg == prefix || strings.HasPrefix(pkg, prefix+"/") {
				forbidden = append(forbidden, pkg)
				break
			}
		}
	}
	require.Empty(t, forbidden, "cmd/bowl-guest must remain a thin guest binary without server/storage/compute deps")
}
