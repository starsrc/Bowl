package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/version"
)

func TestC1Step4_BowlGuest_GivenEmptyArgsOrUnknownSubcommand_ThenPrintsUsageToStderrAndExits2(t *testing.T) {
	cases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{name: "empty_args", args: nil},
		{name: "unknown_subcommand", args: []string{"unknown"}},
		{name: "bare_positional_path_not_raw_flag", args: []string{"/mnt/work"}, env: map[string]string{"BOWL_WSCHAN_ENDPOINT": "unix:///tmp/ws.sock"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			called := false
			getenv := func(k string) string { return tc.env[k] }
			code := runMain(tc.args, getenv, &stdout, &stderr, func(_ context.Context, _ guestfs.Config, _ io.Writer) error {
				called = true
				return nil
			})
			require.Equal(t, 2, code)
			require.False(t, called)
			require.Empty(t, stdout.String())
			require.Contains(t, stderr.String(), "Usage: bowl-guest")
			require.Contains(t, stderr.String(), "mount-fs")
			if len(tc.args) > 0 {
				require.Contains(t, stderr.String(), "bowl-guest:")
			}
		})
	}
}

func TestC1Step4_BowlGuest_GivenHelpFlags_ThenPrintsUsageAndExits0(t *testing.T) {
	for _, helpArgs := range [][]string{
		{"-h"},
		{"--help"},
		{"mount-fs", "-h"},
		{"mount-fs", "--help"},
	} {
		t.Run(helpArgs[0], func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			called := false
			code := runMain(helpArgs, func(string) string { return "" }, &stdout, &stderr, func(_ context.Context, _ guestfs.Config, _ io.Writer) error {
				called = true
				return nil
			})
			require.Equal(t, 0, code)
			require.False(t, called)
			combined := stdout.String() + stderr.String()
			require.Contains(t, combined, "bowl-guest")
			require.Contains(t, combined, "mount-fs")
		})
	}
}

func TestC1Step4_BowlGuest_GivenMountFSAndRawFlags_ThenDispatchesToGuestFSRunner(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{
			name: "formal_mount_fs_subcommand",
			args: []string{"mount-fs", "--endpoint", "unix:///tmp/ws.sock", "--mode", "ro", "/mnt/work"},
		},
		{
			name: "restricted_raw_flags_double_dash",
			args: []string{"--endpoint", "unix:///tmp/ws.sock", "--mode", "ro", "/mnt/work"},
		},
		{
			name: "restricted_raw_flags_single_dash",
			args: []string{"-endpoint", "unix:///tmp/ws.sock", "-mode", "ro", "/mnt/work"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				stdout, stderr bytes.Buffer
				gotCfg         guestfs.Config
				called         bool
			)
			code := runMain(tc.args, func(string) string { return "" }, &stdout, &stderr, func(_ context.Context, cfg guestfs.Config, _ io.Writer) error {
				called = true
				gotCfg = cfg
				return nil
			})
			require.Equal(t, 0, code, "stderr=%s", stderr.String())
			require.True(t, called)
			require.Equal(t, "unix:///tmp/ws.sock", gotCfg.Endpoint)
			require.Equal(t, "/mnt/work", gotCfg.MountPoint)
			require.True(t, gotCfg.ReadOnly)
		})
	}
}

func TestC1Step4_BowlGuest_GivenInvalidMountFSFlagsOrRunnerError_ThenUsesBowlGuestPrefixAndExpectedExitCode(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runMain([]string{"mount-fs", "--unknown-flag"}, func(string) string { return "" }, &stdout, &stderr, func(_ context.Context, _ guestfs.Config, _ io.Writer) error {
		t.Fatal("runner must not be called on flag parse error")
		return nil
	})
	require.Equal(t, 2, code)
	require.Contains(t, stderr.String(), "bowl-guest:")

	stdout.Reset()
	stderr.Reset()
	code = runMain([]string{"mount-fs", "--endpoint", "unix:///tmp/ws.sock", "/mnt/work"}, func(string) string { return "" }, &stdout, &stderr, func(_ context.Context, _ guestfs.Config, _ io.Writer) error {
		return errors.New("boom")
	})
	require.Equal(t, 1, code)
	require.Contains(t, stderr.String(), "bowl-guest: boom")
}

func TestBowlGuest_GivenVersionCommandOrFlags_ThenPrintsVersionAndExits0(t *testing.T) {
	want := version.Format("bowl-guest") + "\n"
	cases := []struct {
		name string
		args []string
	}{
		{name: "subcommand", args: []string{"version"}},
		{name: "short_flag", args: []string{"-v"}},
		{name: "long_flag", args: []string{"--version"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			mountCalled := false
			initCalled := false
			code := runMainWithDeps(
				func() int { return 42 },
				tc.args,
				func(string) string { return "" },
				&stdout,
				&stderr,
				func(_ context.Context, _ guestfs.Config, _ io.Writer) error {
					mountCalled = true
					return nil
				},
				func(_ context.Context, _ initConfig, _ io.Writer) error {
					initCalled = true
					return nil
				},
			)
			require.Equal(t, 0, code, "stderr=%s", stderr.String())
			require.False(t, mountCalled)
			require.False(t, initCalled)
			require.Empty(t, stderr.String())
			require.Equal(t, want, stdout.String())
		})
	}
}

func TestBowlGuest_GivenVersionExtraArgsOrInvalidFlag_ThenPrintsErrorToStderrAndExits2(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "subcommand_extra_arg", args: []string{"version", "extra"}},
		{name: "subcommand_bogus_flag", args: []string{"version", "--bogus"}},
		{name: "short_flag_extra_arg", args: []string{"-v", "extra"}},
		{name: "long_flag_extra_arg", args: []string{"--version", "extra"}},
		{name: "long_flag_value", args: []string{"--version=bad"}},
		{name: "short_flag_value", args: []string{"-v=bad"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			mountCalled := false
			initCalled := false
			code := runMainWithDeps(
				func() int { return 42 },
				tc.args,
				func(string) string { return "" },
				&stdout,
				&stderr,
				func(_ context.Context, _ guestfs.Config, _ io.Writer) error {
					mountCalled = true
					return nil
				},
				func(_ context.Context, _ initConfig, _ io.Writer) error {
					initCalled = true
					return nil
				},
			)
			require.Equal(t, 2, code)
			require.False(t, mountCalled)
			require.False(t, initCalled)
			require.Empty(t, stdout.String())
			require.Contains(t, stderr.String(), "bowl-guest:")
		})
	}
}

func TestBowlGuest_GivenPID1WithVersionArgs_DoesNotInterceptVersion(t *testing.T) {
	for _, args := range [][]string{{"version"}, {"-v"}, {"--version"}} {
		t.Run(args[0], func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			initCalled := false
			code := runMainWithDeps(
				func() int { return 1 },
				args,
				func(string) string { return "" },
				&stdout,
				&stderr,
				nil,
				func(_ context.Context, _ initConfig, _ io.Writer) error {
					initCalled = true
					return nil
				},
			)
			require.Equal(t, 2, code)
			require.False(t, initCalled)
			require.Empty(t, stdout.String())
			require.Contains(t, stderr.String(), "bowl-guest:")
		})
	}
}
