package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/guestfs"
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
