package main

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC1Step5_BowldCLI_GivenBareServeOrStorageOnly_ThenInvokesServeAndExits0(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "bare", args: nil},
		{name: "serve", args: []string{"serve"}},
		{name: "storage_only", args: []string{"--storage-only"}},
		{name: "serve_storage_only", args: []string{"serve", "--storage-only"}},
		{name: "serve_storage_only_true", args: []string{"serve", "--storage-only=true"}},
		{name: "storage_only_false", args: []string{"--storage-only=false"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			called := false
			code := runMain(tc.args, &stdout, &stderr, func(_ context.Context) error {
				called = true
				return nil
			})
			require.Equal(t, 0, code, "stderr=%s", stderr.String())
			require.True(t, called)
			require.Empty(t, stderr.String())
		})
	}
}

func TestC1Step5_BowldCLI_GivenHelpFlags_ThenPrintsUsageAndExits0(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "short_help", args: []string{"-h"}},
		{name: "long_help", args: []string{"--help"}},
		{name: "serve_short_help", args: []string{"serve", "-h"}},
		{name: "serve_long_help", args: []string{"serve", "--help"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			called := false
			code := runMain(tc.args, &stdout, &stderr, func(_ context.Context) error {
				called = true
				return nil
			})
			require.Equal(t, 0, code)
			require.False(t, called)
			combined := stdout.String() + stderr.String()
			require.Contains(t, combined, "Usage: bowld")
			require.Contains(t, combined, "--storage-only")
		})
	}
}

func TestC1Step5_BowldCLI_GivenUnknownSubcommandOrInvalidFlags_ThenPrintsUsageToStderrAndExits2(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "unknown_subcommand", args: []string{"unknown"}},
		{name: "extra_positional_after_serve", args: []string{"serve", "extra"}},
		{name: "unknown_flag", args: []string{"--nope"}},
		{name: "unknown_flag_under_serve", args: []string{"serve", "--nope"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			called := false
			code := runMain(tc.args, &stdout, &stderr, func(_ context.Context) error {
				called = true
				return nil
			})
			require.Equal(t, 2, code)
			require.False(t, called)
			require.Empty(t, stdout.String())
			require.Contains(t, stderr.String(), "Usage: bowld")
		})
	}
}

func TestC1Step5_BowldCLI_GivenServeError_ThenExits1(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runMain([]string{"serve", "--storage-only"}, &stdout, &stderr, func(_ context.Context) error {
		return errors.New("boom")
	})
	require.Equal(t, 1, code)
}
