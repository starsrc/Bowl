package main

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC8Step59_BowldCLI_GivenEgressSubcommand_ThenDispatchesEgressAndPreservesServe(t *testing.T) {
	t.Run("HelpMentionsEgressAndServe", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := runMainWithRunners(context.Background(), []string{"--help"}, &stdout, &stderr, nil, nil)
		require.Equal(t, 0, code)
		require.Contains(t, stdout.String(), "serve")
		require.Contains(t, stdout.String(), "egress")
		require.Empty(t, stderr.String())
	})

	t.Run("EgressHelpExits0WithoutRunningServeOrEgress", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		serveCalled := false
		egressCalled := false
		code := runMainWithRunners(
			context.Background(),
			[]string{"egress", "--help"},
			&stdout,
			&stderr,
			func(_ context.Context) error { serveCalled = true; return nil },
			func(_ context.Context) error { egressCalled = true; return nil },
		)
		require.Equal(t, 0, code)
		require.False(t, serveCalled)
		require.False(t, egressCalled)
		require.Contains(t, stdout.String(), "Usage: bowld egress")
	})

	t.Run("EgressInvokesEgressRunnerOnly", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		serveCalled := false
		egressCalled := false
		code := runMainWithRunners(
			context.Background(),
			[]string{"egress"},
			&stdout,
			&stderr,
			func(_ context.Context) error { serveCalled = true; return nil },
			func(_ context.Context) error { egressCalled = true; return nil },
		)
		require.Equal(t, 0, code)
		require.False(t, serveCalled)
		require.True(t, egressCalled)
		require.Empty(t, stderr.String())
	})

	t.Run("EgressErrorExits1", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := runMainWithRunners(
			context.Background(),
			[]string{"egress"},
			&stdout,
			&stderr,
			nil,
			func(_ context.Context) error { return errors.New("sandbox verify failed") },
		)
		require.Equal(t, 1, code)
	})

	t.Run("EgressInvalidFlagOrArgExits2", func(t *testing.T) {
		for _, args := range [][]string{{"egress", "--nope"}, {"egress", "extra"}} {
			var stdout, stderr bytes.Buffer
			code := runMainWithRunners(context.Background(), args, &stdout, &stderr, nil, nil)
			require.Equal(t, 2, code)
			require.Empty(t, stdout.String())
			require.Contains(t, stderr.String(), "Usage: bowld egress")
		}
	})
}
