package cli

import (
	"errors"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/rpc"
)

func TestStep14_CLITokenPropagation_GivenFlagEnvPrecedenceAndEmpty_AttachesOrOmitsBearerHeader(t *testing.T) {
	t.Run("BOWL_TOKEN env propagates across RPC commands", func(t *testing.T) {
		t.Setenv(rpc.EnvToken, "env-token-123")
		rt := defaultCLIRuntime()
		storage := newFakeStorage()
		storage.seedDisk(testDiskID1, "auth-disk", 1<<30, 0)
		setDiskStorageFake(rt, storage)

		code, _, errOut := runCLIWithRuntime(rt, "disk", "list")
		require.Equal(t, 0, code, errOut)
		require.Equal(t, "Bearer env-token-123", storage.lastAuth)

		code, _, errOut = runCLIWithRuntime(rt, "branch", "list", "-d", testDiskID1)
		require.Equal(t, 0, code, errOut)
		require.Equal(t, "Bearer env-token-123", storage.lastAuth)
	})

	t.Run("persistent --token flag overrides BOWL_TOKEN before and after subcommand", func(t *testing.T) {
		t.Setenv(rpc.EnvToken, "env-token-ignored")
		rt := defaultCLIRuntime()
		storage := newFakeStorage()
		storage.seedDisk(testDiskID1, "auth-disk", 1<<30, 0)
		setDiskStorageFake(rt, storage)

		code, _, errOut := runCLIWithRuntime(rt, "--token", "  root-flag-token  ", "disk", "list")
		require.Equal(t, 0, code, errOut)
		require.Equal(t, "Bearer root-flag-token", storage.lastAuth)

		code, _, errOut = runCLIWithRuntime(rt, "branch", "list", "-d", testDiskID1, "--token", "sub-flag-token")
		require.Equal(t, 0, code, errOut)
		require.Equal(t, "Bearer sub-flag-token", storage.lastAuth)
	})

	t.Run("empty token omits Authorization header", func(t *testing.T) {
		t.Setenv(rpc.EnvToken, "")
		rt := defaultCLIRuntime()
		storage := newFakeStorage()
		storage.seedDisk(testDiskID1, "auth-disk", 1<<30, 0)
		setDiskStorageFake(rt, storage)

		code, _, errOut := runCLIWithRuntime(rt, "disk", "list")
		require.Equal(t, 0, code, errOut)
		require.Empty(t, storage.lastAuth)
	})
}

func TestStep14_CLIMapUnauthenticatedError_GivenCodeUnauthenticated_ReturnsActionableTokenHint(t *testing.T) {
	const suppliedSecret = "wrong-secret-token-xyz"
	unauthErr := connect.NewError(connect.CodeUnauthenticated, errors.New("missing or invalid bearer token"))

	cases := []struct {
		name      string
		forcedKey string
		args      []string
	}{
		{
			name:      "disk list",
			forcedKey: "ListDisks",
			args:      []string{"disk", "list", "--token", suppliedSecret},
		},
		{
			name:      "branch merge",
			forcedKey: "MergeBranch",
			args:      []string{"branch", "merge", "feat", "--into", "main", "-d", testDiskID1, "--token", suppliedSecret},
		},
		{
			name:      "disk sync",
			forcedKey: "SyncDisk",
			args:      []string{"disk", "sync", testDiskID1, "--token", suppliedSecret},
		},
		{
			name:      "diff",
			forcedKey: "DiffWork",
			args:      []string{"diff", "--work", "-d", testDiskID1, "--token", suppliedSecret},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(rpc.EnvToken, "")
			rt := defaultCLIRuntime()
			storage := newFakeStorage()
			storage.seedDisk(testDiskID1, "auth-disk", 1<<30, 0)
			storage.seedBranch(testDiskID1, "feat", fakeCommitUUID(2), 0)
			storage.forcedErr[tc.forcedKey] = unauthErr
			setDiskStorageFake(rt, storage)

			code, out, errOut := runCLIWithRuntime(rt, tc.args...)
			require.Equal(t, 1, code)
			require.Empty(t, out)
			require.Contains(t, errOut, "authentication failed")
			require.Contains(t, errOut, rpc.EnvToken)
			require.Contains(t, errOut, "--token")
			require.NotContains(t, errOut, suppliedSecret)
		})
	}
}
