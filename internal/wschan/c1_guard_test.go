package wschan

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/fsmodel"
)

func TestC1Step2_WSChan_GivenStaleWriterEpoch_WhenWriteCrossesIntoDisk_ThenRejectsWithErrStaleEpochAndFences(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	ctx := context.Background()
	secret := []byte("c1-step2-wschan-guard-secret-32b")

	sockDir, err := os.MkdirTemp("/tmp", "bowl-ws-c1-epoch-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	unixAddr := "unix://" + filepath.Join(sockDir, "vm1.sock_1024")

	ln, _, err := Listen(ListenConfig{Addr: unixAddr})
	require.NoError(t, err)

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		DiskInfoGetter: node,
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	tok, err := IssueToken(secret, Grant{
		DiskID:     diskID,
		Branch:     fsmodel.DefaultBranchName,
		ReadOnly:   false,
		AllowForce: true,
		ExpiresAt:  time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	cli, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: fsmodel.DefaultBranchName,
		Token:  tok,
	})
	require.NoError(t, err)

	_, err = node.MountBranch(ctx, diskID, fsmodel.DefaultBranchName, false, true)
	require.NoError(t, err)

	_, err = cli.Create(ctx, fsmodel.RootIno, "stale-wschan.txt", fsmodel.ModeRegular|0o644, 0, 0)
	require.ErrorIs(t, err, fsmodel.ErrStaleEpoch)
	require.ErrorIs(t, err, disk.ErrStaleEpoch)
	require.True(t, cli.IsFenced())

	_, _, lookupErr := disk.NewBranchBackend(node, diskID, fsmodel.DefaultBranchName).Lookup(ctx, fsmodel.RootIno, "stale-wschan.txt")
	require.ErrorIs(t, lookupErr, fsmodel.ErrNotFound)
}
