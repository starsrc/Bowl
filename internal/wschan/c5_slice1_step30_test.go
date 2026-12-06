package wschan

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC5Step30_ListenUnix_GivenSocketOwnerAndMode_WhenPreBound_ThenAppliesChownAndMode0660(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "bowl-wschan-s30-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "v.sock_9001")

	var (
		gotPath string
		gotUID  int
		gotGID  int
		called  bool
	)
	expectedUID := uint32(100007)
	ln, ep, err := Listen(ListenConfig{
		Addr:       "unix://" + sockPath,
		SocketMode: 0o660,
		SocketUID:  new(0),
		SocketGID:  new(100007),
		SocketChown: func(path string, uid, gid int) error {
			called = true
			gotPath = path
			gotUID = uid
			gotGID = gid
			return nil
		},
		PeerPolicy: &PeerPolicy{
			ExpectedUID: &expectedUID,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	require.Equal(t, TransportUnix, ep.Kind)
	require.Equal(t, sockPath, ep.Path)
	require.True(t, called)
	require.Equal(t, sockPath, gotPath)
	require.Equal(t, 0, gotUID)
	require.Equal(t, 100007, gotGID)

	fi, err := os.Lstat(sockPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o660), fi.Mode().Perm())
}
