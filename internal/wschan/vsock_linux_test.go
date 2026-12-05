//go:build linux

package wschan

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestStep31_VsockConn_ReadWriteAddrAndDeadlines(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)

	localA := vsockAddr{cid: 2, port: 5000}
	remoteA := vsockAddr{cid: 3, port: 40001}
	connA := &vsockConn{
		file:         os.NewFile(uintptr(fds[0]), "vsock-test-a"),
		local:        localA,
		remote:       remoteA,
		hasRemoteCID: true,
	}
	connB := &vsockConn{
		file:         os.NewFile(uintptr(fds[1]), "vsock-test-b"),
		local:        remoteA,
		remote:       localA,
		hasRemoteCID: true,
	}
	t.Cleanup(func() {
		_ = connA.Close()
		_ = connB.Close()
	})

	require.Equal(t, "vsock", connA.LocalAddr().Network())
	require.Equal(t, "vsock://2:5000", connA.LocalAddr().String())
	require.Equal(t, "vsock://3:40001", connA.RemoteAddr().String())
	peer, err := ExtractPeerIdentity(connA)
	require.NoError(t, err)
	require.True(t, peer.HasCID)
	require.Equal(t, uint32(3), peer.CID)

	n, err := connA.Write([]byte("ping-vsock"))
	require.NoError(t, err)
	require.Equal(t, 10, n)

	require.NoError(t, connB.SetReadDeadline(time.Now().Add(time.Second)))
	buf := make([]byte, 16)
	n, err = connB.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "ping-vsock", string(buf[:n]))

	require.NoError(t, connA.SetDeadline(time.Time{}))
	require.NoError(t, connA.SetWriteDeadline(time.Time{}))
	require.NoError(t, connA.Close())
	require.NoError(t, connA.Close())
}
