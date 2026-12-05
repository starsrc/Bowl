package guestfs

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

type testCacheInvalidator struct {
	mu      sync.Mutex
	inodes  []uint64
	entries []vfs.EntryInvalidation
}

func (c *testCacheInvalidator) InodeNotify(node uint64, _, _ int64) fuse.Status {
	c.mu.Lock()
	c.inodes = append(c.inodes, node)
	c.mu.Unlock()
	return fuse.OK
}

func (c *testCacheInvalidator) EntryNotify(parent uint64, name string) fuse.Status {
	c.mu.Lock()
	c.entries = append(c.entries, vfs.EntryInvalidation{ParentIno: parent, Name: name})
	c.mu.Unlock()
	return fuse.OK
}

func (c *testCacheInvalidator) hasInode(ino uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Contains(c.inodes, ino)
}

func TestC3Step21_GuestFS_ParseConfig_ReconnectTimeoutFlagAndDefaultZero(t *testing.T) {
	var stderr bytes.Buffer
	cfgDefault, err := ParseConfig([]string{"--endpoint", "unix:///tmp/a.sock", "/mnt/a"}, func(string) string { return "" }, &stderr)
	require.NoError(t, err)
	require.Zero(t, cfgDefault.ReconnectTimeout)

	cfgHot, err := ParseConfig([]string{"--endpoint", "unix:///tmp/a.sock", "--reconnect-timeout", "5s", "/mnt/a"}, func(string) string { return "" }, &stderr)
	require.NoError(t, err)
	require.Equal(t, 5*time.Second, cfgHot.ReconnectTimeout)

	_, err = ParseConfig([]string{"--endpoint", "unix:///tmp/a.sock", "--reconnect-timeout", "-1s", "/mnt/a"}, func(string) string { return "" }, &stderr)
	require.Error(t, err)
}

func TestC3Step21_GuestFS_HotReconnect_SuspendsRenewFenceDuringGraceRebindsSingleSourceAndInvalidatesCache(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDisk(ctx, "guestfs-hot-reconnect", 1<<30)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	sandboxUID := uuid.MustParse("12345678-1234-4123-8123-123456789abc")
	secret := []byte("guestfs-hot-reconnect-secret-32b")
	auth := wschan.NewHMACAuthenticator(secret, nil)
	curUID := uint32(os.Getuid())

	sockDir := shortSocketDir(t)
	sock1 := "unix://" + filepath.Join(sockDir, "ws1.sock")
	sock2 := "unix://" + filepath.Join(sockDir, "ws2.sock")

	ln1, _, err := wschan.Listen(wschan.ListenConfig{Addr: sock1})
	require.NoError(t, err)
	wsSrv1 := wschan.NewServer(wschan.ServerOptions{
		LeaseClient:    node,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
		Authenticator:  auth,
	})
	go func() { _ = wsSrv1.Serve(ln1) }()
	t.Cleanup(func() { _ = wsSrv1.Shutdown(context.Background()) })

	ln2, _, err := wschan.Listen(wschan.ListenConfig{Addr: sock2})
	require.NoError(t, err)
	wsSrv2 := wschan.NewServer(wschan.ServerOptions{
		LeaseClient:    node,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
		Authenticator:  auth,
	})
	go func() { _ = wsSrv2.Serve(ln2) }()
	t.Cleanup(func() { _ = wsSrv2.Shutdown(context.Background()) })

	tok1, err := wschan.IssueToken(secret, wschan.Grant{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		PeerUID:            &curUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	srv := newFakeGuestFuseServer()
	ready := make(chan struct{})
	reconnected := make(chan struct{})
	allowReconnect := make(chan struct{})
	var sawPinned atomic.Pointer[[]uint64]
	inv := &testCacheInvalidator{}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	rt.renewInterval = 25 * time.Millisecond
	rt.serverFactory = func(fs fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		srv.rawFS, _ = fs.(*vfs.RawFS)
		return srv, nil
	}
	rt.isMounted = func(string) (bool, error) { return true, nil }
	rt.signalReadyFD = func(_ int) error {
		close(ready)
		return nil
	}

	cfg := Config{
		Endpoint:         sock1,
		DiskID:           diskID,
		Branch:           disk.DefaultBranchName,
		MountPoint:       t.TempDir(),
		Token:            tok1,
		StatsFile:        true,
		ReadyFD:          99,
		DialTimeout:      2 * time.Second,
		DialRetry:        0,
		ReconnectTimeout: 3 * time.Second,
		CacheInvalidator: inv,
		ReconnectFunc: func(rCtx context.Context, req ReconnectRequest) (wschan.ReconnectParams, error) {
			copied := append([]uint64(nil), req.PinnedOpenInos...)
			sawPinned.Store(&copied)
			select {
			case <-allowReconnect:
			case <-rCtx.Done():
				return wschan.ReconnectParams{}, rCtx.Err()
			}
			freshTok, tErr := wschan.IssueToken(secret, wschan.Grant{
				DiskID:             req.DiskID,
				Branch:             req.Branch,
				SandboxInstanceUID: sandboxUID,
				WriterEpoch:        req.WriterEpoch,
				PeerUID:            &curUID,
				ExpiresAt:          time.Now().Add(time.Hour),
			})
			if tErr != nil {
				return wschan.ReconnectParams{}, tErr
			}
			defer close(reconnected)
			return wschan.ReconnectParams{
				Endpoint:           sock2,
				DiskID:             req.DiskID,
				Branch:             req.Branch,
				Token:              freshTok,
				SandboxInstanceUID: sandboxUID,
				WriterEpoch:        req.WriterEpoch,
				PinnedOpenInos:     req.PinnedOpenInos,
			}, nil
		},
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- runGuestSession(runCtx, cfg, rt)
	}()

	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for guest session ready")
	}

	var created fuse.CreateOut
	require.Equal(t, fuse.OK, srv.rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "live.txt", &created))
	n, st := srv.rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
	}, []byte("before-drop"))
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(11), n)
	require.Equal(t, fuse.OK, srv.rawFS.Unlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "live.txt"))

	initialState := srv.rawFS.SessionState()
	require.NoError(t, wsSrv1.Shutdown(ctx))

	time.Sleep(120 * time.Millisecond)
	require.False(t, srv.rawFS.IsFenced(), "renew loop must suspend fencing during bounded ReconnectTimeout grace")

	close(allowReconnect)
	select {
	case <-reconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for hot-reconnect")
	}

	require.Eventually(t, func() bool {
		return srv.rawFS.SessionState().MountID != initialState.MountID && !srv.rawFS.IsQuiesced()
	}, 2*time.Second, 15*time.Millisecond)

	require.False(t, srv.rawFS.IsFenced())
	require.Equal(t, initialState.Epoch, srv.rawFS.SessionState().Epoch)
	require.True(t, inv.hasInode(created.NodeId))
	require.NotNil(t, sawPinned.Load())
	require.Contains(t, *sawPinned.Load(), created.NodeId)

	buf := make([]byte, 32)
	res, rSt := srv.rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
		Size:     uint32(len(buf)),
	}, buf)
	require.Equal(t, fuse.OK, rSt)
	got, bSt := res.Bytes(buf)
	require.Equal(t, fuse.OK, bSt)
	require.Equal(t, []byte("before-drop"), got)

	require.Equal(t, fuse.OK, srv.rawFS.Flush(nil, &fuse.FlushIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
	}))
	require.False(t, srv.rawFS.IsFenced())

	cancel()
	require.NoError(t, <-errCh)
}

func TestC3Step21_GuestFS_HotReconnect_FencesWhenBoundedGraceTimeoutExpires(t *testing.T) {
	_, diskID, sockAddr, secret, wsSrv := setupTestWschanServer(t, 30*time.Second)
	tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	srv := newFakeGuestFuseServer()
	ready := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	rt.renewInterval = 25 * time.Millisecond
	rt.serverFactory = func(fs fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		srv.rawFS, _ = fs.(*vfs.RawFS)
		return srv, nil
	}
	rt.isMounted = func(string) (bool, error) { return true, nil }
	rt.signalReadyFD = func(_ int) error {
		close(ready)
		return nil
	}

	cfg := Config{
		Endpoint:         sockAddr,
		DiskID:           diskID,
		Branch:           disk.DefaultBranchName,
		MountPoint:       t.TempDir(),
		Token:            tok,
		StatsFile:        true,
		ReadyFD:          99,
		DialTimeout:      2 * time.Second,
		DialRetry:        0,
		ReconnectTimeout: 150 * time.Millisecond,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- runGuestSession(ctx, cfg, rt)
	}()

	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ready")
	}

	require.NoError(t, wsSrv.Shutdown(context.Background()))
	time.Sleep(50 * time.Millisecond)
	require.False(t, srv.rawFS.IsFenced(), "must stay unfenced during bounded grace")

	require.Eventually(t, func() bool {
		return srv.rawFS.IsFenced()
	}, 2*time.Second, 15*time.Millisecond, "must fence once bounded ReconnectTimeout expires")

	cancel()
	require.NoError(t, <-errCh)
}
