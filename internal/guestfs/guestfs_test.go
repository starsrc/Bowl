package guestfs

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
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

type fakeGuestFuseServer struct {
	waitGate   chan struct{}
	unmountCh  chan struct{}
	serveGate  chan struct{}
	once       sync.Once
	unmountErr error
	waitErr    error
	opts       *fuse.MountOptions
	rawFS      *vfs.RawFS
}

func newFakeGuestFuseServer() *fakeGuestFuseServer {
	s := &fakeGuestFuseServer{
		waitGate:  make(chan struct{}),
		unmountCh: make(chan struct{}),
		serveGate: make(chan struct{}),
	}
	close(s.waitGate)
	close(s.serveGate)
	return s
}

func (s *fakeGuestFuseServer) Serve() {
	<-s.unmountCh
	<-s.serveGate
}

func (s *fakeGuestFuseServer) WaitMount() error {
	<-s.waitGate
	return s.waitErr
}

func (s *fakeGuestFuseServer) Unmount() error {
	if s.unmountErr != nil {
		return s.unmountErr
	}
	s.once.Do(func() {
		close(s.unmountCh)
	})
	return nil
}

func shortSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bgs-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func setupTestWschanServer(t *testing.T, leaseTTL time.Duration) (node *disk.NodeStore, diskID uuid.UUID, sockAddr, secret string, srv *wschan.Server) {
	t.Helper()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: leaseTTL,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDisk(ctx, "guestfs-test", 1<<30)
	require.NoError(t, err)
	diskID, err = uuid.Parse(info.DiskID)
	require.NoError(t, err)

	secret = "unit-test-secret-0123456789"
	sockPath := filepath.Join(shortSocketDir(t), "ws.sock")
	sockAddr = "unix://" + sockPath

	ln, _, err := wschan.Listen(wschan.ListenConfig{Addr: sockAddr})
	require.NoError(t, err)

	srv = wschan.NewServer(wschan.ServerOptions{
		LeaseClient: node,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend {
			return disk.NewBranchBackend(node, id, branch)
		},
		Authenticator: wschan.NewHMACAuthenticator([]byte(secret), nil),
	})
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	})
	return node, diskID, sockAddr, secret, srv
}

func readRawFSStats(t *testing.T, raw *vfs.RawFS) string {
	t.Helper()
	var openOut fuse.OpenOut
	st := raw.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: vfs.VirtualStatsIno},
		Flags:    uint32(syscall.O_RDONLY),
	}, &openOut)
	require.Equal(t, fuse.OK, st)
	defer raw.Release(nil, &fuse.ReleaseIn{
		InHeader: fuse.InHeader{NodeId: vfs.VirtualStatsIno},
		Fh:       openOut.Fh,
	})

	buf := make([]byte, 8192)
	res, st := raw.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: vfs.VirtualStatsIno},
		Fh:       openOut.Fh,
		Offset:   0,
		Size:     uint32(len(buf)),
	}, buf)
	require.Equal(t, fuse.OK, st)
	data, st := res.Bytes(buf)
	require.Equal(t, fuse.OK, st)
	return string(data)
}

func TestStep34_GuestFS_ParseConfig_FlagsEnvDefaultsAndValidation(t *testing.T) {
	diskID := uuid.New()
	env := map[string]string{
		envWschanEndpoint: "unix:///tmp/bowl.sock",
		envWschanToken:    "tok-from-env",
	}
	getenv := func(k string) string { return env[k] }

	var stderr bytes.Buffer
	cfg, err := ParseConfig([]string{"--disk", diskID.String(), "/mnt/work"}, getenv, &stderr)
	require.NoError(t, err)
	require.Equal(t, "unix:///tmp/bowl.sock", cfg.Endpoint)
	require.Equal(t, diskID, cfg.DiskID)
	require.Equal(t, disk.DefaultBranchName, cfg.Branch)
	require.Equal(t, "/mnt/work", cfg.MountPoint)
	require.False(t, cfg.ReadOnly)
	require.Equal(t, "tok-from-env", cfg.Token)
	require.True(t, cfg.StatsFile)
	require.Equal(t, -1, cfg.ReadyFD)
	require.Nil(t, cfg.Writeback)
	require.Equal(t, defaultDialTimeout, cfg.DialTimeout)
	require.Equal(t, defaultDialRetry, cfg.DialRetry)

	cfgRO, err := ParseConfig([]string{
		"--endpoint", "tls://127.0.0.1:9443",
		"--mountpoint", "/mnt/ro",
		"--mode", "ro",
		"--branch", "feat",
		"--writeback=true",
		"--stats-file=false",
		"--ready-fd", "4",
		"--dial-timeout", "2s",
		"--dial-retry", "3",
	}, func(string) string { return "" }, &stderr)
	require.NoError(t, err)
	require.Equal(t, "tls://127.0.0.1:9443", cfgRO.Endpoint)
	require.Equal(t, "/mnt/ro", cfgRO.MountPoint)
	require.True(t, cfgRO.ReadOnly)
	require.Equal(t, "feat", cfgRO.Branch)
	require.NotNil(t, cfgRO.Writeback)
	require.True(t, *cfgRO.Writeback)
	require.False(t, cfgRO.StatsFile)
	require.Equal(t, 4, cfgRO.ReadyFD)
	require.Equal(t, 2*time.Second, cfgRO.DialTimeout)
	require.Equal(t, 3, cfgRO.DialRetry)

	_, err = ParseConfig([]string{"--endpoint", "unix:///tmp/s.sock", "--mode", "bad", "/mnt/x"}, func(string) string { return "" }, &stderr)
	require.Error(t, err)

	_, err = ParseConfig([]string{"--endpoint", "unix:///tmp/s.sock", "--tls-cert", "/tmp/c.pem", "/mnt/x"}, func(string) string { return "" }, &stderr)
	require.Error(t, err)

	_, err = ParseConfig([]string{"/mnt/x"}, func(string) string { return "" }, &stderr)
	require.Error(t, err)

	_, err = ParseConfig([]string{"--endpoint", "unix:///tmp/s.sock"}, func(string) string { return "" }, &stderr)
	require.Error(t, err)
}

func TestStep34_GuestFS_BuildFSConfig_AlwaysNoSUIDNoDevAndTransportWritebackPolicy(t *testing.T) {
	diskID := uuid.New()
	mountID := uuid.New()

	unixEp, err := wschan.ParseAddr("unix:///tmp/a.sock")
	require.NoError(t, err)
	vsockEp, err := wschan.ParseAddr("vsock://2:5000")
	require.NoError(t, err)
	tcpEp, err := wschan.ParseAddr("tcp://127.0.0.1:9400")
	require.NoError(t, err)
	tlsEp, err := wschan.ParseAddr("tls://127.0.0.1:9443")
	require.NoError(t, err)

	base := Config{DiskID: diskID, Branch: "main", StatsFile: true}

	unixFS := buildGuestFSConfig(base, unixEp, mountID, "main", 1, nil)
	require.True(t, unixFS.NoSUIDNoDev)
	require.False(t, unixFS.DisableWriteback)

	vsockFS := buildGuestFSConfig(base, vsockEp, mountID, "main", 1, nil)
	require.True(t, vsockFS.NoSUIDNoDev)
	require.False(t, vsockFS.DisableWriteback)

	tcpFS := buildGuestFSConfig(base, tcpEp, mountID, "main", 1, nil)
	require.True(t, tcpFS.NoSUIDNoDev)
	require.True(t, tcpFS.DisableWriteback)

	tlsFS := buildGuestFSConfig(base, tlsEp, mountID, "main", 1, nil)
	require.True(t, tlsFS.NoSUIDNoDev)
	require.True(t, tlsFS.DisableWriteback)

	wantTrue := true
	wantFalse := false
	tlsOverrideOn := base
	tlsOverrideOn.Writeback = &wantTrue
	require.False(t, buildGuestFSConfig(tlsOverrideOn, tlsEp, mountID, "main", 1, nil).DisableWriteback)

	unixOverrideOff := base
	unixOverrideOff.Writeback = &wantFalse
	require.True(t, buildGuestFSConfig(unixOverrideOff, unixEp, mountID, "main", 1, nil).DisableWriteback)
}

func TestStep34_GuestFS_ReadyFD_WrittenStrictlyAfterWaitMountAndClosed(t *testing.T) {
	_, diskID, sockAddr, secret, _ := setupTestWschanServer(t, 30*time.Second)
	tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	rPipe, wPipe, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rPipe.Close() })
	dupFD, err := syscall.Dup(int(wPipe.Fd()))
	require.NoError(t, err)
	require.NoError(t, wPipe.Close())

	srv := newFakeGuestFuseServer()
	srv.waitGate = make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	rt.serverFactory = func(fs fuse.RawFileSystem, _ string, opts *fuse.MountOptions) (fuseServer, error) {
		srv.rawFS, _ = fs.(*vfs.RawFS)
		srv.opts = opts
		return srv, nil
	}
	rt.isMounted = func(string) (bool, error) { return true, nil }

	cfg := Config{
		Endpoint:    sockAddr,
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		MountPoint:  t.TempDir(),
		Token:       tok,
		StatsFile:   true,
		ReadyFD:     dupFD,
		DialTimeout: 2 * time.Second,
		DialRetry:   0,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- runGuestSession(ctx, cfg, rt)
	}()

	readyRead := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(rPipe)
		readyRead <- string(data)
	}()

	select {
	case got := <-readyRead:
		t.Fatalf("ready-fd received %q before WaitMount unblocked", got)
	case <-time.After(150 * time.Millisecond):
	}

	close(srv.waitGate)

	select {
	case got := <-readyRead:
		require.Equal(t, "READY\n", got)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for READY line and EOF on ready-fd")
	}

	require.NotNil(t, srv.opts)
	require.Contains(t, srv.opts.Options, "nosuid")
	require.Contains(t, srv.opts.Options, "nodev")

	cancel()
	require.NoError(t, <-errCh)
}

func TestStep34_GuestFS_StartupDialRetry_SucceedsWhenServerStartsLater(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	info, err := node.CreateDisk(context.Background(), "retry-disk", 1<<30)
	require.NoError(t, err)
	diskID, err := uuid.Parse(info.DiskID)
	require.NoError(t, err)

	secret := "retry-secret-0123456789"
	tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	sockAddr := "unix://" + filepath.Join(shortSocketDir(t), "delayed.sock")
	srv := newFakeGuestFuseServer()
	ready := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	rt.dialRetryBase = 30 * time.Millisecond
	rt.dialRetryMax = 100 * time.Millisecond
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
		Endpoint:    sockAddr,
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		MountPoint:  t.TempDir(),
		Token:       tok,
		StatsFile:   true,
		ReadyFD:     99,
		DialTimeout: 2 * time.Second,
		DialRetry:   8,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- runGuestSession(ctx, cfg, rt)
	}()

	time.Sleep(100 * time.Millisecond)
	ln, _, err := wschan.Listen(wschan.ListenConfig{Addr: sockAddr})
	require.NoError(t, err)
	wsSrv := wschan.NewServer(wschan.ServerOptions{
		LeaseClient: node,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend {
			return disk.NewBranchBackend(node, id, branch)
		},
		Authenticator: wschan.NewHMACAuthenticator([]byte(secret), nil),
	})
	go func() { _ = wsSrv.Serve(ln) }()
	t.Cleanup(func() { _ = wsSrv.Shutdown(context.Background()) })

	select {
	case <-ready:
	case err = <-errCh:
		t.Fatalf("session exited before becoming ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for delayed dial retry to succeed")
	}

	cancel()
	require.NoError(t, <-errCh)
}

func TestStep34_GuestFS_DisconnectAndPreemption_FencesRawFSLogsStderrAndUpdatesStats(t *testing.T) {
	node, diskID, sockAddr, secret, wsSrv := setupTestWschanServer(t, 30*time.Second)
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

	var stderrBuf bytes.Buffer
	var stderrMu sync.Mutex
	stderrWriter := &syncWriter{mu: &stderrMu, buf: &stderrBuf}

	rt := defaultGuestRuntime(stderrWriter)
	rt.renewInterval = 50 * time.Millisecond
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
		Endpoint:    sockAddr,
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		MountPoint:  t.TempDir(),
		Token:       tok,
		StatsFile:   true,
		ReadyFD:     99,
		DialTimeout: 2 * time.Second,
		DialRetry:   0,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- runGuestSession(ctx, cfg, rt)
	}()

	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for guest session ready")
	}

	require.NoError(t, wsSrv.Shutdown(context.Background()))

	require.Eventually(t, func() bool {
		return srv.rawFS != nil && srv.rawFS.IsFenced()
	}, 3*time.Second, 15*time.Millisecond)

	statsStr := readRawFSStats(t, srv.rawFS)
	require.Contains(t, statsStr, "fenced: true\n")
	require.Contains(t, statsStr, "fence_reason:")
	require.Contains(t, statsStr, "epoch: 2\n")

	stderrMu.Lock()
	logOut := stderrBuf.String()
	stderrMu.Unlock()
	require.Contains(t, logOut, "bowl-guest: fenced")
	require.Contains(t, logOut, "epoch=2")

	cancel()
	require.NoError(t, <-errCh)

	mounts, err := node.ListMounts(context.Background(), diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestStep34_GuestFS_BusySIGINT_LazyDetachReleasesLeaseWithoutBlockingOnServeDone(t *testing.T) {
	node, diskID, sockAddr, secret, _ := setupTestWschanServer(t, 30*time.Second)
	tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	srv := &fakeGuestFuseServer{
		waitGate:   make(chan struct{}),
		unmountCh:  make(chan struct{}),
		serveGate:  make(chan struct{}),
		unmountErr: syscall.EBUSY,
	}
	close(srv.waitGate)
	t.Cleanup(func() {
		srv.unmountErr = nil
		_ = srv.Unmount()
		close(srv.serveGate)
	})

	ready := make(chan struct{})
	var detachCalled atomic.Bool

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	rt.serverFactory = func(fs fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		srv.rawFS, _ = fs.(*vfs.RawFS)
		return srv, nil
	}
	rt.detachMount = func(_ string) error {
		detachCalled.Store(true)
		return nil
	}
	rt.isMounted = func(string) (bool, error) { return true, nil }
	rt.signalReadyFD = func(_ int) error {
		close(ready)
		return nil
	}

	cfg := Config{
		Endpoint:    sockAddr,
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		MountPoint:  t.TempDir(),
		Token:       tok,
		StatsFile:   true,
		ReadyFD:     99,
		DialTimeout: 2 * time.Second,
		DialRetry:   0,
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

	cancel()
	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(3 * time.Second):
		t.Fatal("runGuestSession blocked on serveDone after lazy MNT_DETACH")
	}

	require.True(t, detachCalled.Load())
	require.True(t, srv.rawFS.IsFenced())

	require.Eventually(t, func() bool {
		mounts, mErr := node.ListMounts(context.Background(), diskID, disk.DefaultBranchName)
		return mErr == nil && len(mounts) == 0
	}, 2*time.Second, 20*time.Millisecond)
}

func TestStep34_GuestFS_ExternalLazyDetach_ReleasesLeasePromptly(t *testing.T) {
	node, diskID, sockAddr, secret, _ := setupTestWschanServer(t, 30*time.Second)
	tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	srv := &fakeGuestFuseServer{
		waitGate:  make(chan struct{}),
		unmountCh: make(chan struct{}),
		serveGate: make(chan struct{}),
	}
	close(srv.waitGate)
	t.Cleanup(func() {
		_ = srv.Unmount()
		close(srv.serveGate)
	})

	ready := make(chan struct{})
	var mounted atomic.Bool
	mounted.Store(true)

	ctx := t.Context()

	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	rt.mountWatchPeriod = 25 * time.Millisecond
	rt.serverFactory = func(fs fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		srv.rawFS, _ = fs.(*vfs.RawFS)
		return srv, nil
	}
	rt.isMounted = func(string) (bool, error) {
		return mounted.Load(), nil
	}
	rt.signalReadyFD = func(_ int) error {
		close(ready)
		return nil
	}

	cfg := Config{
		Endpoint:    sockAddr,
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		MountPoint:  t.TempDir(),
		Token:       tok,
		StatsFile:   true,
		ReadyFD:     99,
		DialTimeout: 2 * time.Second,
		DialRetry:   0,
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

	mounted.Store(false)

	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(3 * time.Second):
		t.Fatal("runGuestSession did not detect external lazy detach")
	}

	require.True(t, srv.rawFS.IsFenced())
	require.Eventually(t, func() bool {
		mounts, mErr := node.ListMounts(context.Background(), diskID, disk.DefaultBranchName)
		return mErr == nil && len(mounts) == 0
	}, 2*time.Second, 20*time.Millisecond)
}

type syncWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func TestStep34_GuestFS_DialRetryZeroFailsFastOnInvalidOrUnreachable(t *testing.T) {
	ctx := context.Background()
	var stderr bytes.Buffer
	rt := defaultGuestRuntime(&stderr)
	cfg := Config{
		Endpoint:    "unix://" + filepath.Join(t.TempDir(), "nonexistent.sock"),
		MountPoint:  t.TempDir(),
		DialTimeout: time.Second,
		DialRetry:   0,
	}
	err := runGuestSession(ctx, cfg, rt)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "not implemented")
	require.NotErrorIs(t, err, context.DeadlineExceeded)
}

func TestC2Step12_GuestFS_ReplayedTokenHaltsImmediatelyWithClearMessage(t *testing.T) {
	_, diskID, sockAddr, secret, _ := setupTestWschanServer(t, 30*time.Second)
	uid := uint32(os.Getuid())
	tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerUID:   &uid,
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	firstCli, _, err := wschan.Dial(context.Background(), sockAddr, wschan.ClientOptions{})
	require.NoError(t, err)
	_, err = firstCli.Mount(context.Background(), wschan.MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  tok,
	})
	require.NoError(t, err)
	require.NoError(t, firstCli.Unmount(context.Background()))
	require.NoError(t, firstCli.Close())

	var (
		stderrBuf bytes.Buffer
		stderrMu  sync.Mutex
	)
	rt := defaultGuestRuntime(&syncWriter{mu: &stderrMu, buf: &stderrBuf})
	rt.dialRetryBase = 200 * time.Millisecond
	rt.dialRetryMax = 500 * time.Millisecond

	cfg := Config{
		Endpoint:    sockAddr,
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		MountPoint:  t.TempDir(),
		Token:       tok,
		DialTimeout: 2 * time.Second,
		DialRetry:   5,
	}
	start := time.Now()
	runErr := runGuestSession(context.Background(), cfg, rt)
	elapsed := time.Since(start)

	require.ErrorIs(t, runErr, wschan.ErrTokenReplayed)
	require.Less(t, elapsed, 500*time.Millisecond, "replayed token must halt immediately without retry spin")
	stderrMu.Lock()
	stderrOut := stderrBuf.String()
	stderrMu.Unlock()
	require.Contains(t, stderrOut, "single-use")
	require.Contains(t, runErr.Error(), "single-use")
}

func TestC4Step27_GuestFS_GivenOnReadyCallback_WhenWaitMountSucceedsAndFails_ThenFiresOnlyOnReady(t *testing.T) {
	_, diskID, sockAddr, secret, _ := setupTestWschanServer(t, 30*time.Second)
	uid := uint32(os.Getuid())

	t.Run("fires_after_wait_mount_succeeds", func(t *testing.T) {
		tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
			DiskID:    diskID,
			Branch:    disk.DefaultBranchName,
			PeerUID:   &uid,
			ExpiresAt: time.Now().Add(10 * time.Minute),
		})
		require.NoError(t, err)

		srv := newFakeGuestFuseServer()
		srv.waitGate = make(chan struct{})
		rt := defaultGuestRuntime(io.Discard)
		rt.serverFactory = func(fs fuse.RawFileSystem, _ string, opts *fuse.MountOptions) (fuseServer, error) {
			raw, ok := fs.(*vfs.RawFS)
			require.True(t, ok)
			srv.rawFS = raw
			srv.opts = opts
			return srv, nil
		}
		rt.isMounted = func(string) (bool, error) { return true, nil }

		readyCh := make(chan struct{})
		var readyCount atomic.Int32
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cfg := Config{
			Endpoint:    sockAddr,
			DiskID:      diskID,
			Branch:      disk.DefaultBranchName,
			MountPoint:  t.TempDir(),
			Token:       tok,
			ReadyFD:     -1,
			DialTimeout: 2 * time.Second,
			DialRetry:   1,
			OnReady: func() {
				readyCount.Add(1)
				close(readyCh)
			},
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- runGuestSession(ctx, cfg, rt)
		}()

		select {
		case <-readyCh:
			t.Fatal("OnReady must not fire before WaitMount succeeds")
		case <-time.After(60 * time.Millisecond):
		}

		close(srv.waitGate)

		select {
		case <-readyCh:
		case <-time.After(2 * time.Second):
			t.Fatal("OnReady was not called after WaitMount succeeded")
		}
		require.Equal(t, int32(1), readyCount.Load())

		cancel()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(2 * time.Second):
			t.Fatal("runGuestSession did not exit after cancel")
		}
	})

	t.Run("does_not_fire_when_wait_mount_fails", func(t *testing.T) {
		tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
			DiskID:    diskID,
			Branch:    disk.DefaultBranchName,
			PeerUID:   &uid,
			ExpiresAt: time.Now().Add(10 * time.Minute),
		})
		require.NoError(t, err)

		srv := newFakeGuestFuseServer()
		srv.waitErr = syscall.EINVAL
		rt := defaultGuestRuntime(io.Discard)
		rt.serverFactory = func(fs fuse.RawFileSystem, _ string, opts *fuse.MountOptions) (fuseServer, error) {
			raw, ok := fs.(*vfs.RawFS)
			require.True(t, ok)
			srv.rawFS = raw
			srv.opts = opts
			return srv, nil
		}

		var readyCount atomic.Int32
		cfg := Config{
			Endpoint:    sockAddr,
			DiskID:      diskID,
			Branch:      disk.DefaultBranchName,
			MountPoint:  t.TempDir(),
			Token:       tok,
			ReadyFD:     -1,
			DialTimeout: 2 * time.Second,
			DialRetry:   1,
			OnReady: func() {
				readyCount.Add(1)
			},
		}

		runErr := runGuestSession(context.Background(), cfg, rt)
		require.Error(t, runErr)
		require.Equal(t, int32(0), readyCount.Load())
	})
}
