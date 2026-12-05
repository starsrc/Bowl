package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/pkg/observability"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	hostclient "github.com/starsrc/bowl/internal/hostuds"
	"github.com/starsrc/bowl/internal/wschan"
)

func reserveFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr, ok := ln.Addr().(*net.TCPAddr)
	require.True(t, ok)
	port := addr.Port
	require.NoError(t, ln.Close())
	return port
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRunManagedServers_GivenSecondPortConflict_WhenPreBinding_ThenClosesFirstListenerRunsReverseCleanupWithoutServing(t *testing.T) {
	occupiedAdmin, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = occupiedAdmin.Close() })

	pubPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))

	var served atomic.Int32
	pubSrv := &http.Server{
		Addr: pubAddr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			served.Add(1)
			w.WriteHeader(http.StatusOK)
		}),
		ReadHeaderTimeout: time.Second,
	}
	adminSrv := &http.Server{
		Addr:              occupiedAdmin.Addr().String(),
		Handler:           http.NewServeMux(),
		ReadHeaderTimeout: time.Second,
	}

	var (
		orderMu sync.Mutex
		order   []string
	)
	recordHook := func(name string) cleanupHook {
		return cleanupHook{
			name: name,
			fn: func(context.Context) error {
				orderMu.Lock()
				order = append(order, name)
				orderMu.Unlock()
				return nil
			},
		}
	}

	cleanups := []cleanupHook{
		recordHook("observability"),
		recordHook("meter provider"),
		recordHook("tracer provider"),
		recordHook("node store"),
	}

	runErr := runManagedServers(
		context.Background(),
		time.Second,
		2*time.Second,
		[]namedServer{
			{name: "public", server: pubSrv},
			{name: "admin", server: adminSrv},
		},
		cleanups,
		discardLogger(),
	)
	require.Error(t, runErr)
	require.Contains(t, runErr.Error(), "bind admin listener")
	require.Zero(t, served.Load(), "public server must never serve traffic when second listener fails to bind")

	rebound, err := net.Listen("tcp", pubAddr)
	require.NoError(t, err, "first listener must be closed immediately when second bind fails")
	require.NoError(t, rebound.Close())

	require.Equal(t, []string{
		"node store",
		"tracer provider",
		"meter provider",
		"observability",
	}, order)
}

func TestServeBoundServers_GivenUnexpectedMidRunListenerFailure_WhenServing_ThenShutsDownPeerAndReturnsError(t *testing.T) {
	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	pubSrv := &http.Server{Handler: okHandler, ReadHeaderTimeout: time.Second}
	adminSrv := &http.Server{Handler: okHandler, ReadHeaderTimeout: time.Second}

	bound := []boundServer{
		{name: "public", server: pubSrv, listener: pubLn},
		{name: "admin", server: adminSrv, listener: adminLn},
	}

	errCh := make(chan error, 1)
	go func() {
		serveErr, shutdownErr := serveBoundServers(
			context.Background(),
			func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 2*time.Second)
			},
			time.Second,
			bound,
			discardLogger(),
		)
		errCh <- errors.Join(serveErr, shutdownErr)
	}()

	httpClient := &http.Client{Timeout: time.Second}
	for _, rawURL := range []string{"http://" + pubLn.Addr().String(), "http://" + adminLn.Addr().String()} {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, http.NoBody)
		require.NoError(t, reqErr)
		resp, doErr := httpClient.Do(req)
		require.NoError(t, doErr)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.NoError(t, resp.Body.Close())
	}

	require.NoError(t, adminLn.Close())

	select {
	case gotErr := <-errCh:
		require.Error(t, gotErr)
		require.Contains(t, gotErr.Error(), "admin serve")
	case <-time.After(5 * time.Second):
		t.Fatal("serveBoundServers did not exit promptly after unexpected mid-run listener failure")
	}

	reboundPub, err := net.Listen("tcp", pubLn.Addr().String())
	require.NoError(t, err, "peer public listener must be shut down after admin listener failure")
	require.NoError(t, reboundPub.Close())
}

func TestRunManagedServers_GivenContextCancel_WhenServingBothPorts_ThenGracefullyStopsInReverseOrder(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	pubSrv := &http.Server{Addr: pubAddr, Handler: okHandler, ReadHeaderTimeout: time.Second}
	adminSrv := &http.Server{Addr: adminAddr, Handler: okHandler, ReadHeaderTimeout: time.Second}

	var (
		orderMu sync.Mutex
		order   []string
	)
	recordHook := func(name string) cleanupHook {
		return cleanupHook{
			name: name,
			fn: func(context.Context) error {
				orderMu.Lock()
				order = append(order, name)
				orderMu.Unlock()
				return nil
			},
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runManagedServers(
			ctx,
			time.Second,
			2*time.Second,
			[]namedServer{
				{name: "public", server: pubSrv},
				{name: "admin", server: adminSrv},
			},
			[]cleanupHook{
				recordHook("observability"),
				recordHook("meter provider"),
				recordHook("tracer provider"),
				recordHook("node store"),
			},
			discardLogger(),
		)
	}()

	httpClient := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr, http.NoBody)
		if reqErr != nil {
			return false
		}
		resp, doErr := httpClient.Do(req)
		if doErr != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 2*time.Second, 10*time.Millisecond)

	cancel()

	select {
	case gotErr := <-errCh:
		require.NoError(t, gotErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runManagedServers did not stop gracefully after context cancellation")
	}

	require.Equal(t, []string{
		"node store",
		"tracer provider",
		"meter provider",
		"observability",
	}, order)
}

func TestRunWithConfig_GivenUnwritableDataDir_WhenBootstrapping_ThenFailsFast(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)

	blockingFile := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(blockingFile, []byte("x"), 0o600))

	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = false
	obsCfg.OtelEnabled = false

	cfg := &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       2 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth: config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		},
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              config.DefaultGCIdleTTL,
			StorageDataDirVal:         blockingFile,
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := runWithConfig(ctx, cfg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "open node store")
}

func TestRunWithConfig_GivenValidConfig_WhenRunning_ThenServesReadyzAndStopsCleanly(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = true
	obsCfg.OtelEnabled = false

	cfg := &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       2 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth: config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		},
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              0,
			StorageDataDirVal:         t.TempDir(),
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()

	httpClient := &http.Client{Timeout: time.Second}
	var readyBody string
	require.Eventually(t, func() bool {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+adminAddr+"/readyz", http.NoBody)
		if reqErr != nil {
			return false
		}
		resp, doErr := httpClient.Do(req)
		if doErr != nil {
			return false
		}
		bodyBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			return false
		}
		readyBody = string(bodyBytes)
		return true
	}, 3*time.Second, 15*time.Millisecond)
	require.Contains(t, readyBody, `"storage":"ok"`)

	cancel()

	select {
	case gotErr := <-errCh:
		require.NoError(t, gotErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runWithConfig did not stop gracefully after context cancellation")
	}
}

func TestRunWithConfig_GivenS3Config_WhenShutdownOccursDuringSync_ThenCancelsBaseContextAndDrainsCleanly(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	s3Entered := make(chan struct{})
	s3Canceled := make(chan struct{})
	var enteredOnce sync.Once
	var canceledOnce sync.Once

	fakeS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/manifest.json") {
			enteredOnce.Do(func() { close(s3Entered) })
			<-r.Context().Done()
			canceledOnce.Do(func() { close(s3Canceled) })
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(fakeS3.Close)

	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = false
	obsCfg.OtelEnabled = false

	cfg := &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       3 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth: config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		},
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              0,
			StorageDataDirVal:         t.TempDir(),
		},
		S3: config.S3Config{
			EndpointVal:              fakeS3.URL,
			RegionVal:                "us-east-1",
			BucketVal:                "test-bucket",
			AccessKeyIDVal:           "AKIA_TEST",
			SecretAccessKeyVal:       "SECRET_TEST",
			PathStyleVal:             true,
			MaxConcurrentSyncsVal:    4,
			ResponseHeaderTimeoutVal: 5 * time.Second,
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()

	httpClient := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+adminAddr+"/readyz", http.NoBody)
		if reqErr != nil {
			return false
		}
		resp, doErr := httpClient.Do(req)
		if doErr != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 3*time.Second, 15*time.Millisecond)

	rpcClient := storagev1connect.NewStorageServiceClient(&http.Client{}, "http://"+pubAddr)
	createResp, err := rpcClient.CreateDisk(context.Background(), connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "shutdown-sync-disk",
		MaxBytes: 64 << 20,
	}))
	require.NoError(t, err)
	diskID := createResp.Msg.GetDisk().GetDiskId()

	bindResp, err := rpcClient.BindDiskSync(context.Background(), connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)
	require.True(t, bindResp.Msg.GetDisk().GetSyncBound())

	syncDone := make(chan error, 1)
	go func() {
		_, syncErr := rpcClient.SyncDisk(context.Background(), connect.NewRequest(&storagev1.SyncDiskRequest{
			DiskId: diskID,
		}))
		syncDone <- syncErr
	}()

	select {
	case <-s3Entered:
	case <-time.After(3 * time.Second):
		t.Fatal("SyncDisk did not reach S3 backend")
	}

	cancel()

	select {
	case <-s3Canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight S3 request was not canceled via http.Server.BaseContext on shutdown")
	}

	select {
	case syncErr := <-syncDone:
		require.Error(t, syncErr)
		require.NotContains(t, syncErr.Error(), fakeS3.URL)
		require.NotContains(t, syncErr.Error(), "test-bucket")
	case <-time.After(3 * time.Second):
		t.Fatal("SyncDisk RPC did not return after shutdown cancellation")
	}

	select {
	case gotErr := <-errCh:
		require.NoError(t, gotErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runWithConfig did not finish draining and closing cleanly")
	}
}

func TestRunWithConfig_GivenHostMountSocket_WhenRunning_ThenServesUDS0600AndNeverExposesRoutesOnTCP(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	sockDir, err := os.MkdirTemp("/tmp", "bowl-main-uds-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "host.sock")

	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = false
	obsCfg.OtelEnabled = false

	cfg := &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       3 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth: config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		},
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              0,
			StorageDataDirVal:         t.TempDir(),
		},
		HostMount: config.HostMountConfig{
			SocketPathVal: sockPath,
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()

	udsClient := hostclient.NewClient(sockPath)
	defer udsClient.CloseIdleConnections()

	require.Eventually(t, func() bool {
		mounts, listErr := udsClient.ListMounts(context.Background())
		return listErr == nil && len(mounts) == 0
	}, 3*time.Second, 15*time.Millisecond)

	fi, err := os.Lstat(sockPath)
	require.NoError(t, err)
	require.NotZero(t, fi.Mode()&os.ModeSocket)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())

	httpClient := &http.Client{Timeout: time.Second}
	for _, targetURL := range []string{
		"http://" + pubAddr + hostclient.PathMounts,
		"http://" + pubAddr + hostclient.PathUnmount,
		"http://" + adminAddr + hostclient.PathMounts,
		"http://" + adminAddr + hostclient.PathUnmount,
	} {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, targetURL, http.NoBody)
		require.NoError(t, reqErr)
		resp, doErr := httpClient.Do(req)
		require.NoError(t, doErr)
		_ = resp.Body.Close()
		require.Equal(t, http.StatusNotFound, resp.StatusCode, "TCP endpoint %s must never expose host mount routes", targetURL)
	}

	cancel()
	select {
	case gotErr := <-errCh:
		require.NoError(t, gotErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runWithConfig did not exit cleanly after context cancel")
	}
}

func TestRunWithConfig_GivenHostMountSocket_WhenShutdownOccurs_ThenClosesUDSAndDrainsVFSBeforeNodeClose(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)

	sockDir, err := os.MkdirTemp("/tmp", "bowl-main-lifo-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "host.sock")

	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = false
	obsCfg.OtelEnabled = false

	cfg := &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       3 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth: config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		},
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              0,
			StorageDataDirVal:         t.TempDir(),
		},
		HostMount: config.HostMountConfig{
			SocketPathVal: sockPath,
		},
	}

	var (
		mu              sync.Mutex
		events          []string
		udsClosedAtVFS  bool
		nodeAliveAtVFS  bool
		nodeClosedAfter bool
	)
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	hooks := shutdownObserverHooks{
		onVFSUnmountAll: func(ctx context.Context, nodeAlive func(context.Context) bool) {
			record("vfs_unmount_all")
			_, dialErr := net.DialTimeout("unix", sockPath, 100*time.Millisecond)
			udsClosedAtVFS = dialErr != nil
			nodeAliveAtVFS = nodeAlive(ctx)
		},
		onSyncDrain: func() {
			record("sync_drain")
		},
		onNodeClose: func() {
			record("node_close")
			nodeClosedAfter = true
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	udsClient := hostclient.NewClient(sockPath)
	defer udsClient.CloseIdleConnections()
	require.Eventually(t, func() bool {
		_, listErr := udsClient.ListMounts(context.Background())
		return listErr == nil
	}, 3*time.Second, 15*time.Millisecond)

	cancel()
	select {
	case gotErr := <-errCh:
		require.NoError(t, gotErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runWithConfigAndHooks did not finish shutdown cleanly")
	}

	require.True(t, udsClosedAtVFS, "host UDS server must shut down before vfsManager.UnmountAll")
	require.True(t, nodeAliveAtVFS, "node store must remain open during vfsManager.UnmountAll")
	require.True(t, nodeClosedAfter)
	require.Equal(t, []string{"vfs_unmount_all", "sync_drain", "node_close"}, events)
}

func TestStep32_RunWithConfig_GivenWorkspaceServer_WhenShutdownOccurs_ThenDrainsSessionsBeforeSyncDrainAndNodeClose(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	sockDir, err := os.MkdirTemp("/tmp", "bowl-main-ws-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	wsSockPath := filepath.Join(sockDir, "ws.sock")
	wsAddr := "unix://" + wsSockPath
	tokenSecret := "main-test-wschan-secret-key"

	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = false
	obsCfg.OtelEnabled = false

	dataDir := t.TempDir()
	cfg := &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       3 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth: config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		},
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              0,
			StorageDataDirVal:         dataDir,
		},
		Workspace: config.WorkspaceConfig{
			AddrVal:        wsAddr,
			TokenSecretVal: tokenSecret,
		},
	}

	var (
		mu               sync.Mutex
		events           []string
		wsClosedAtDrain  bool
		nodeAliveAtDrain bool
		sessionsAtDrain  int
	)
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	hooks := shutdownObserverHooks{
		onWorkspaceDrain: func(ctx context.Context, nodeAlive func(context.Context) bool, activeSessions int) {
			record("workspace_drain")
			_, dialErr := net.DialTimeout("unix", wsSockPath, 100*time.Millisecond)
			wsClosedAtDrain = dialErr != nil
			nodeAliveAtDrain = nodeAlive(ctx)
			sessionsAtDrain = activeSessions
		},
		onVFSUnmountAll: func(context.Context, func(context.Context) bool) {
			record("vfs_unmount_all")
		},
		onSyncDrain: func() {
			record("sync_drain")
		},
		onNodeClose: func() {
			record("node_close")
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	httpClient := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+adminAddr+"/readyz", http.NoBody)
		if reqErr != nil {
			return false
		}
		resp, doErr := httpClient.Do(req)
		if doErr != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 3*time.Second, 15*time.Millisecond)

	rpcClient := storagev1connect.NewStorageServiceClient(&http.Client{}, "http://"+pubAddr)
	createResp, err := rpcClient.CreateDisk(context.Background(), connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "ws-shutdown-disk",
		MaxBytes: 64 << 20,
	}))
	require.NoError(t, err)
	diskID, err := uuid.Parse(createResp.Msg.GetDisk().GetDiskId())
	require.NoError(t, err)

	tok, err := wschan.IssueToken([]byte(tokenSecret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		ExpiresAt: time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	var guestClient *wschan.Client
	require.Eventually(t, func() bool {
		c, _, dialErr := wschan.Dial(context.Background(), wsAddr, wschan.ClientOptions{})
		if dialErr != nil {
			return false
		}
		guestClient = c
		return true
	}, 3*time.Second, 15*time.Millisecond)
	defer func() { _ = guestClient.Close() }()

	_, err = guestClient.Mount(context.Background(), wschan.MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  tok,
	})
	require.NoError(t, err)

	cancel()
	select {
	case gotErr := <-errCh:
		require.NoError(t, gotErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runWithConfigAndHooks did not finish shutdown cleanly")
	}

	select {
	case <-guestClient.Fenced():
	case <-time.After(2 * time.Second):
		t.Fatal("active guest workspace client was not fenced on host shutdown")
	}

	require.True(t, wsClosedAtDrain, "workspace listener must stop accepting before session drain")
	require.True(t, nodeAliveAtDrain, "node store must remain alive during workspace session drain")
	require.Equal(t, 1, sessionsAtDrain, "active guest session must be present when workspace drain begins")
	require.Equal(t, []string{"workspace_drain", "vfs_unmount_all", "sync_drain", "node_close"}, events)

	reopened, err := disk.OpenNode(disk.NodeOptions{DataDir: dataDir})
	require.NoError(t, err)
	defer func() { _ = reopened.Close(context.Background()) }()
	mounts, err := reopened.ListMounts(context.Background(), diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts, "workspace session drain must release mount leases before node close")
}

func TestStep43_RunWithConfig_GivenHostMountSocket_WhenShutdownOccurs_ThenDrainsBlkDevicesBeforeNodeCloseAndIsolatesTCP(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	sockDir, err := os.MkdirTemp("/tmp", "bowl-main-blk-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "host.sock")

	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = false
	obsCfg.OtelEnabled = false

	cfg := &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       3 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth: config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		},
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              0,
			StorageDataDirVal:         t.TempDir(),
		},
		HostMount: config.HostMountConfig{
			SocketPathVal: sockPath,
		},
	}

	var (
		mu              sync.Mutex
		events          []string
		udsClosedAtBlk  bool
		nodeAliveAtBlk  bool
		nodeClosedAfter bool
	)
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	hooks := shutdownObserverHooks{
		onBlkDetachAll: func(ctx context.Context, nodeAlive func(context.Context) bool) {
			record("blk_detach_all")
			_, dialErr := net.DialTimeout("unix", sockPath, 100*time.Millisecond)
			udsClosedAtBlk = dialErr != nil
			nodeAliveAtBlk = nodeAlive(ctx)
		},
		onVFSUnmountAll: func(context.Context, func(context.Context) bool) {
			record("vfs_unmount_all")
		},
		onSyncDrain: func() {
			record("sync_drain")
		},
		onNodeClose: func() {
			record("node_close")
			nodeClosedAfter = true
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	udsClient := hostclient.NewClient(sockPath)
	defer udsClient.CloseIdleConnections()
	require.Eventually(t, func() bool {
		devs, listErr := udsClient.ListBlockDevices(context.Background())
		return listErr == nil && len(devs) == 0
	}, 3*time.Second, 15*time.Millisecond)

	httpClient := &http.Client{Timeout: time.Second}
	for _, targetURL := range []string{
		"http://" + pubAddr + hostclient.PathBlkAttach,
		"http://" + pubAddr + hostclient.PathBlkDetach,
		"http://" + pubAddr + hostclient.PathBlkDevices,
		"http://" + adminAddr + hostclient.PathBlkAttach,
		"http://" + adminAddr + hostclient.PathBlkDetach,
		"http://" + adminAddr + hostclient.PathBlkDevices,
	} {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, targetURL, http.NoBody)
		require.NoError(t, reqErr)
		resp, doErr := httpClient.Do(req)
		require.NoError(t, doErr)
		_ = resp.Body.Close()
		require.Equal(t, http.StatusNotFound, resp.StatusCode, "TCP endpoint %s must never expose blk routes", targetURL)
	}

	cancel()
	select {
	case gotErr := <-errCh:
		require.NoError(t, gotErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runWithConfigAndHooks did not finish shutdown cleanly")
	}

	require.True(t, udsClosedAtBlk, "host UDS server must shut down before blkManager.DetachAll")
	require.True(t, nodeAliveAtBlk, "node store must remain open during blkManager.DetachAll")
	require.True(t, nodeClosedAfter)
	require.Equal(t, []string{"blk_detach_all", "vfs_unmount_all", "sync_drain", "node_close"}, events)
}

func TestC2Step11And12_RunWithConfig_WiresAllowOtherGateAndWschanGrantV2Hardening(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	sockDir, err := os.MkdirTemp("/tmp", "bowl-c2-s2-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	hostSock := filepath.Join(sockDir, "host.sock")
	wsAddr := "unix://" + filepath.Join(sockDir, "ws.sock")
	mountRoot := t.TempDir()
	tokenSecret := "bowld-c2-s2-wiring-secret-32byte"
	curUID := uint32(os.Getuid())

	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = false
	obsCfg.OtelEnabled = false

	cfg := &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       3 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth: config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		},
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              0,
			StorageDataDirVal:         t.TempDir(),
		},
		HostMount: config.HostMountConfig{
			SocketPathVal: hostSock,
			MountRootVal:  mountRoot,
		},
		Workspace: config.WorkspaceConfig{
			AddrVal:        wsAddr,
			TokenSecretVal: tokenSecret,
			MaxTokenTTLVal: 5 * time.Minute,
			PeerUIDVal:     strconv.FormatUint(uint64(curUID), 10),
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()

	udsClient := hostclient.NewClient(hostSock)
	defer udsClient.CloseIdleConnections()
	require.Eventually(t, func() bool {
		_, listErr := udsClient.ListMounts(context.Background())
		return listErr == nil
	}, 3*time.Second, 15*time.Millisecond)

	rpcClient := storagev1connect.NewStorageServiceClient(&http.Client{}, "http://"+pubAddr)
	createResp, err := rpcClient.CreateDisk(context.Background(), connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "c2-s2-wiring-disk",
		MaxBytes: 64 << 20,
	}))
	require.NoError(t, err)
	diskIDStr := createResp.Msg.GetDisk().GetDiskId()
	diskID, err := uuid.Parse(diskIDStr)
	require.NoError(t, err)

	mp := filepath.Join(mountRoot, "deny-allow-other")
	require.NoError(t, os.MkdirAll(mp, 0o755))
	_, mountErr := udsClient.Mount(context.Background(), hostclient.MountRequest{
		DiskID:     diskIDStr,
		MountPoint: mp,
		AllowOther: true,
	})
	var apiErr *hostclient.APIError
	require.ErrorAs(t, mountErr, &apiErr)
	require.Equal(t, hostclient.CodePermissionDenied, apiErr.Code)
	require.Contains(t, apiErr.Message, "allow_other")

	tooLongTok, err := wschan.IssueToken([]byte(tokenSecret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerUID:   &curUID,
		ExpiresAt: time.Now().Add(30 * time.Minute),
	})
	require.NoError(t, err)
	var wsCli *wschan.Client
	require.Eventually(t, func() bool {
		c, _, dErr := wschan.Dial(context.Background(), wsAddr, wschan.ClientOptions{})
		if dErr != nil {
			return false
		}
		wsCli = c
		return true
	}, 3*time.Second, 15*time.Millisecond)
	_, err = wsCli.Mount(context.Background(), wschan.MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  tooLongTok,
	})
	require.ErrorIs(t, err, wschan.ErrAuthFailed, "bowld must enforce STORAGE_WSCHAN_MAX_TOKEN_TTL")
	require.NoError(t, wsCli.Close())

	goodTok, err := wschan.IssueToken([]byte(tokenSecret), wschan.Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerUID:   &curUID,
		ExpiresAt: time.Now().Add(2 * time.Minute),
	})
	require.NoError(t, err)
	wsCliOK, _, err := wschan.Dial(context.Background(), wsAddr, wschan.ClientOptions{})
	require.NoError(t, err)
	_, err = wsCliOK.Mount(context.Background(), wschan.MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  goodTok,
	})
	require.NoError(t, err)
	require.NoError(t, wsCliOK.Unmount(context.Background()))
	require.NoError(t, wsCliOK.Close())

	wsCliReplay, _, err := wschan.Dial(context.Background(), wsAddr, wschan.ClientOptions{})
	require.NoError(t, err)
	_, err = wsCliReplay.Mount(context.Background(), wschan.MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  goodTok,
	})
	require.ErrorIs(t, err, wschan.ErrTokenReplayed)
	require.NoError(t, wsCliReplay.Close())

	_ = adminAddr
	cancel()
	select {
	case gotErr := <-errCh:
		require.NoError(t, gotErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runWithConfig did not stop cleanly")
	}
}
