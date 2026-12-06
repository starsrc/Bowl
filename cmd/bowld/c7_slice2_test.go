package main

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/sandbox"
)

func TestC7Step53_Bowld_GivenOrphanSnapshotInsideAndOutsideSnapshotDir_WhenStarted_ThenCleansContainedOrphanAndFailsClosedOnEscapingPath(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: "test-c7-snapshot-reconcile-token",
	})
	cfg.Compute = validBowldComputeConfig(t, "")
	stateDir := cfg.Compute.ResolvedStateDir(cfg.Meta.DataDir())
	snapshotDir := cfg.Compute.ResolvedSnapshotDir(cfg.Meta.DataDir())

	orphanSnapDir := filepath.Join(snapshotDir, "snap-orphan-1")
	require.NoError(t, os.MkdirAll(orphanSnapDir, 0o750))
	orphanVMState := filepath.Join(orphanSnapDir, "vmstate")
	orphanMem := filepath.Join(orphanSnapDir, "mem")
	require.NoError(t, os.WriteFile(orphanVMState, []byte("orphan-vmstate"), 0o600))
	require.NoError(t, os.WriteFile(orphanMem, []byte("orphan-mem"), 0o600))

	hibSnapDir := filepath.Join(snapshotDir, "snap-hib-ready")
	require.NoError(t, os.MkdirAll(hibSnapDir, 0o750))
	hibVMState := filepath.Join(hibSnapDir, "vmstate")
	hibMem := filepath.Join(hibSnapDir, "mem")
	require.NoError(t, os.WriteFile(hibVMState, []byte("hib-vmstate"), 0o600))
	require.NoError(t, os.WriteFile(hibMem, []byte("hib-mem"), 0o600))

	seedStore, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: cfg.Compute.UIDPoolStart(),
		UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
	})
	require.NoError(t, err)

	_, err = seedStore.CreateSnapshotIntent(context.Background(), computestore.CreateSnapshotIntentRequest{
		SnapshotID:  "snap-orphan-1",
		SandboxID:   "sb-crashed",
		Kind:        computestore.SnapshotKindCheckpoint,
		MemMode:     computestore.SnapshotMemModeFull,
		VMStatePath: orphanVMState,
		MemFilePath: orphanMem,
	})
	require.NoError(t, err)

	hibSB, err := seedStore.ReserveSpawnIntent(context.Background(), computestore.SpawnIntentRequest{
		SandboxID: "sb-hibernated",
	})
	require.NoError(t, err)
	_, err = seedStore.MarkRunning(context.Background(), hibSB.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 9001})
	require.NoError(t, err)
	_, err = seedStore.CreateSnapshotIntent(context.Background(), computestore.CreateSnapshotIntentRequest{
		SnapshotID:  "snap-hib-ready",
		SandboxID:   "sb-hibernated",
		Kind:        computestore.SnapshotKindHibernate,
		MemMode:     computestore.SnapshotMemModeFull,
		VMStatePath: hibVMState,
		MemFilePath: hibMem,
	})
	require.NoError(t, err)
	_, err = seedStore.MarkSnapshotReady(context.Background(), "snap-hib-ready", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)
	_, err = seedStore.MarkHibernated(context.Background(), hibSB.SandboxInstanceUID, "snap-hib-ready")
	require.NoError(t, err)
	require.NoError(t, seedStore.Close())

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()

	waitAdminReadyz(t, adminAddr)

	_, statOrphanErr := os.Stat(orphanMem)
	require.ErrorIs(t, statOrphanErr, os.ErrNotExist)
	_, statHibErr := os.Stat(hibMem)
	require.NoError(t, statHibErr)

	cancel()
	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("bowld did not stop cleanly")
	}

	reopened, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: cfg.Compute.UIDPoolStart(),
		UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
	})
	require.NoError(t, err)
	_, err = reopened.GetSnapshot(context.Background(), "snap-orphan-1")
	require.ErrorIs(t, err, computestore.ErrSnapshotNotFound)
	gotHibSnap, err := reopened.GetSnapshot(context.Background(), "snap-hib-ready")
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateReady, gotHibSnap.State)
	gotHibSB, err := reopened.GetBySandboxID(context.Background(), "sb-hibernated")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, gotHibSB.State)

	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "precious.bin")
	require.NoError(t, os.WriteFile(outsideFile, []byte("do-not-delete"), 0o600))
	_, err = reopened.CreateSnapshotIntent(context.Background(), computestore.CreateSnapshotIntentRequest{
		SnapshotID:  "snap-escape-attempt",
		SandboxID:   "sb-escape",
		Kind:        computestore.SnapshotKindCheckpoint,
		MemMode:     computestore.SnapshotMemModeFull,
		MemFilePath: outsideFile,
	})
	require.NoError(t, err)
	require.NoError(t, reopened.Close())

	escapeCtx, escapeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer escapeCancel()
	escapeErr := runWithConfigAndHooks(escapeCtx, cfg, shutdownObserverHooks{
		orphanCleaner: computestore.OrphanCleanerFunc(func(_ context.Context, _ computestore.SandboxRecord) error {
			return nil
		}),
	})
	require.Error(t, escapeErr)
	require.Contains(t, escapeErr.Error(), "outside allowed snapshot base")

	gotBytes, readErr := os.ReadFile(outsideFile)
	require.NoError(t, readErr)
	require.Equal(t, "do-not-delete", string(gotBytes))
}

func TestC7Step53_Bowld_GivenComputeEnabledWithC7Knobs_WhenStartedAndStopped_ThenWiresC7ManagerOptionsAndStopsIdleReaperBeforeVMAndStorageLIFO(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: "test-c7-lifo-reaper-token",
	})
	cfg.Compute = validBowldComputeConfig(t, "")
	customSnapDir := filepath.Join(t.TempDir(), "custom-snapshots")
	cfg.Compute.SnapshotDirVal = customSnapDir
	cfg.Compute.REAPMaxBytesVal = 32 << 20
	cfg.Compute.REAPGlobalMaxBytesVal = 128 << 20
	cfg.Compute.RestoreBackendVal = config.ComputeRestoreBackendFile
	cfg.Compute.MaxForkFanoutVal = 12
	cfg.Compute.IdleTimeoutVal = 2 * time.Minute
	cfg.Compute.MaxDiffChainDepthVal = 6
	cfg.Compute.AutoCheckpointVal = true

	wsDir, err := os.MkdirTemp("/tmp", "bws-c7-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(wsDir) })
	cfg.Workspace = config.WorkspaceConfig{
		AddrVal:        "unix://" + filepath.Join(wsDir, "ws.sock"),
		TokenSecretVal: "test-ws-secret-c7-0123456789",
	}

	var (
		mu           sync.Mutex
		gotMgrOpts   sandbox.ManagerOptions
		hasMgrOpts   bool
		cleanupOrder []string
	)
	record := func(name string) {
		mu.Lock()
		cleanupOrder = append(cleanupOrder, name)
		mu.Unlock()
	}

	hooks := shutdownObserverHooks{
		orphanCleaner: computestore.OrphanCleanerFunc(func(_ context.Context, _ computestore.SandboxRecord) error {
			return nil
		}),
		onSandboxManagerOptions: func(opts sandbox.ManagerOptions) {
			mu.Lock()
			gotMgrOpts = opts
			hasMgrOpts = true
			mu.Unlock()
		},
		onIdleReaperStop: func() {
			record("idle-reaper")
		},
		onVMShutdown: func(_ context.Context, _ func(context.Context) bool) {
			record("VM")
		},
		onWorkspaceDrain: func(_ context.Context, _ func(context.Context) bool, _ int) {
			record("wschan")
		},
		onBlkDetachAll: func(_ context.Context, _ func(context.Context) bool) {
			record("blk")
		},
		onVFSUnmountAll: func(_ context.Context, _ func(context.Context) bool) {
			record("vfs")
		},
		onSyncDrain: func() {
			record("syncer")
		},
		onComputeStoreClose: func() {
			record("computestore")
		},
		onNodeClose: func() {
			record("NodeStore")
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	waitAdminReadyz(t, adminAddr)

	mu.Lock()
	captured := hasMgrOpts
	opts := gotMgrOpts
	mu.Unlock()
	require.True(t, captured)
	require.Equal(t, customSnapDir, opts.SnapshotDir)
	require.NotNil(t, opts.GlobalBudget)
	require.Equal(t, uint64(128<<20), opts.GlobalBudget.Limit())
	require.Equal(t, uint64(32<<20), opts.PerVMREAPMaxBytes)
	require.Equal(t, firecracker.MemBackendFile, opts.RestoreBackend)
	require.Equal(t, 12, opts.MaxForkFanout)
	require.Equal(t, 2*time.Minute, opts.IdleTimeout)
	require.Equal(t, 6, opts.MaxDiffChainDepth)
	require.True(t, opts.AutoCheckpoint)

	cancel()
	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("bowld did not stop cleanly")
	}

	mu.Lock()
	gotOrder := append([]string(nil), cleanupOrder...)
	mu.Unlock()
	require.Equal(t, []string{
		"idle-reaper",
		"VM",
		"wschan",
		"blk",
		"vfs",
		"syncer",
		"computestore",
		"NodeStore",
	}, gotOrder)
}

func TestC7Step53_Bowld_GivenStorageOnlyWithInvalidC7ComputeEnv_ThenSkipsC7Validation(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	dataDir := filepath.Join(t.TempDir(), "data")

	t.Setenv("SERVER_HOST", "127.0.0.1")
	t.Setenv("SERVER_PORT", strconv.Itoa(pubPort))
	t.Setenv("INTERNAL_SERVER_HOST", "127.0.0.1")
	t.Setenv("INTERNAL_SERVER_PORT", strconv.Itoa(adminPort))
	t.Setenv("DATA_DIR", dataDir)
	t.Setenv("OBS_ADMIN_ADDR", "off")
	t.Setenv("OTEL_ENABLED", "false")
	t.Setenv("BOWL_AUTH_TOKEN", "test-storage-only-c7-token")
	t.Setenv("BOWL_COMPUTE_ENABLED", "true")
	t.Setenv("BOWL_COMPUTE_MAX_FORK_FANOUT", "99")
	t.Setenv("BOWL_COMPUTE_IDLE_TIMEOUT", "-1m")
	t.Setenv("BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH", "0")
	t.Setenv("BOWL_COMPUTE_SNAPSHOT_DIR", "relative/snapshots")

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- runMainWithContext(ctx, []string{"serve", "--storage-only"}, &stdout, &stderr, nil)
	}()

	waitAdminReadyz(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort)))

	_, statStateErr := os.Stat(filepath.Join(dataDir, config.DefaultComputeStateDirName))
	require.ErrorIs(t, statStateErr, os.ErrNotExist)
	_, statSnapErr := os.Stat(filepath.Join(dataDir, config.DefaultComputeSnapshotDirName))
	require.ErrorIs(t, statSnapErr, os.ErrNotExist)

	cancel()
	select {
	case code := <-codeCh:
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
	case <-time.After(5 * time.Second):
		t.Fatal("bowld --storage-only did not exit cleanly")
	}
}
