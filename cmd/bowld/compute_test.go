package main

import (
	"bytes"
	"context"
	"errors"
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
)

func validBowldComputeConfig(t *testing.T, stateDir string) config.ComputeConfig {
	t.Helper()
	return config.ComputeConfig{
		EnabledVal:        true,
		FirecrackerBinVal: "/usr/bin/firecracker",
		JailerBinVal:      "/usr/bin/jailer",
		KernelPathVal:     "/var/lib/bowl/vmlinux",
		BaseEROFSPathVal:  "/var/lib/bowl/base.erofs",
		ChrootBaseDirVal:  filepath.Join(t.TempDir(), "jailer"),
		ParentCgroupVal:   "bowl",
		UIDPoolStartVal:   100000,
		UIDPoolEndVal:     100010,
		BaseMountModeVal:  config.ComputeBaseMountModeVirtioPmem,
		CPUTemplateVal:    config.ComputeCPUTemplateAuto,
		DefaultVCPUsVal:   2,
		DefaultMemMiBVal:  512,
		StateDirVal:       stateDir,
	}
}

func TestC4Step22_BowldCLI_GivenStorageOnlyFlagWithInvalidComputeEnv_ThenSkipsComputeValidationAndStoreCreation(t *testing.T) {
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
	t.Setenv("BOWL_AUTH_TOKEN", "test-storage-only-token")
	t.Setenv("BOWL_COMPUTE_ENABLED", "true")
	t.Setenv("BOWL_COMPUTE_BASE_MOUNT_MODE", "invalid-mode")
	t.Setenv("BOWL_COMPUTE_CPU_TEMPLATE", "invalid-cpu")
	t.Setenv("BOWL_COMPUTE_UID_POOL_START", "not-a-uint")
	t.Setenv("BOWL_COMPUTE_FIRECRACKER_BIN", "relative/path")

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- runMainWithContext(ctx, []string{"serve", "--storage-only"}, &stdout, &stderr, nil)
	}()

	waitAdminReadyz(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort)))

	_, statErr := os.Stat(filepath.Join(dataDir, config.DefaultComputeStateDirName))
	require.ErrorIs(t, statErr, os.ErrNotExist)

	cancel()
	select {
	case code := <-codeCh:
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
	case <-time.After(5 * time.Second):
		t.Fatal("bowld --storage-only did not exit cleanly")
	}
}

func TestC4Step22_Bowld_GivenComputeEnabledAndInvalidConfig_ThenFailsClosed(t *testing.T) {
	cfg := makeBowldTestConfig(t, reserveFreePort(t), reserveFreePort(t), config.AuthConfig{
		TokenVal: "test-compute-invalid-token",
	})
	cfg.Compute = validBowldComputeConfig(t, "")
	cfg.Compute.BaseMountModeVal = "unsupported-mode"

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err := runWithConfig(ctx, cfg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "BOWL_COMPUTE_BASE_MOUNT_MODE")
}

func TestC4Step22_23_Bowld_GivenComputeEnabledWithPersistedOrphan_WhenStarted_ThenReconcilesBeforeServingAndClosesInLIFOOrder(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: "test-compute-reconcile-token",
	})
	stateDir := filepath.Join(cfg.Meta.DataDir(), config.DefaultComputeStateDirName)
	cfg.Compute = validBowldComputeConfig(t, "")

	seedStore, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: cfg.Compute.UIDPoolStart(),
		UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
	})
	require.NoError(t, err)
	seeded, err := seedStore.ReserveSpawnIntent(context.Background(), computestore.SpawnIntentRequest{
		SandboxID:  "sb-crashed-startup",
		CgroupPath: "bowl/sb-crashed-startup",
		ChrootDir:  filepath.Join(cfg.Compute.ChrootBaseDir(), "sb-crashed-startup"),
	})
	require.NoError(t, err)
	require.NoError(t, seedStore.Close())

	var (
		mu               sync.Mutex
		cleanedSandboxes []string
		cleanupOrder     []string
	)
	recordCleanup := func(name string) {
		mu.Lock()
		cleanupOrder = append(cleanupOrder, name)
		mu.Unlock()
	}

	hooks := shutdownObserverHooks{
		orphanCleaner: computestore.OrphanCleanerFunc(func(_ context.Context, rec computestore.SandboxRecord) error {
			mu.Lock()
			cleanedSandboxes = append(cleanedSandboxes, rec.SandboxID)
			mu.Unlock()
			return nil
		}),
		onSyncDrain: func() {
			recordCleanup("sync drain")
		},
		onComputeStoreClose: func() {
			recordCleanup("compute state store")
		},
		onNodeClose: func() {
			recordCleanup("node store")
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	waitAdminReadyz(t, adminAddr)

	mu.Lock()
	gotCleaned := append([]string(nil), cleanedSandboxes...)
	mu.Unlock()
	require.Equal(t, []string{"sb-crashed-startup"}, gotCleaned)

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
	require.Equal(t, []string{"sync drain", "compute state store", "node store"}, gotOrder)

	reopened, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: cfg.Compute.UIDPoolStart(),
		UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.False(t, reopened.NeedsReconciliation())
	gotRec, err := reopened.Get(context.Background(), seeded.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateOrphaned, gotRec.State)
}

func TestC4Step23_Bowld_GivenComputeOrphanReconciliationFailure_WhenStarted_ThenFailsClosedWithoutServingAndClosesStore(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: "test-compute-reconcile-fail-token",
	})
	stateDir := filepath.Join(cfg.Meta.DataDir(), config.DefaultComputeStateDirName)
	cfg.Compute = validBowldComputeConfig(t, "")

	seedStore, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: cfg.Compute.UIDPoolStart(),
		UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
	})
	require.NoError(t, err)
	seeded, err := seedStore.ReserveSpawnIntent(context.Background(), computestore.SpawnIntentRequest{
		SandboxID:  "sb-stuck-orphan",
		CgroupPath: "bowl/sb-stuck-orphan",
		ChrootDir:  filepath.Join(cfg.Compute.ChrootBaseDir(), "sb-stuck-orphan"),
	})
	require.NoError(t, err)
	_, err = seedStore.MarkRunning(context.Background(), seeded.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 7777})
	require.NoError(t, err)
	require.NoError(t, seedStore.Close())

	var (
		mu           sync.Mutex
		cleanupOrder []string
	)
	boom := errors.New("orphan cgroup EBUSY")
	hooks := shutdownObserverHooks{
		orphanCleaner: computestore.OrphanCleanerFunc(func(_ context.Context, _ computestore.SandboxRecord) error {
			return boom
		}),
		onComputeStoreClose: func() {
			mu.Lock()
			cleanupOrder = append(cleanupOrder, "compute state store")
			mu.Unlock()
		},
		onNodeClose: func() {
			mu.Lock()
			cleanupOrder = append(cleanupOrder, "node store")
			mu.Unlock()
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err = runWithConfigAndHooks(ctx, cfg, hooks)
	require.ErrorIs(t, err, boom)
	require.Contains(t, err.Error(), "reconcile compute orphans")
	require.Equal(t, []string{"compute state store", "node store"}, cleanupOrder)

	reopened, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: cfg.Compute.UIDPoolStart(),
		UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.True(t, reopened.NeedsReconciliation())
	gotRec, err := reopened.Get(context.Background(), seeded.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, gotRec.State)
}

func TestC4Step29_Bowld_GivenComputeAndWorkspaceEnabled_WhenStopped_ThenExecutesLIFOVMBeforeStorageOrder(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: "test-lifo-vm-order-token",
	})
	cfg.Compute = validBowldComputeConfig(t, "")
	wsDir, err := os.MkdirTemp("/tmp", "bws-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(wsDir) })
	cfg.Workspace = config.WorkspaceConfig{
		AddrVal:        "unix://" + filepath.Join(wsDir, "ws.sock"),
		TokenSecretVal: "test-ws-secret-0123456789",
	}

	var (
		mu              sync.Mutex
		cleanupOrder    []string
		vmSawNodeAlive  bool
		wsSawNodeAlive  bool
		blkSawNodeAlive bool
		vfsSawNodeAlive bool
		vmStopCalled    bool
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
		vmStopper: func(_ context.Context) error {
			mu.Lock()
			vmStopCalled = true
			mu.Unlock()
			return nil
		},
		onVMShutdown: func(checkCtx context.Context, nodeAlive func(context.Context) bool) {
			mu.Lock()
			vmSawNodeAlive = nodeAlive(checkCtx)
			cleanupOrder = append(cleanupOrder, "VM")
			mu.Unlock()
		},
		onWorkspaceDrain: func(checkCtx context.Context, nodeAlive func(context.Context) bool, _ int) {
			mu.Lock()
			wsSawNodeAlive = nodeAlive(checkCtx)
			cleanupOrder = append(cleanupOrder, "wschan")
			mu.Unlock()
		},
		onBlkDetachAll: func(checkCtx context.Context, nodeAlive func(context.Context) bool) {
			mu.Lock()
			blkSawNodeAlive = nodeAlive(checkCtx)
			cleanupOrder = append(cleanupOrder, "blk")
			mu.Unlock()
		},
		onVFSUnmountAll: func(checkCtx context.Context, nodeAlive func(context.Context) bool) {
			mu.Lock()
			vfsSawNodeAlive = nodeAlive(checkCtx)
			cleanupOrder = append(cleanupOrder, "vfs")
			mu.Unlock()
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
	cancel()

	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("bowld did not stop cleanly")
	}

	mu.Lock()
	gotOrder := append([]string(nil), cleanupOrder...)
	gotVMStop := vmStopCalled
	gotVMAlive := vmSawNodeAlive
	gotWSAlive := wsSawNodeAlive
	gotBlkAlive := blkSawNodeAlive
	gotVFSAlive := vfsSawNodeAlive
	mu.Unlock()

	require.True(t, gotVMStop)
	require.True(t, gotVMAlive)
	require.True(t, gotWSAlive)
	require.True(t, gotBlkAlive)
	require.True(t, gotVFSAlive)
	require.Equal(t, []string{
		"VM",
		"wschan",
		"blk",
		"vfs",
		"syncer",
		"computestore",
		"NodeStore",
	}, gotOrder)
}
