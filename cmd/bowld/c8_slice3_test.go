package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/bowlvs"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/sandbox"
)

type fakeBowlVSBackend struct {
	mu           sync.Mutex
	nextIfIndex  uint32
	createdTAPs  map[string]bowlvs.BackendCreateTAPRequest
	destroyed    []string
	cleanedTaps  []string
	closed       bool
	destroyCount atomic.Int32
}

func newFakeBowlVSBackend() *fakeBowlVSBackend {
	return &fakeBowlVSBackend{
		nextIfIndex: 10,
		createdTAPs: make(map[string]bowlvs.BackendCreateTAPRequest),
	}
}

func (b *fakeBowlVSBackend) Init(_ context.Context, _ bowlvs.BackendInitConfig) (bowlvs.PreBoundSockets, error) {
	return bowlvs.NewClosedPreBoundSockets(), nil
}

func (b *fakeBowlVSBackend) CreateTAP(_ context.Context, req bowlvs.BackendCreateTAPRequest) (uint32, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextIfIndex++
	b.createdTAPs[req.TapName] = req
	return b.nextIfIndex, nil
}

func (b *fakeBowlVSBackend) UpdateTAPRate(_ context.Context, _ uint32, _ bowlvs.TapConfig) error {
	return nil
}

func (b *fakeBowlVSBackend) DestroyTAP(_ context.Context, tapName string, _ uint32, _ bowlvs.Slot) error {
	b.mu.Lock()
	b.destroyed = append(b.destroyed, tapName)
	b.mu.Unlock()
	b.destroyCount.Add(1)
	return nil
}

func (b *fakeBowlVSBackend) CleanOrphanTAP(_ context.Context, tapName string) error {
	b.mu.Lock()
	b.cleanedTaps = append(b.cleanedTaps, tapName)
	b.mu.Unlock()
	return nil
}

func (b *fakeBowlVSBackend) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	return nil
}

type fakeEgressChild struct {
	pid    int
	exitCh chan struct{}
	once   sync.Once
}

func newFakeEgressChild(pid int) *fakeEgressChild {
	return &fakeEgressChild{
		pid:    pid,
		exitCh: make(chan struct{}),
	}
}

func (c *fakeEgressChild) PID() int { return c.pid }
func (c *fakeEgressChild) Wait() error {
	<-c.exitCh
	return nil
}
func (c *fakeEgressChild) SignalStop() error {
	c.once.Do(func() { close(c.exitCh) })
	return nil
}
func (c *fakeEgressChild) Kill() error {
	c.once.Do(func() { close(c.exitCh) })
	return nil
}

func startInMemoryBowldNetworkController(t *testing.T, netns string) (*bowldNetworkController, *fakeBowlVSBackend, *egress.SlotTable) {
	t.Helper()
	backend := newFakeBowlVSBackend()
	dp, err := bowlvs.NewController(context.Background(), bowlvs.ControllerConfig{
		NetNSName:              netns,
		IPv4CIDR:               config.DefaultComputeNetworkCIDR,
		IPv6CIDR:               config.DefaultComputeNetworkIPv6CIDR,
		SlotCooldown:           5 * time.Second,
		DefaultRateBytesPerSec: config.DefaultComputeEgressDefaultBPS,
		Backend:                backend,
	})
	require.NoError(t, err)

	slots := egress.NewSlotTable(egress.SlotTableOptions{})
	ipcSrv := egress.NewIPCServer(slots)

	sup, err := egress.NewSupervisor(egress.SupervisorConfig{
		EgressUID: 65532,
		EgressGID: 65532,
		SpawnFunc: func(_ context.Context) (egress.ChildProcess, net.Conn, error) {
			parentConn, childConn := net.Pipe()
			child := newFakeEgressChild(4242)
			go func() {
				_ = ipcSrv.ServeConn(context.Background(), childConn)
				_ = childConn.Close()
			}()
			return child, parentConn, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, sup.Start(context.Background()))

	ctrl := newBowldNetworkControllerWithDeps(
		netns,
		dp,
		sup,
		config.DefaultComputeEgressDefaultBPS,
		config.DefaultComputeEgressMaxConnsPerSandbox,
		config.DefaultComputeEgressMaxDNSQPSPerSandbox,
	)
	return ctrl, backend, slots
}

func TestC8Step63_BowldNetworkController_GivenAllocateRegisterDenialsReleaseAndCleanOrphan_ThenWiresBowlVSAndEgress(t *testing.T) {
	ctrl, backend, slots := startInMemoryBowldNetworkController(t, "bowl-data")
	t.Cleanup(func() {
		_ = ctrl.Close(context.Background())
	})

	require.Equal(t, "/run/netns/bowl-data", ctrl.NetNSPath())
	require.NoError(t, ctrl.Healthy())

	uid := uuid.Must(uuid.NewV7())
	alloc, err := ctrl.Allocate(context.Background(), sandbox.NetworkAllocateRequest{
		SandboxID:          "sb-net-ctrl",
		SandboxInstanceUID: uid,
		JailerUID:          10001,
		JailerGID:          10001,
		EgressPolicy: &sandbox.EgressPolicy{
			DefaultDeny:     true,
			AllowedDomains:  []string{"api.github.com"},
			AllowedPorts:    []uint16{443},
			RateBytesPerSec: 4000000,
			MaxConns:        32,
			MaxDNSQPS:       15,
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, alloc.TapName)
	require.LessOrEqual(t, len(alloc.TapName), 15)
	require.NotEmpty(t, alloc.SlotIPv4)
	require.NotEmpty(t, alloc.SlotIPv6)
	require.NotEmpty(t, alloc.GuestMAC)
	require.Positive(t, alloc.Generation)

	require.NoError(t, ctrl.BatchRegister(context.Background(), []sandbox.NetworkAllocation{alloc}))

	slotAddr := netip.MustParseAddr(alloc.SlotIPv4)
	snap, ok := slots.Lookup(slotAddr)
	require.True(t, ok)
	require.Equal(t, uid.String(), snap.SandboxInstanceUID)
	require.True(t, snap.Policy.DefaultDeny)
	require.Equal(t, 32, snap.Policy.MaxConns)

	slots.RecordDenial(uid.String(), alloc.Generation, egress.DenialSSRF, "169.254.169.254:80")
	stats, err := ctrl.GetDenialStats(context.Background(), uid)
	require.NoError(t, err)
	require.Equal(t, "ssrf", stats.LastReason)
	require.Equal(t, "169.254.169.254:80", stats.LastTarget)
	require.Equal(t, uint64(1), stats.Counts["ssrf"])

	require.NoError(t, ctrl.Release(context.Background(), alloc))
	_, stillPresent := slots.Lookup(slotAddr)
	require.False(t, stillPresent)

	require.NoError(t, ctrl.CleanOrphanTAP(context.Background(), "btaporphan01"))
	backend.mu.Lock()
	cleaned := append([]string(nil), backend.cleanedTaps...)
	backend.mu.Unlock()
	require.Contains(t, cleaned, "btaporphan01")

	require.NoError(t, ctrl.Close(context.Background()))
	require.Error(t, ctrl.Healthy())
}

func TestC8Step63_Bowld_GivenNetworkEnabled_WhenStartedAndStopped_ThenInitsBeforeReconcileWiresTapCleanerAndUnwindsWithIndependentBudget(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: "test-c8-lifo-network-token",
	})
	cfg.ServerStopTimeout = 150 * time.Millisecond
	cfg.Compute = validBowldComputeConfig(t, "")
	cfg.Compute.NetworkEnabledVal = true
	cfg.Compute.NetworkNetNSVal = "bowl-data"

	stateDir := cfg.Compute.ResolvedStateDir(cfg.Meta.DataDir())
	seedStore, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: cfg.Compute.UIDPoolStart(),
		UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
	})
	require.NoError(t, err)
	orphanSB, err := seedStore.ReserveSpawnIntent(context.Background(), computestore.SpawnIntentRequest{
		SandboxID:   "sb-orphan-tap",
		NetworkMode: computestore.NetworkModeEgress,
		TapName:     "btapdead01",
		SlotIPv4:    "100.64.0.9",
	})
	require.NoError(t, err)
	require.Equal(t, "btapdead01", orphanSB.TapName)
	require.NoError(t, seedStore.Close())

	wsDir, err := os.MkdirTemp("/tmp", "bws-c8-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(wsDir) })
	cfg.Workspace = config.WorkspaceConfig{
		AddrVal:        "unix://" + filepath.Join(wsDir, "ws.sock"),
		TokenSecretVal: "test-ws-secret-c8-0123456789",
	}

	var (
		mu             sync.Mutex
		initEvents     []string
		cleanupOrder   []string
		gotMgrOpts     sandbox.ManagerOptions
		netCloseCtxErr error
		netCloseHasDL  bool
		backend        *fakeBowlVSBackend
	)
	recordInit := func(ev string) {
		mu.Lock()
		initEvents = append(initEvents, ev)
		mu.Unlock()
	}
	recordCleanup := func(name string) {
		mu.Lock()
		cleanupOrder = append(cleanupOrder, name)
		mu.Unlock()
	}

	hooks := shutdownObserverHooks{
		networkInit: func(_ context.Context, computeCfg config.ComputeConfig, _ *slog.Logger) (managedNetworkController, error) {
			recordInit("network-init")
			var ctrl *bowldNetworkController
			ctrl, backend, _ = startInMemoryBowldNetworkController(t, computeCfg.NetworkNetNS())
			return ctrl, nil
		},
		onBeforeReconcileOrphans: func() {
			recordInit("reconcile-orphans")
		},
		onSandboxManagerOptions: func(opts sandbox.ManagerOptions) {
			mu.Lock()
			gotMgrOpts = opts
			mu.Unlock()
		},
		vmStopper: func(vmCtx context.Context) error {
			<-vmCtx.Done()
			return errors.New("simulated slow vm shutdown timeout")
		},
		onIdleReaperStop: func() { recordCleanup("idle-reaper") },
		onVMShutdown:     func(_ context.Context, _ func(context.Context) bool) { recordCleanup("VM") },
		onNetworkShutdown: func(netCtx context.Context) {
			mu.Lock()
			netCloseCtxErr = netCtx.Err()
			_, netCloseHasDL = netCtx.Deadline()
			mu.Unlock()
			recordCleanup("compute-network")
		},
		onWorkspaceDrain:    func(_ context.Context, _ func(context.Context) bool, _ int) { recordCleanup("wschan") },
		onBlkDetachAll:      func(_ context.Context, _ func(context.Context) bool) { recordCleanup("blk") },
		onVFSUnmountAll:     func(_ context.Context, _ func(context.Context) bool) { recordCleanup("vfs") },
		onSyncDrain:         func() { recordCleanup("syncer") },
		onComputeStoreClose: func() { recordCleanup("computestore") },
		onNodeClose:         func() { recordCleanup("NodeStore") },
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	waitAdminReadyz(t, adminAddr)

	mu.Lock()
	gotInitEvents := append([]string(nil), initEvents...)
	mgrOpts := gotMgrOpts
	b := backend
	mu.Unlock()
	require.Equal(t, []string{"network-init", "reconcile-orphans"}, gotInitEvents)
	require.NotNil(t, mgrOpts.Network)
	require.Equal(t, "/run/netns/bowl-data", mgrOpts.Network.NetNSPath())

	b.mu.Lock()
	cleaned := append([]string(nil), b.cleanedTaps...)
	b.mu.Unlock()
	require.Contains(t, cleaned, "btapdead01")

	cancel()
	select {
	case runErr := <-errCh:
		require.ErrorContains(t, runErr, "simulated slow vm shutdown timeout")
	case <-time.After(5 * time.Second):
		t.Fatal("bowld did not stop cleanly")
	}

	mu.Lock()
	gotOrder := append([]string(nil), cleanupOrder...)
	gotNetCtxErr := netCloseCtxErr
	gotNetHasDL := netCloseHasDL
	mu.Unlock()

	require.NoError(t, gotNetCtxErr, "compute network teardown must receive fresh independent context budget")
	require.True(t, gotNetHasDL, "compute network teardown must receive a bounded timeout deadline")
	require.Equal(t, []string{
		"idle-reaper",
		"VM",
		"compute-network",
		"wschan",
		"blk",
		"vfs",
		"syncer",
		"computestore",
		"NodeStore",
	}, gotOrder)
}

func TestC8Step63_Bowld_GivenNetworkDisabledOrStorageOnly_ThenSkipsNetworkInit(t *testing.T) {
	t.Run("compute enabled with network disabled skips network init", func(t *testing.T) {
		pubPort := reserveFreePort(t)
		adminPort := reserveFreePort(t)
		adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

		cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
			TokenVal: "test-c8-net-disabled-token",
		})
		cfg.Compute = validBowldComputeConfig(t, "")
		cfg.Compute.NetworkEnabledVal = false

		var (
			networkInitCalled atomic.Bool
			gotNet            sandbox.NetworkController
		)
		hooks := shutdownObserverHooks{
			orphanCleaner: computestore.OrphanCleanerFunc(func(_ context.Context, _ computestore.SandboxRecord) error {
				return nil
			}),
			networkInit: func(_ context.Context, _ config.ComputeConfig, _ *slog.Logger) (managedNetworkController, error) {
				networkInitCalled.Store(true)
				return nil, errors.New("must not be called")
			},
			onSandboxManagerOptions: func(opts sandbox.ManagerOptions) {
				gotNet = opts.Network
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
		}()

		waitAdminReadyz(t, adminAddr)
		require.False(t, networkInitCalled.Load())
		require.Nil(t, gotNet)

		cancel()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(5 * time.Second):
			t.Fatal("bowld did not stop cleanly")
		}
	})

	t.Run("storage-only skips network validation and initialization", func(t *testing.T) {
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
		t.Setenv("BOWL_AUTH_TOKEN", "test-c8-storage-only-token")
		t.Setenv("BOWL_COMPUTE_ENABLED", "true")
		t.Setenv("BOWL_COMPUTE_NETWORK_ENABLED", "true")
		t.Setenv("BOWL_COMPUTE_NETWORK_CIDR", "invalid-cidr")

		ctx, cancel := context.WithCancel(context.Background())
		var stdout, stderr bytes.Buffer
		codeCh := make(chan int, 1)
		go func() {
			codeCh <- runMainWithContext(ctx, []string{"serve", "--storage-only"}, &stdout, &stderr, nil)
		}()

		waitAdminReadyz(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort)))
		cancel()
		select {
		case code := <-codeCh:
			require.Equal(t, 0, code, "stderr=%s", stderr.String())
		case <-time.After(5 * time.Second):
			t.Fatal("bowld --storage-only did not exit cleanly")
		}
	})
}
