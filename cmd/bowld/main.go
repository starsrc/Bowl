package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/starsrc/pkg/observability"

	computeapi "github.com/starsrc/bowl/internal/api/compute"
	e2bapi "github.com/starsrc/bowl/internal/api/e2b"
	"github.com/starsrc/bowl/internal/api/hostuds"
	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/api/storage"
	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/syncer"
	"github.com/starsrc/bowl/internal/syncer/s3store"
	"github.com/starsrc/bowl/internal/uffd"
	"github.com/starsrc/bowl/internal/version"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

type managedServer interface {
	Serve(net.Listener) error
	Shutdown(context.Context) error
	Close() error
}

type workspaceServerAdapter struct {
	srv *wschan.Server
}

func (a workspaceServerAdapter) Serve(ln net.Listener) error {
	err := a.srv.Serve(ln)
	if errors.Is(err, wschan.ErrServerClosed) {
		return http.ErrServerClosed
	}
	return err
}

func (a workspaceServerAdapter) Shutdown(_ context.Context) error {
	return a.srv.StopAccepting()
}

func (a workspaceServerAdapter) Close() error {
	return a.srv.StopAccepting()
}

type namedServer struct {
	name   string
	addr   string
	server managedServer
	listen func() (net.Listener, error)
}

type boundServer struct {
	name     string
	server   managedServer
	listener net.Listener
}

type cleanupHook struct {
	name string
	fn   func(context.Context) error
}

type shutdownObserverHooks struct {
	orphanCleaner            computestore.OrphanCleaner
	snapshotOrphanCleaner    computestore.SnapshotOrphanCleaner
	networkInit              func(ctx context.Context, cfg config.ComputeConfig, logger *slog.Logger) (managedNetworkController, error)
	onBeforeReconcileOrphans func()
	onSandboxManagerOptions  func(sandbox.ManagerOptions)
	extraRoutes              []storage.ExtraRoute
	vmStopper                func(ctx context.Context) error
	onIdleReaperStop         func()
	onVMShutdown             func(ctx context.Context, nodeAlive func(context.Context) bool)
	onNetworkShutdown        func(ctx context.Context)
	onWorkspaceDrain         func(ctx context.Context, nodeAlive func(context.Context) bool, activeSessions int)
	onBlkDetachAll           func(ctx context.Context, nodeAlive func(context.Context) bool)
	onVFSUnmountAll          func(ctx context.Context, nodeAlive func(context.Context) bool)
	onSyncDrain              func()
	onComputeStoreClose      func()
	onNodeClose              func()
}

const bowldUsage = `Usage: bowld [serve|egress|version] [flags]

Commands:
  serve    Start the Bowl host storage daemon (default when omitted)
  egress   Run the zero-privilege host egress proxy child process
  version  Print daemon version information

Flags:
  --storage-only                  Run storage services only
  --allow-insecure-loopback-dev   Allow unauthenticated control-plane access on loopback SERVER_HOST only
  -v, --version                   Print daemon version information
  -h, --help                      Show this help message
`

const bowldEgressUsage = `Usage: bowld egress [flags]

Flags:
  -h, --help                      Show this help message
`

func main() {
	os.Exit(runMain(os.Args[1:], os.Stdout, os.Stderr, nil))
}

func runMain(args []string, stdout, stderr io.Writer, serve func(context.Context) error) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runMainWithContext(ctx, args, stdout, stderr, serve)
}

func runMainWithContext(ctx context.Context, args []string, stdout, stderr io.Writer, serve func(context.Context) error) int {
	return runMainWithRunners(ctx, args, stdout, stderr, serve, nil)
}

func runMainWithRunners(
	ctx context.Context,
	args []string,
	stdout, stderr io.Writer,
	serve func(context.Context) error,
	runEgress func(context.Context) error,
) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}

	var flagArgs []string
	if len(args) > 0 {
		first := args[0]
		switch {
		case first == "-h" || first == "--help":
			_, _ = io.WriteString(stdout, bowldUsage)
			return 0
		case first == "version" || first == "-v" || first == "--version":
			if len(args) > 1 {
				fmt.Fprintf(stderr, "bowld: unexpected argument %q\n\n%s", args[1], bowldUsage)
				return 2
			}
			fmt.Fprintln(stdout, version.Format("bowld"))
			return 0
		case first == "serve":
			flagArgs = args[1:]
		case first == "egress":
			return runEgressCommand(ctx, args[1:], stdout, stderr, runEgress)
		case strings.HasPrefix(first, "-"):
			flagArgs = args
		default:
			fmt.Fprintf(stderr, "bowld: unknown subcommand %q\n\n%s", first, bowldUsage)
			return 2
		}
	}

	var (
		storageOnly              bool
		allowInsecureLoopbackDev bool
	)
	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.BoolVar(&storageOnly, "storage-only", false, "Run storage services only")
	fs.BoolVar(&allowInsecureLoopbackDev, "allow-insecure-loopback-dev", false, "Allow unauthenticated control-plane access on loopback SERVER_HOST only")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, bowldUsage)
			return 0
		}
		fmt.Fprintf(stderr, "bowld: %v\n\n%s", err, bowldUsage)
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "bowld: unexpected argument %q\n\n%s", fs.Arg(0), bowldUsage)
		return 2
	}
	if serve == nil {
		loadOpts := config.LoadOptions{
			AllowInsecureLoopbackDev: allowInsecureLoopbackDev,
			StorageOnly:              storageOnly,
		}
		serve = func(ctx context.Context) error {
			return runWithLoadOptions(ctx, loadOpts)
		}
	}

	if err := serve(ctx); err != nil {
		slog.Error("service terminated with error", "error", err)
		return 1
	}
	return 0
}

func runEgressCommand(
	ctx context.Context,
	args []string,
	stdout, stderr io.Writer,
	runEgress func(context.Context) error,
) int {
	fs := flag.NewFlagSet("bowld egress", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, bowldEgressUsage)
			return 0
		}
		fmt.Fprintf(stderr, "bowld egress: %v\n\n%s", err, bowldEgressUsage)
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "bowld egress: unexpected argument %q\n\n%s", fs.Arg(0), bowldEgressUsage)
		return 2
	}
	if runEgress == nil {
		runEgress = func(runCtx context.Context) error {
			return egress.RunChild(runCtx, defaultEgressChildConfig(stderr))
		}
	}
	if err := runEgress(ctx); err != nil {
		fmt.Fprintf(stderr, "bowld egress: %v\n", err)
		return 1
	}
	return 0
}

func runWithLoadOptions(ctx context.Context, opts config.LoadOptions) error {
	cfg, err := config.LoadWithOptions(opts)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	return runWithConfig(ctx, cfg)
}

func runWithConfig(ctx context.Context, cfg *config.Config) error {
	return runWithConfigAndHooks(ctx, cfg, shutdownObserverHooks{})
}

func runWithConfigAndHooks(ctx context.Context, cfg *config.Config, hooks shutdownObserverHooks) error {
	if err := cfg.Auth.ValidateForServer(cfg.ServerConfig); err != nil {
		return fmt.Errorf("validate auth config: %w", err)
	}
	if cfg.Compute.Enabled() {
		if err := cfg.Compute.Validate(); err != nil {
			return fmt.Errorf("validate compute config: %w", err)
		}
	}

	publicTLS, err := loadControlPlaneTLSConfig(cfg.Auth)
	if err != nil {
		return fmt.Errorf("load control-plane tls config: %w", err)
	}

	var (
		cleanups             []cleanupHook
		networkCtrl          managedNetworkController
		networkCleanupHooked bool
	)
	addCleanup := func(name string, fn func(context.Context) error) {
		cleanups = append(cleanups, cleanupHook{name: name, fn: fn})
	}
	abort := func(cause error) error {
		var netCloseErr error
		if networkCtrl != nil && !networkCleanupHooked {
			netStopCtx, netCancel := context.WithTimeout(context.Background(), cfg.StopTimeout())
			netCloseErr = networkCtrl.Close(netStopCtx)
			netCancel()
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.StopTimeout())
		defer cancel()
		return errors.Join(cause, netCloseErr, runCleanups(stopCtx, cleanups))
	}

	obsRT, err := observability.Setup(ctx, config.NewObservabilityConfig(&cfg.EnvConfig))
	if err != nil {
		return fmt.Errorf("setup observability: %w", err)
	}
	addCleanup("observability", obsRT.Shutdown)

	mp, err := storage.ConfigureFineBucketMeterProvider(obsRT, &cfg.TelemetryConfig, cfg)
	if err != nil {
		return abort(fmt.Errorf("configure fine-bucket meter provider: %w", err))
	}
	if mp != nil {
		addCleanup("meter provider", mp.Shutdown)
	}

	tp, err := storage.ConfigureTracerProvider(ctx, obsRT, &cfg.TelemetryConfig)
	if err != nil {
		return abort(fmt.Errorf("configure storage tracer provider: %w", err))
	}
	if tp != nil {
		addCleanup("tracer provider", tp.Shutdown)
	}

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:           cfg.Meta.DataDir(),
		CacheSizeBytes:    cfg.Meta.CacheSizeBytes(),
		MemTableSizeBytes: cfg.Meta.MemTableSizeBytes(),
		FileCacheSize:     cfg.Meta.FileCacheSize(),
		MaxOpenIdleDisks:  cfg.Meta.MaxOpenIdleDisks(),
		MaxOpenDisks:      cfg.Meta.MaxOpenDisks(),
		Logger:            obsRT.Logger(),
		DiskIdleTTL:       cfg.Meta.DiskIdleTTL(),
		GCIdleTTL:         cfg.Meta.GCIdleTTL(),
	})
	if err != nil {
		return abort(fmt.Errorf("open node store: %w", err))
	}
	addCleanup("node store", func(stopCtx context.Context) error {
		if hooks.onNodeClose != nil {
			hooks.onNodeClose()
		}
		return node.Close(stopCtx)
	})

	vfsBackendFactory := func(diskID uuid.UUID, branch string) vfs.Backend {
		return disk.NewBranchBackend(node, diskID, branch)
	}
	vfsManager := vfs.NewManager(node, vfsBackendFactory, obsRT.Logger())
	blkManager := blk.NewManager(node, obsRT.Logger())

	var sandboxMgr *sandbox.Manager
	if cfg.Compute.Enabled() {
		stateDir := cfg.Compute.ResolvedStateDir(cfg.Meta.DataDir())
		snapshotDir := cfg.Compute.ResolvedSnapshotDir(cfg.Meta.DataDir())
		computeStore, computeErr := computestore.Open(computestore.Options{
			Dir:          stateDir,
			UIDPoolStart: cfg.Compute.UIDPoolStart(),
			UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
		})
		if computeErr != nil {
			return abort(fmt.Errorf("open compute state store: %w", computeErr))
		}
		addCleanup("compute state store", func(_ context.Context) error {
			if hooks.onComputeStoreClose != nil {
				hooks.onComputeStoreClose()
			}
			return computeStore.Close()
		})

		var (
			tapCleaner       func(context.Context, string) error
			secCallbacks     = newBowldSecurityCallbacks(obsRT.Logger())
			secretVault      sandbox.SecretVault
			egressVaultStore *egress.SecretVault
		)
		var vaultErr error
		egressVaultStore, vaultErr = openBowldSecretVault(cfg.Compute, cfg.Meta.DataDir())
		if vaultErr != nil {
			return abort(fmt.Errorf("open compute secret vault: %w", vaultErr))
		}
		if egressVaultStore != nil {
			secretVault = newEgressVaultAdapter(egressVaultStore)
			addCleanup("compute secret vault", func(_ context.Context) error {
				return egressVaultStore.Close()
			})
		}

		if cfg.Compute.NetworkEnabled() {
			var netErr error
			if hooks.networkInit != nil {
				networkCtrl, netErr = hooks.networkInit(ctx, cfg.Compute, obsRT.Logger())
			} else {
				networkCtrl, netErr = newBowldNetworkControllerWithCallbacks(ctx, cfg.Compute, obsRT.Logger(), secCallbacks)
			}
			if netErr != nil {
				return abort(fmt.Errorf("initialize compute network: %w", netErr))
			}
			tapCleaner = networkCtrl.CleanOrphanTAP
		}

		osCleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
			AllowedChrootBaseDir:   cfg.Compute.ChrootBaseDir(),
			AllowedSnapshotBaseDir: snapshotDir,
			UblkCleaner:            blk.CleanupOrphanDevice,
			TapCleaner:             tapCleaner,
		})
		sandboxCleaner := hooks.orphanCleaner
		if sandboxCleaner == nil {
			sandboxCleaner = osCleaner
		}
		var snapshotCleaner computestore.SnapshotOrphanCleaner = osCleaner
		if hooks.snapshotOrphanCleaner != nil {
			snapshotCleaner = hooks.snapshotOrphanCleaner
		} else if hooks.orphanCleaner != nil {
			if sc, ok := hooks.orphanCleaner.(computestore.SnapshotOrphanCleaner); ok {
				snapshotCleaner = sc
			}
		}
		cleaner := computestore.CompositeOrphanCleaner{
			Sandbox:  sandboxCleaner,
			Snapshot: snapshotCleaner,
		}
		if hooks.onBeforeReconcileOrphans != nil {
			hooks.onBeforeReconcileOrphans()
		}
		report, recErr := computeStore.ReconcileOrphans(ctx, cleaner)
		if recErr != nil {
			return abort(fmt.Errorf("reconcile compute orphans: %w", recErr))
		}
		obsRT.Logger().Info(
			"configured compute state store",
			"compute", cfg.Compute,
			"state_dir", stateDir,
			"snapshot_dir", snapshotDir,
			"orphans_found", report.Found,
			"orphans_cleaned", report.Cleaned,
			"orphan_snapshots_found", report.SnapshotsFound,
			"orphan_snapshots_cleaned", report.SnapshotsCleaned,
		)

		restoreBackend, backendErr := resolveFirecrackerRestoreBackend(cfg.Compute.RestoreBackend())
		if backendErr != nil {
			return abort(fmt.Errorf("resolve compute restore backend: %w", backendErr))
		}
		globalBudget := uffd.NewGlobalBudget(cfg.Compute.REAPGlobalMaxBytes())
		previewDomain := ""
		if cfg.Compute.PreviewEnabled() {
			previewDomain = cfg.Compute.PreviewDomain()
		}
		mgrOpts := sandbox.ManagerOptions{
			Node:                     node,
			BlkManager:               blkManager,
			ComputeStore:             computeStore,
			FirecrackerBin:           cfg.Compute.FirecrackerBin(),
			JailerBin:                cfg.Compute.JailerBin(),
			KernelPath:               cfg.Compute.KernelPath(),
			BaseEROFSPath:            cfg.Compute.BaseEROFSPath(),
			BaseMountMode:            cfg.Compute.BaseMountMode(),
			CPUTemplatePolicy:        cfg.Compute.CPUTemplate(),
			ChrootBaseDir:            cfg.Compute.ChrootBaseDir(),
			ParentCgroup:             cfg.Compute.ParentCgroup(),
			DefaultVCPUs:             cfg.Compute.DefaultVCPUs(),
			DefaultMemMiB:            cfg.Compute.DefaultMemMiB(),
			SnapshotDir:              snapshotDir,
			GlobalBudget:             globalBudget,
			PerVMREAPMaxBytes:        cfg.Compute.REAPMaxBytes(),
			RestoreBackend:           restoreBackend,
			MaxForkFanout:            cfg.Compute.MaxForkFanout(),
			IdleTimeout:              cfg.Compute.IdleTimeout(),
			MaxDiffChainDepth:        cfg.Compute.MaxDiffChainDepth(),
			AutoCheckpoint:           cfg.Compute.AutoCheckpoint(),
			Network:                  networkCtrl,
			SecretVault:              secretVault,
			MITMEnabled:              cfg.Compute.MITMEnabled(),
			HITLDefaultAction:        sandbox.HITLAction(cfg.Compute.HITLDefaultAction()),
			HITLTimeout:              cfg.Compute.HITLTimeout(),
			PreviewDomain:            previewDomain,
			PreviewDefaultVisibility: sandbox.PreviewVisibility(cfg.Compute.PreviewDefaultVisibility()),
			TraceEnabled:             cfg.Compute.TraceEnabled(),
			Logger:                   obsRT.Logger(),
		}
		if hooks.onSandboxManagerOptions != nil {
			hooks.onSandboxManagerOptions(mgrOpts)
		}

		var mgrErr error
		sandboxMgr, mgrErr = sandbox.NewManager(mgrOpts)
		if mgrErr != nil {
			return abort(fmt.Errorf("create sandbox manager: %w", mgrErr))
		}
		secCallbacks.bind(sandboxMgr)
	}

	var (
		syncEngine  *syncer.Syncer
		objectStore syncer.ObjectStore
	)
	if cfg.S3.Enabled() {
		obsRT.Logger().Info("configuring s3 object store for sync", "s3", cfg.S3)
		s3Store, s3Err := s3store.New(s3store.Config{
			Endpoint:              cfg.S3.Endpoint(),
			Region:                cfg.S3.Region(),
			Bucket:                cfg.S3.Bucket(),
			Prefix:                cfg.S3.Prefix(),
			AccessKeyID:           cfg.S3.AccessKeyID(),
			SecretAccessKey:       cfg.S3.SecretAccessKey(),
			UsePathStyle:          cfg.S3.PathStyle(),
			ResponseHeaderTimeout: cfg.S3.ResponseHeaderTimeout(),
		})
		if s3Err != nil {
			return abort(fmt.Errorf("create s3 object store: %w", s3Err))
		}
		syncEngine, err = syncer.New(syncer.Options{
			Node:   node,
			Store:  s3Store,
			Peer:   nil,
			Logger: obsRT.Logger(),
		})
		if err != nil {
			return abort(fmt.Errorf("create syncer: %w", err))
		}
		objectStore = s3Store
	}

	httpMetrics := storage.NewHTTPMetrics()
	storageCollector := storage.NewMetricsCollector(node)
	if regErr := obsRT.RegisterCollector(httpMetrics, storageCollector); regErr != nil {
		return abort(fmt.Errorf("register metrics collectors: %w", regErr))
	}

	rpcBaseCtx, rpcBaseCancel := context.WithCancel(ctx)
	defer rpcBaseCancel()

	var (
		computeBackend  computeapi.Backend
		sandboxResolver storage.SandboxWorkspaceResolver
	)
	if sandboxMgr != nil {
		computeBackend = sandboxMgr
		sandboxResolver = storage.SandboxWorkspaceResolverFunc(func(resolveCtx context.Context, sandboxID string) (storage.SandboxWorkspace, error) {
			info, getErr := sandboxMgr.GetSandbox(resolveCtx, sandboxID)
			if getErr != nil {
				if errors.Is(getErr, sandbox.ErrNotFound) {
					return storage.SandboxWorkspace{}, storage.ErrSandboxNotFound
				}
				return storage.SandboxWorkspace{}, getErr
			}
			return storage.SandboxWorkspace{
				DiskID: info.WorkspaceDiskID,
				Branch: info.WorkspaceBranch,
			}, nil
		})
	}
	computeSrv, err := computeapi.New(computeapi.Params{
		Backend:      computeBackend,
		Auth:         cfg.Auth,
		ReadMaxBytes: cfg.ReadMaxBytes(),
		Logger:       obsRT.Logger(),
	})
	if err != nil {
		return abort(fmt.Errorf("create compute server: %w", err))
	}
	computePattern, computeHandler := computeSrv.HTTPHandler()
	extraRoutes := make([]storage.ExtraRoute, 0, 2+len(hooks.extraRoutes))
	extraRoutes = append(extraRoutes, storage.ExtraRoute{
		Pattern:        computePattern,
		Handler:        computeHandler,
		ExemptMaxBytes: true,
	})
	if sandboxMgr != nil && cfg.Compute.E2BEnabled() {
		e2bAuth := httpauth.NewAuthenticator(cfg.Auth)
		e2bHandler, e2bErr := e2bapi.NewHandler(e2bapi.HandlerOptions{
			Backend:       sandboxMgr,
			Workspace:     node,
			Authenticator: &e2bAuth,
			Logger:        obsRT.Logger(),
		})
		if e2bErr != nil {
			return abort(fmt.Errorf("create e2b handler: %w", e2bErr))
		}
		prefix := cfg.Compute.E2BPrefix()
		extraRoutes = append(extraRoutes, storage.ExtraRoute{
			Pattern:        prefix + "/",
			Handler:        http.StripPrefix(prefix, e2bHandler),
			ExemptMaxBytes: true,
		})
	}
	extraRoutes = append(extraRoutes, hooks.extraRoutes...)

	srv, err := storage.New(storage.Params{
		Config:             cfg.ServerConfig,
		Auth:               cfg.Auth,
		MetaCfg:            &cfg.Meta,
		Node:               node,
		Syncer:             syncEngine,
		ObjectStore:        objectStore,
		MaxConcurrentSyncs: cfg.S3.MaxConcurrentSyncs(),
		BaseContext:        func(net.Listener) context.Context { return rpcBaseCtx },
		Observability:      cfg,
		Telemetry:          &cfg.TelemetryConfig,
		AdminCfg:           cfg,
		Gatherer:           obsRT.Gatherer(),
		HTTPMetrics:        httpMetrics,
		Logger:             obsRT.Logger(),
		ExtraRoutes:        extraRoutes,
		SandboxResolver:    sandboxResolver,
	})
	if err != nil {
		return abort(fmt.Errorf("create storage server: %w", err))
	}
	obsRT.Logger().Info("configured control-plane auth", "auth", cfg.Auth)
	addCleanup("sync drain", func(stopCtx context.Context) error {
		if hooks.onSyncDrain != nil {
			hooks.onSyncDrain()
		}
		return srv.DrainSync(stopCtx)
	})
	addCleanup("vfs mounts", func(stopCtx context.Context) error {
		if hooks.onVFSUnmountAll != nil {
			hooks.onVFSUnmountAll(stopCtx, func(checkCtx context.Context) bool {
				_, listErr := node.ListDisks(checkCtx, disk.ListDisksQuery{})
				return listErr == nil
			})
		}
		return vfsManager.UnmountAll(stopCtx)
	})
	addCleanup("blk devices", func(stopCtx context.Context) error {
		if hooks.onBlkDetachAll != nil {
			hooks.onBlkDetachAll(stopCtx, func(checkCtx context.Context) bool {
				_, listErr := node.ListDisks(checkCtx, disk.ListDisksQuery{})
				return listErr == nil
			})
		}
		return blkManager.DetachAll(stopCtx)
	})

	publicHTTPServer := srv.HTTPServer()
	publicNamed := namedServer{name: "public", server: publicHTTPServer}
	if publicTLS != nil {
		publicHTTPServer.TLSConfig = publicTLS
		publicAddr := publicHTTPServer.Addr
		publicNamed.addr = publicAddr
		publicNamed.listen = func() (net.Listener, error) {
			tcpLn, listenErr := net.Listen("tcp", publicAddr)
			if listenErr != nil {
				return nil, listenErr
			}
			return tls.NewListener(tcpLn, publicTLS), nil
		}
	}

	servers := []namedServer{
		publicNamed,
	}
	if srv.AdminHTTPServer() != nil {
		servers = append(servers, namedServer{name: "admin", server: srv.AdminHTTPServer()})
	}
	if sandboxMgr != nil && cfg.Compute.PreviewEnabled() {
		previewSrv, prevErr := newPreviewHTTPServer(rpcBaseCtx, cfg, sandboxMgr, obsRT.Logger())
		if prevErr != nil {
			return abort(fmt.Errorf("create preview server: %w", prevErr))
		}
		servers = append(servers, namedServer{
			name:   "preview",
			addr:   cfg.Compute.PreviewListenAddr(),
			server: previewSrv,
		})
	}
	if cfg.HostMount.Enabled() {
		hostSrv, hostErr := hostuds.NewServer(hostuds.Options{
			Manager:           hostuds.NewVFSManagerAdapter(vfsManager),
			BlkManager:        hostuds.NewBlkManagerAdapter(blkManager),
			MountRoot:         cfg.HostMount.MountRoot(),
			AllowOther:        cfg.HostMount.AllowOther(),
			ReadHeaderTimeout: cfg.ReadHeaderTimeout(),
			Logger:            obsRT.Logger(),
		})
		if hostErr != nil {
			return abort(fmt.Errorf("create host mount server: %w", hostErr))
		}
		sockPath := cfg.HostMount.SocketPath()
		hostSrv.Addr = sockPath
		servers = append(servers, namedServer{
			name:   "host-uds",
			addr:   sockPath,
			server: hostSrv,
			listen: func() (net.Listener, error) {
				return hostuds.ListenUnix(sockPath)
			},
		})
	}

	if cfg.Workspace.Enabled() {
		wsTLS, tlsErr := loadWorkspaceTLSConfig(cfg.Workspace)
		if tlsErr != nil {
			return abort(fmt.Errorf("load workspace tls config: %w", tlsErr))
		}
		peerPolicy, policyErr := cfg.Workspace.PeerPolicy()
		if policyErr != nil {
			return abort(fmt.Errorf("parse workspace peer policy: %w", policyErr))
		}
		var wsAuth wschan.Authenticator
		if secret := cfg.Workspace.TokenSecret(); secret != "" {
			wsAuth = wschan.NewHMACAuthenticatorWithOptions([]byte(secret), wschan.HMACAuthenticatorOptions{
				MaxTTL: cfg.Workspace.MaxTokenTTL(),
			})
		}
		wsSrv := wschan.NewServer(wschan.ServerOptions{
			LeaseClient:    node,
			BackendFactory: vfsBackendFactory,
			DiskInfoGetter: node,
			Authenticator:  wsAuth,
			PeerPolicy:     peerPolicy,
			ReadTimeout:    cfg.Workspace.ReadTimeout(),
			WriteTimeout:   cfg.Workspace.WriteTimeout(),
			Logger:         obsRT.Logger(),
		})
		addCleanup("workspace sessions", func(stopCtx context.Context) error {
			if hooks.onWorkspaceDrain != nil {
				hooks.onWorkspaceDrain(stopCtx, func(checkCtx context.Context) bool {
					_, listErr := node.ListDisks(checkCtx, disk.ListDisksQuery{})
					return listErr == nil
				}, wsSrv.ActiveSessions())
			}
			return wsSrv.Shutdown(stopCtx)
		})
		listenCfg := wschan.ListenConfig{
			Addr:             cfg.Workspace.Addr(),
			AllowInsecureTCP: cfg.Workspace.AllowInsecureTCP(),
			TLSConfig:        wsTLS,
			PeerPolicy:       peerPolicy,
		}
		servers = append(servers, namedServer{
			name:   "workspace",
			addr:   cfg.Workspace.Addr(),
			server: workspaceServerAdapter{srv: wsSrv},
			listen: func() (net.Listener, error) {
				ln, _, lErr := wschan.Listen(listenCfg)
				return ln, lErr
			},
		})
	}

	if networkCtrl != nil || hooks.onNetworkShutdown != nil {
		netTeardownBudget := cfg.StopTimeout()
		networkCleanupHooked = true
		addCleanup("compute network", func(_ context.Context) error {
			netStopCtx, netCancel := context.WithTimeout(context.Background(), netTeardownBudget)
			defer netCancel()
			if hooks.onNetworkShutdown != nil {
				hooks.onNetworkShutdown(netStopCtx)
			}
			if networkCtrl != nil {
				return networkCtrl.Close(netStopCtx)
			}
			return nil
		})
	}

	if sandboxMgr != nil || cfg.Compute.Enabled() || hooks.vmStopper != nil || hooks.onVMShutdown != nil {
		vmTeardownBudget := cfg.StopTimeout()
		addCleanup("compute vms", func(_ context.Context) error {
			vmStopCtx, vmCancel := context.WithTimeout(context.Background(), vmTeardownBudget)
			defer vmCancel()
			if hooks.onVMShutdown != nil {
				hooks.onVMShutdown(vmStopCtx, func(checkCtx context.Context) bool {
					_, listErr := node.ListDisks(checkCtx, disk.ListDisksQuery{})
					return listErr == nil
				})
			}
			var vmErr error
			if hooks.vmStopper != nil {
				vmErr = errors.Join(vmErr, hooks.vmStopper(vmStopCtx))
			}
			if sandboxMgr != nil {
				vmErr = errors.Join(vmErr, sandboxMgr.StopAll(vmStopCtx))
			}
			return vmErr
		})
	}

	if sandboxMgr != nil {
		sandboxMgr.StartIdleReaper(ctx)
	}
	if sandboxMgr != nil || hooks.onIdleReaperStop != nil {
		addCleanup("compute idle reaper", func(_ context.Context) error {
			if hooks.onIdleReaperStop != nil {
				hooks.onIdleReaperStop()
			}
			if sandboxMgr != nil {
				sandboxMgr.StopIdleReaper()
			}
			return nil
		})
	}

	return runManagedServers(ctx, cfg.ShutdownTimeout(), cfg.StopTimeout(), servers, cleanups, obsRT.Logger())
}

func resolveFirecrackerRestoreBackend(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", config.ComputeRestoreBackendUFFD:
		return firecracker.MemBackendUffd, nil
	case config.ComputeRestoreBackendFile:
		return firecracker.MemBackendFile, nil
	default:
		return "", fmt.Errorf("unsupported compute restore backend %q", raw)
	}
}

func loadControlPlaneTLSConfig(cfg config.AuthConfig) (*tls.Config, error) {
	return loadServerTLSConfig(cfg.TLSCertFile(), cfg.TLSKeyFile(), cfg.TLSClientCAFile(), []string{"h2", "http/1.1"}, "control-plane")
}

func loadWorkspaceTLSConfig(cfg config.WorkspaceConfig) (*tls.Config, error) {
	return loadServerTLSConfig(cfg.TLSCert(), cfg.TLSKey(), cfg.TLSClientCA(), nil, "workspace")
}

func loadServerTLSConfig(certPath, keyPath, caPath string, nextProtos []string, scope string) (*tls.Config, error) {
	if certPath == "" && keyPath == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, err
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   nextProtos,
	}
	if caPath != "" {
		pemBytes, readErr := os.ReadFile(caPath)
		if readErr != nil {
			return nil, readErr
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse %s client ca %q: invalid pem", scope, caPath)
		}
		tlsCfg.ClientCAs = pool
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return tlsCfg, nil
}

func bindListeners(servers []namedServer) ([]boundServer, error) {
	bound := make([]boundServer, 0, len(servers))
	for _, item := range servers {
		if item.server == nil {
			continue
		}
		addr := item.addr
		if addr == "" {
			if httpSrv, ok := item.server.(*http.Server); ok {
				addr = httpSrv.Addr
			}
		}
		var (
			ln  net.Listener
			err error
		)
		if item.listen != nil {
			ln, err = item.listen()
		} else {
			ln, err = net.Listen("tcp", addr)
		}
		if err != nil {
			for _, b := range slices.Backward(bound) {
				_ = b.listener.Close()
			}
			return nil, fmt.Errorf("bind %s listener %q: %w", item.name, addr, err)
		}
		bound = append(bound, boundServer{
			name:     item.name,
			server:   item.server,
			listener: ln,
		})
	}
	return bound, nil
}

func serveBoundServers(
	ctx context.Context,
	stopCtxFn func() (context.Context, context.CancelFunc),
	shutdownTimeout time.Duration,
	bound []boundServer,
	logger *slog.Logger,
) (serveErr, shutdownErr error) {
	if logger == nil {
		logger = slog.Default()
	}

	var (
		serveMu sync.Mutex
		serveWg sync.WaitGroup
	)
	exitCh := make(chan struct{}, len(bound))

	recordServeErr := func(err error) {
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			return
		}
		serveMu.Lock()
		serveErr = errors.Join(serveErr, err)
		serveMu.Unlock()
	}

	serveWg.Add(len(bound))
	for _, item := range bound {
		go func(bs boundServer) {
			defer serveWg.Done()
			if err := bs.server.Serve(bs.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				recordServeErr(fmt.Errorf("%s serve: %w", bs.name, err))
			}
			exitCh <- struct{}{}
		}(item)
	}

	select {
	case <-ctx.Done():
	case <-exitCh:
	}

	logger.Info("shutting down storage service gracefully...")
	parentStopCtx, parentCancel := stopCtxFn()
	defer parentCancel()

	shutdownCtx, cancel := context.WithTimeout(parentStopCtx, shutdownTimeout)
	defer cancel()

	var (
		shutdownMu sync.Mutex
		shutdownWg sync.WaitGroup
	)
	recordShutdownErr := func(err error) {
		if err == nil {
			return
		}
		shutdownMu.Lock()
		shutdownErr = errors.Join(shutdownErr, err)
		shutdownMu.Unlock()
	}

	shutdownWg.Add(len(bound))
	for _, item := range bound {
		go func(bs boundServer) {
			defer shutdownWg.Done()
			if err := bs.server.Shutdown(shutdownCtx); err != nil {
				err1 := fmt.Errorf("%s shutdown: %w", bs.name, err)
				if closeErr := bs.server.Close(); closeErr != nil {
					err1 = errors.Join(err1, fmt.Errorf("%s close: %w", bs.name, closeErr))
				}
				recordShutdownErr(err1)
			}
		}(item)
	}

	shutdownWg.Wait()
	serveWg.Wait()

	serveMu.Lock()
	finalServeErr := serveErr
	serveMu.Unlock()

	return finalServeErr, shutdownErr
}

func runCleanups(ctx context.Context, cleanups []cleanupHook) error {
	var errs error
	for _, hook := range slices.Backward(cleanups) {
		if hook.fn == nil {
			continue
		}
		if err := hook.fn(ctx); err != nil {
			errs = errors.Join(errs, fmt.Errorf("%s cleanup: %w", hook.name, err))
		}
	}
	return errs
}

func runManagedServers(
	ctx context.Context,
	shutdownTimeout time.Duration,
	stopTimeout time.Duration,
	servers []namedServer,
	cleanups []cleanupHook,
	logger *slog.Logger,
) error {
	if logger == nil {
		logger = slog.Default()
	}

	bound, err := bindListeners(servers)
	if err != nil {
		stopCtx, cancel := context.WithTimeout(context.Background(), stopTimeout)
		defer cancel()
		return errors.Join(err, runCleanups(stopCtx, cleanups))
	}

	var (
		stopCtx    context.Context
		stopCancel context.CancelFunc
	)
	serveErr, shutdownErr := serveBoundServers(
		ctx,
		func() (context.Context, context.CancelFunc) {
			stopCtx, stopCancel = context.WithTimeout(context.Background(), stopTimeout)
			return stopCtx, func() {}
		},
		shutdownTimeout,
		bound,
		logger,
	)
	if stopCancel != nil {
		defer stopCancel()
	}
	if stopCtx == nil {
		var fallbackCancel context.CancelFunc
		stopCtx, fallbackCancel = context.WithTimeout(context.Background(), stopTimeout)
		defer fallbackCancel()
	}

	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cleanupCancel()

	cleanupErr := runCleanups(cleanupCtx, cleanups)
	if finalErr := errors.Join(serveErr, shutdownErr, cleanupErr); finalErr != nil {
		return finalErr
	}

	logger.Info("storage service stopped")
	return nil
}
