package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/sandbox"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
	"github.com/starsrc/bowl/internal/sandbox/sshgw"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/pkg/obs"
	"github.com/starsrc/bowl/pkg/version"
)

const (
	vfsMaintenanceInterval = 15 * time.Second
	vfsSweepBatchSize      = 256
)

type serverGroup struct {
	unixPath      string
	tcpAddr       string
	controlServer *http.Server

	adminAddr   string
	adminServer *http.Server

	sshAddr   string
	sshServer *sshgw.Server

	errCh chan error
	wg    sync.WaitGroup
}

func startServers(cfg config.Config, handler http.Handler, adminHandler http.Handler, sshServer *sshgw.Server, logger *slog.Logger) (*serverGroup, error) {
	errorLog := slog.NewLogLogger(logger.Handler(), slog.LevelError)
	sg := &serverGroup{
		controlServer: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
			IdleTimeout:       cfg.Server.IdleTimeout,
			ErrorLog:          errorLog,
		},
		errCh: make(chan error, 4),
	}

	var unixLn, tcpLn, adminLn, sshLn net.Listener
	cleanup := func() {
		for _, ln := range []net.Listener{sshLn, adminLn, tcpLn, unixLn} {
			if ln != nil {
				_ = ln.Close()
			}
		}
	}

	listenUnix := func(socketPath string) (net.Listener, error) {
		if err := os.MkdirAll(filepath.Dir(socketPath), 0o755); err != nil {
			return nil, fmt.Errorf("bowld: create unix socket dir: %w", err)
		}
		if fi, err := os.Lstat(socketPath); err == nil {
			if fi.Mode()&os.ModeSocket == 0 {
				return nil, fmt.Errorf("bowld: unix socket path %q exists and is not a socket", socketPath)
			}
			if err := os.Remove(socketPath); err != nil {
				return nil, fmt.Errorf("bowld: remove stale unix socket %q: %w", socketPath, err)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("bowld: stat unix socket %q: %w", socketPath, err)
		}

		ln, err := net.Listen("unix", socketPath)
		if err != nil {
			return nil, fmt.Errorf("bowld: listen unix %q: %w", socketPath, err)
		}
		if err := os.Chmod(socketPath, 0o600); err != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("bowld: chmod unix socket %q: %w", socketPath, err)
		}
		return ln, nil
	}

	if cfg.UnixSocket != "" {
		ln, err := listenUnix(cfg.UnixSocket)
		if err != nil {
			cleanup()
			return nil, err
		}
		unixLn = ln
		sg.unixPath = cfg.UnixSocket
	}

	if cfg.ListenAddr != "" {
		ln, err := net.Listen("tcp", cfg.ListenAddr)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("bowld: listen tcp %s: %w", cfg.ListenAddr, err)
		}
		tcpLn = ln
		sg.tcpAddr = ln.Addr().String()
	}

	if adminAddr := cfg.Observability.AdminAddr; adminAddr != "" {
		if sockPath, ok := strings.CutPrefix(adminAddr, "unix://"); ok {
			if sockPath == "" {
				cleanup()
				return nil, errors.New("bowld: admin unix socket path must not be empty")
			}
			ln, err := listenUnix(sockPath)
			if err != nil {
				cleanup()
				return nil, fmt.Errorf("bowld: listen admin %s: %w", adminAddr, err)
			}
			adminLn = ln
			sg.adminAddr = sockPath
		} else {
			ln, err := net.Listen("tcp", adminAddr)
			if err != nil {
				cleanup()
				return nil, fmt.Errorf("bowld: listen admin %s: %w", adminAddr, err)
			}
			adminLn = ln
			sg.adminAddr = ln.Addr().String()
		}
		sg.adminServer = &http.Server{
			Handler:           adminHandler,
			ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
			IdleTimeout:       cfg.Server.IdleTimeout,
			ErrorLog:          errorLog,
		}
	}

	if sshServer != nil && cfg.Sandbox.SSH.ListenAddr != "" {
		ln, err := net.Listen("tcp", cfg.Sandbox.SSH.ListenAddr)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("bowld: listen ssh %s: %w", cfg.Sandbox.SSH.ListenAddr, err)
		}
		sshLn = ln
		sg.sshAddr = ln.Addr().String()
		sg.sshServer = sshServer
	}

	serve := func(srv *http.Server, ln net.Listener, label string) {
		sg.wg.Go(func() {
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				sg.errCh <- fmt.Errorf("bowld: %s server error: %w", label, err)
			}
		})
	}
	if unixLn != nil {
		serve(sg.controlServer, unixLn, "unix")
	}
	if tcpLn != nil {
		serve(sg.controlServer, tcpLn, "tcp")
	}
	if adminLn != nil {
		serve(sg.adminServer, adminLn, "admin")
	}
	if sshLn != nil {
		sg.wg.Go(func() {
			if err := sg.sshServer.Serve(sshLn); err != nil && !errors.Is(err, sshgw.ErrServerClosed) {
				sg.errCh <- fmt.Errorf("bowld: ssh server error: %w", err)
			}
		})
	}
	return sg, nil
}

func (sg *serverGroup) shutdown(ctx context.Context) error {
	var errs []error
	if err := sg.controlServer.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	if sg.adminServer != nil {
		if err := sg.adminServer.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if sg.sshServer != nil {
		if err := sg.sshServer.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	sg.wg.Wait()
	return errors.Join(errs...)
}

func newAdminHandler(reg *obs.Registry, fr *obs.FlightRecorder) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", reg.HTTPHandler())
	if fr != nil {
		mux.Handle("/debug/flight-recorder", fr.HTTPHandler())
	} else {
		mux.HandleFunc("/debug/flight-recorder", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			http.Error(w, obs.ErrFlightRecorderDisabled.Error(), http.StatusServiceUnavailable)
		})
	}
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

func run(ctx context.Context, cfg config.Config) (retErr error) {
	logger, err := obs.NewLogger(os.Stderr, cfg.Logging.Level, cfg.Logging.Format)
	if err != nil {
		return fmt.Errorf("bowld: init logger: %w", err)
	}

	var fr *obs.FlightRecorder
	if cfg.Observability.FlightRecorderEnabled {
		fr, err = obs.NewFlightRecorder(obs.FlightRecorderOptions{
			MinAge:   cfg.Observability.FlightRecorderMinAge,
			MaxBytes: uint64(cfg.Observability.FlightRecorderMaxBytes),
		})
		if err != nil {
			return fmt.Errorf("bowld: init flight recorder: %w", err)
		}
		if err := fr.Start(); err != nil {
			return fmt.Errorf("bowld: start flight recorder: %w", err)
		}
		defer fr.Stop()
	}

	pool, err := pgxpool.New(ctx, cfg.Database.URL)
	if err != nil {
		return fmt.Errorf("bowld: connect postgres: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("bowld: ping postgres: %w", err)
	}

	objStore, err := objectstore.New(objectstore.Options{
		DataDir:       cfg.ObjectStore.DataDir,
		MaxObjectSize: cfg.ObjectStore.MaxObjectSize,
	})
	if err != nil {
		return fmt.Errorf("bowld: init objectstore: %w", err)
	}
	defer func() {
		if err := objStore.Close(); err != nil && retErr == nil {
			retErr = err
		}
	}()

	vfsStore, err := vfs.New(ctx, vfs.Options{
		DB:      pool,
		Objects: objStore,
		Loader:  volume.NewSnapshotLoader(),
	})
	if err != nil {
		return fmt.Errorf("bowld: init vfs store: %w", err)
	}

	volStore, err := volume.New(ctx, volume.Options{
		DB:              pool,
		Objects:         objStore,
		VFS:             vfsStore,
		DefaultMaxBytes: cfg.Volume.DefaultMaxBytes,
	})
	if err != nil {
		return fmt.Errorf("bowld: init volume store: %w", err)
	}
	defer func() {
		if err := volStore.Close(); err != nil && retErr == nil {
			retErr = err
		}
	}()

	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		DataDir: cfg.Layer.CacheDir,
	})
	if err != nil {
		return fmt.Errorf("bowld: init layer store: %w", err)
	}

	envDiskSize := cfg.Env.DiskSizeBytes
	if envDiskSize == 0 {
		envDiskSize = cfg.Sandbox.DefaultRootfsSizeBytes
	}
	envStore, err := env.New(ctx, env.Options{
		DB:              pool,
		Objects:         objStore,
		Layers:          layerStore,
		DefaultVCPU:     cfg.Sandbox.DefaultVCPU,
		DefaultMemoryMB: cfg.Sandbox.DefaultMemoryMB,
		DiskSizeBytes:   envDiskSize,
		AgentLayerRef:   cfg.Sandbox.AgentLayerRef,
		HasActiveSandboxes: func(ctx context.Context, name, version string) (bool, error) {
			return sandbox.HasActiveEnv(ctx, pool, name, version)
		},
	})
	if err != nil {
		return fmt.Errorf("bowld: init env store: %w", err)
	}

	sbStore, err := sandbox.New(ctx, sandbox.Options{
		DB:                     pool,
		Envs:                   envStore,
		FirecrackerBin:         cfg.Sandbox.FirecrackerBin,
		KernelImagePath:        cfg.Sandbox.KernelImagePath,
		StateDir:               cfg.Sandbox.StateDir,
		MaxNBDDevices:          cfg.Sandbox.MaxNBDDevices,
		DefaultVCPU:            cfg.Sandbox.DefaultVCPU,
		DefaultMemoryMB:        cfg.Sandbox.DefaultMemoryMB,
		DefaultRootfsSizeBytes: cfg.Sandbox.DefaultRootfsSizeBytes,
		DefaultIdleTimeout:     cfg.Sandbox.DefaultIdleTimeout,
		MaxTTL:                 cfg.Sandbox.MaxTTL,
		BuildTimeout:           cfg.Sandbox.BuildTimeout,
		Network: sbnet.ManagerConfig{
			HostCIDR:        cfg.Sandbox.Network.HostCIDR,
			VrtCIDR:         cfg.Sandbox.Network.VrtCIDR,
			MaxSlots:        cfg.Sandbox.MaxNBDDevices,
			GlobalDenyOut:   cfg.Sandbox.Network.GlobalDenyOut,
			DNSUpstreams:    cfg.Sandbox.Network.DNSUpstreams,
			ManageDockerFwd: cfg.Sandbox.Network.ManageDockerFwd,
		},
	})
	if err != nil {
		return fmt.Errorf("bowld: init sandbox store: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
		defer cancel()
		if err := sbStore.Close(shutdownCtx); err != nil && retErr == nil {
			retErr = err
		}
	}()

	buildExec, err := sbStore.NewBuildExecutor(filepath.Join(cfg.Layer.CacheDir, "env-builds"))
	if err != nil {
		return fmt.Errorf("bowld: init build executor: %w", err)
	}
	envStore.SetExecutor(buildExec)

	goldenCap, err := sbStore.NewGoldenCapturer(filepath.Join(cfg.Layer.CacheDir, "env-golden"))
	if err != nil {
		return fmt.Errorf("bowld: init golden capturer: %w", err)
	}
	envStore.SetCapturer(goldenCap)

	svc, err := control.New(control.Options{
		DB:        pool,
		VFS:       vfsStore,
		Volumes:   volStore,
		Layers:    layerStore,
		Envs:      envStore,
		Sandboxes: sbStore,
		Logger:    logger,
	})
	if err != nil {
		return fmt.Errorf("bowld: init control service: %w", err)
	}

	var adminHandler http.Handler
	if cfg.Observability.AdminAddr != "" {
		reg := obs.NewRegistry()
		reg.RegisterGoRuntimeMetrics()
		reg.RegisterCollector(svc.WriteMetrics)
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			st := objStore.Stats()
			tw.WriteHeader("bowl_objectstore_ops_total", "counter", "Total objectstore operations by operation and result.")
			tw.WriteSample("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "put"}, {Name: "result", Value: "ok"}}, float64(st.PutOps))
			tw.WriteSample("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "put"}, {Name: "result", Value: "error"}}, float64(st.PutErrors))
			tw.WriteSample("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_at"}, {Name: "result", Value: "ok"}}, float64(st.ReadAtOps))
			tw.WriteSample("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_at"}, {Name: "result", Value: "error"}}, float64(st.ReadAtErrors))
			tw.WriteSample("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "delete"}, {Name: "result", Value: "ok"}}, float64(st.DeleteOps))
			tw.WriteSample("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "delete"}, {Name: "result", Value: "error"}}, float64(st.DeleteErrors))

			tw.WriteHeader("bowl_objectstore_bytes_total", "counter", "Total objectstore bytes transferred by operation.")
			tw.WriteSample("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "put"}}, float64(st.PutBytes))
			tw.WriteSample("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "read_at"}}, float64(st.ReadAtBytes))

			tw.WriteHeader("bowl_objectstore_op_duration_seconds", "histogram", "Objectstore operation duration in seconds.")
			tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "put"}}, st.PutDuration)
			tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "read_at"}}, st.ReadAtDur)
		})
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			stat := pool.Stat()
			tw.WriteHeader("bowl_pgx_pool_acquired_conns", "gauge", "Number of currently acquired PostgreSQL pool connections.")
			tw.WriteSample("bowl_pgx_pool_acquired_conns", nil, float64(stat.AcquiredConns()))
			tw.WriteHeader("bowl_pgx_pool_idle_conns", "gauge", "Number of currently idle PostgreSQL pool connections.")
			tw.WriteSample("bowl_pgx_pool_idle_conns", nil, float64(stat.IdleConns()))
			tw.WriteHeader("bowl_pgx_pool_total_conns", "gauge", "Total number of PostgreSQL pool connections.")
			tw.WriteSample("bowl_pgx_pool_total_conns", nil, float64(stat.TotalConns()))
			tw.WriteHeader("bowl_pgx_pool_max_conns", "gauge", "Maximum size of the PostgreSQL connection pool.")
			tw.WriteSample("bowl_pgx_pool_max_conns", nil, float64(stat.MaxConns()))
			tw.WriteHeader("bowl_pgx_pool_empty_acquire_total", "counter", "Cumulative count of pool acquires that waited for a connection.")
			tw.WriteSample("bowl_pgx_pool_empty_acquire_total", nil, float64(stat.EmptyAcquireCount()))
			tw.WriteHeader("bowl_pgx_pool_empty_acquire_wait_seconds_total", "counter", "Cumulative wait time in seconds for pool acquires that waited for a connection.")
			tw.WriteSample("bowl_pgx_pool_empty_acquire_wait_seconds_total", nil, stat.EmptyAcquireWaitTime().Seconds())
		})
		adminHandler = newAdminHandler(reg, fr)
	}

	var sshServer *sshgw.Server
	if cfg.Sandbox.SSH.ListenAddr != "" {
		sshServer, err = sshgw.New(sshgw.Options{
			Backend:     sbStore,
			HostKeyPath: cfg.Sandbox.SSH.HostKeyPath,
			Logger:      logger,
		})
		if err != nil {
			return fmt.Errorf("bowld: init ssh gateway: %w", err)
		}
	}

	servers, err := startServers(cfg, svc.Handler(), adminHandler, sshServer, logger)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
		defer cancel()
		if err := servers.shutdown(shutdownCtx); err != nil && retErr == nil {
			retErr = err
		}
	}()

	logger.Info("bowld.started",
		"version", version.Get().Version,
		"unix", servers.unixPath,
		"tcp", servers.tcpAddr,
		"admin", servers.adminAddr,
		"ssh", servers.sshAddr,
		"flight_recorder", fr != nil,
	)

	bgCtx, bgCancel := context.WithCancel(ctx)
	var bgWG sync.WaitGroup
	bgWG.Go(func() {
		ticker := time.NewTicker(vfsMaintenanceInterval)
		defer ticker.Stop()
		for {
			select {
			case <-bgCtx.Done():
				return
			case <-ticker.C:
				if err := vfsStore.ReapExpiredSessions(bgCtx); err != nil && !errors.Is(err, context.Canceled) {
					logger.ErrorContext(bgCtx, "vfs.reap_expired_sessions", "error", err)
				}
				if _, err := vfsStore.SweepDeletedObjects(bgCtx, vfsSweepBatchSize); err != nil && !errors.Is(err, context.Canceled) {
					logger.ErrorContext(bgCtx, "vfs.sweep_deleted_objects", "error", err)
				}
			}
		}
	})
	defer func() {
		bgCancel()
		bgWG.Wait()
	}()

	select {
	case <-ctx.Done():
		return nil
	case err := <-servers.errCh:
		return err
	}
}

func runMain(args []string, lookupEnv func(string) (string, bool), searchPaths []string, stdout, stderr io.Writer, runFn func(context.Context, config.Config) error) int {
	defaults := config.Default()
	var flagCfg config.Config
	var configPath string
	var showVersion bool

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	fs.BoolVar(&showVersion, "version", false, "Print version and exit")
	fs.StringVar(&configPath, "config", "", "Path to YAML config file (empty disables default config search; env: BOWL_CONFIG)")

	fs.StringVar(&flagCfg.Database.URL, "database-url", defaults.Database.URL, "Postgres connection URL")
	fs.StringVar(&flagCfg.DataDir, "data-dir", defaults.DataDir, "Data directory")
	fs.StringVar(&flagCfg.UnixSocket, "unix-socket", defaults.UnixSocket, "Unix socket path (empty disables UDS)")
	fs.StringVar(&flagCfg.ListenAddr, "listen-addr", defaults.ListenAddr, "Optional TCP listen address")

	fs.DurationVar(&flagCfg.Server.ShutdownTimeout, "server-shutdown-timeout", defaults.Server.ShutdownTimeout, "Graceful shutdown timeout")
	fs.DurationVar(&flagCfg.Server.ReadHeaderTimeout, "server-read-header-timeout", defaults.Server.ReadHeaderTimeout, "Control HTTP server read header timeout")
	fs.DurationVar(&flagCfg.Server.IdleTimeout, "server-idle-timeout", defaults.Server.IdleTimeout, "Control HTTP server idle timeout")

	fs.StringVar(&flagCfg.ObjectStore.DataDir, "objectstore-data-dir", defaults.ObjectStore.DataDir, "Directory for local objectstore objects (default: <data-dir>/objects)")
	fs.Int64Var(&flagCfg.ObjectStore.MaxObjectSize, "objectstore-max-object-size", defaults.ObjectStore.MaxObjectSize, "Maximum objectstore object size in bytes")
	fs.Int64Var(&flagCfg.Volume.DefaultMaxBytes, "volume-default-max-bytes", defaults.Volume.DefaultMaxBytes, "Default maximum volume size in bytes")
	fs.StringVar(&flagCfg.Layer.CacheDir, "layer-cache-dir", defaults.Layer.CacheDir, "Directory for local OCI layer blob cache (default: <data-dir>/layers)")
	fs.Int64Var(&flagCfg.Env.DiskSizeBytes, "env-disk-size-bytes", defaults.Env.DiskSizeBytes, "Default ext4 image disk size in bytes (0 = sandbox default rootfs size)")

	fs.StringVar(&flagCfg.Sandbox.StateDir, "sandbox-state-dir", defaults.Sandbox.StateDir, "Directory for sandbox runtime state (default: <data-dir>/sandboxes)")
	fs.StringVar(&flagCfg.Sandbox.FirecrackerBin, "sandbox-firecracker-bin", defaults.Sandbox.FirecrackerBin, "Path or name of Firecracker binary")
	fs.StringVar(&flagCfg.Sandbox.KernelImagePath, "sandbox-kernel-image-path", defaults.Sandbox.KernelImagePath, "Path to uncompressed Linux kernel image for Firecracker")
	fs.StringVar(&flagCfg.Sandbox.AgentLayerRef, "sandbox-agent-layer-ref", defaults.Sandbox.AgentLayerRef, "Optional bowl-agent KindTool layer ref auto-injected into envs")
	fs.IntVar(&flagCfg.Sandbox.MaxNBDDevices, "sandbox-max-nbd-devices", defaults.Sandbox.MaxNBDDevices, "Maximum host NBD devices in pool")
	fs.IntVar(&flagCfg.Sandbox.DefaultVCPU, "sandbox-default-vcpu", defaults.Sandbox.DefaultVCPU, "Default sandbox vCPU count")
	fs.IntVar(&flagCfg.Sandbox.DefaultMemoryMB, "sandbox-default-memory-mb", defaults.Sandbox.DefaultMemoryMB, "Default sandbox memory in MiB")
	fs.Int64Var(&flagCfg.Sandbox.DefaultRootfsSizeBytes, "sandbox-default-rootfs-size-bytes", defaults.Sandbox.DefaultRootfsSizeBytes, "Default sandbox rootfs size in bytes")
	fs.DurationVar(&flagCfg.Sandbox.DefaultIdleTimeout, "sandbox-default-idle-timeout", defaults.Sandbox.DefaultIdleTimeout, "Default sandbox idle auto-stop timeout (0s disables)")
	fs.DurationVar(&flagCfg.Sandbox.MaxTTL, "sandbox-max-ttl", defaults.Sandbox.MaxTTL, "Maximum sandbox TTL (0s means unlimited)")
	fs.DurationVar(&flagCfg.Sandbox.BuildTimeout, "sandbox-build-timeout", defaults.Sandbox.BuildTimeout, "Timeout for Firecracker env/layer build execution")
	fs.StringVar(&flagCfg.Sandbox.SSH.ListenAddr, "sandbox-ssh-listen-addr", defaults.Sandbox.SSH.ListenAddr, "Optional SSH gateway TCP listen address (e.g. :2222)")
	fs.StringVar(&flagCfg.Sandbox.SSH.HostKeyPath, "sandbox-ssh-host-key-path", defaults.Sandbox.SSH.HostKeyPath, "Path to persistent SSH gateway Ed25519 host key (default: <data-dir>/ssh_host_ed25519_key)")

	fs.StringVar(&flagCfg.Logging.Level, "log-level", defaults.Logging.Level, "Log level: debug, info, warn, or error")
	fs.StringVar(&flagCfg.Logging.Format, "log-format", defaults.Logging.Format, "Log format: json or text")

	fs.StringVar(&flagCfg.Observability.AdminAddr, "observability-admin-addr", defaults.Observability.AdminAddr, "Optional admin HTTP listen address (tcp host:port or unix:///path) for /metrics and /debug/pprof")
	fs.BoolVar(&flagCfg.Observability.FlightRecorderEnabled, "observability-flight-recorder-enabled", defaults.Observability.FlightRecorderEnabled, "Enable Go runtime/trace FlightRecorder")
	fs.DurationVar(&flagCfg.Observability.FlightRecorderMinAge, "observability-flight-recorder-min-age", defaults.Observability.FlightRecorderMinAge, "Minimum age of trace events kept by FlightRecorder")
	fs.Int64Var(&flagCfg.Observability.FlightRecorderMaxBytes, "observability-flight-recorder-max-bytes", defaults.Observability.FlightRecorderMaxBytes, "Approximate maximum memory in bytes for FlightRecorder")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(stdout)
			fs.Usage()
			return 0
		}
		fmt.Fprintf(stderr, "%v\n", err)
		return 2
	}
	if showVersion {
		fmt.Fprintln(stdout, version.String("bowld"))
		return 0
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "bowld: unexpected arguments: %s\n", strings.Join(fs.Args(), " "))
		return 2
	}

	disableFile := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "config" && configPath == "" {
			disableFile = true
		}
	})

	cfg, err := config.Load(config.LoadOptions{
		ConfigPath:  configPath,
		DisableFile: disableFile,
		LookupEnv:   lookupEnv,
		SearchPaths: searchPaths,
	})
	if err != nil {
		fmt.Fprintf(stderr, "bowld: %v\n", err)
		return 2
	}

	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "data-dir":
			cfg.DataDir = flagCfg.DataDir
		case "unix-socket":
			cfg.UnixSocket = flagCfg.UnixSocket
		case "listen-addr":
			cfg.ListenAddr = flagCfg.ListenAddr
		case "server-shutdown-timeout":
			cfg.Server.ShutdownTimeout = flagCfg.Server.ShutdownTimeout
		case "server-read-header-timeout":
			cfg.Server.ReadHeaderTimeout = flagCfg.Server.ReadHeaderTimeout
		case "server-idle-timeout":
			cfg.Server.IdleTimeout = flagCfg.Server.IdleTimeout
		case "database-url":
			cfg.Database.URL = flagCfg.Database.URL
		case "objectstore-data-dir":
			cfg.ObjectStore.DataDir = flagCfg.ObjectStore.DataDir
		case "objectstore-max-object-size":
			cfg.ObjectStore.MaxObjectSize = flagCfg.ObjectStore.MaxObjectSize
		case "volume-default-max-bytes":
			cfg.Volume.DefaultMaxBytes = flagCfg.Volume.DefaultMaxBytes
		case "layer-cache-dir":
			cfg.Layer.CacheDir = flagCfg.Layer.CacheDir
		case "env-disk-size-bytes":
			cfg.Env.DiskSizeBytes = flagCfg.Env.DiskSizeBytes
		case "sandbox-state-dir":
			cfg.Sandbox.StateDir = flagCfg.Sandbox.StateDir
		case "sandbox-firecracker-bin":
			cfg.Sandbox.FirecrackerBin = flagCfg.Sandbox.FirecrackerBin
		case "sandbox-kernel-image-path":
			cfg.Sandbox.KernelImagePath = flagCfg.Sandbox.KernelImagePath
		case "sandbox-agent-layer-ref":
			cfg.Sandbox.AgentLayerRef = flagCfg.Sandbox.AgentLayerRef
		case "sandbox-max-nbd-devices":
			cfg.Sandbox.MaxNBDDevices = flagCfg.Sandbox.MaxNBDDevices
		case "sandbox-default-vcpu":
			cfg.Sandbox.DefaultVCPU = flagCfg.Sandbox.DefaultVCPU
		case "sandbox-default-memory-mb":
			cfg.Sandbox.DefaultMemoryMB = flagCfg.Sandbox.DefaultMemoryMB
		case "sandbox-default-rootfs-size-bytes":
			cfg.Sandbox.DefaultRootfsSizeBytes = flagCfg.Sandbox.DefaultRootfsSizeBytes
		case "sandbox-default-idle-timeout":
			cfg.Sandbox.DefaultIdleTimeout = flagCfg.Sandbox.DefaultIdleTimeout
		case "sandbox-max-ttl":
			cfg.Sandbox.MaxTTL = flagCfg.Sandbox.MaxTTL
		case "sandbox-build-timeout":
			cfg.Sandbox.BuildTimeout = flagCfg.Sandbox.BuildTimeout
		case "sandbox-ssh-listen-addr":
			cfg.Sandbox.SSH.ListenAddr = flagCfg.Sandbox.SSH.ListenAddr
		case "sandbox-ssh-host-key-path":
			cfg.Sandbox.SSH.HostKeyPath = flagCfg.Sandbox.SSH.HostKeyPath
		case "log-level":
			cfg.Logging.Level = flagCfg.Logging.Level
		case "log-format":
			cfg.Logging.Format = flagCfg.Logging.Format
		case "observability-admin-addr":
			cfg.Observability.AdminAddr = flagCfg.Observability.AdminAddr
		case "observability-flight-recorder-enabled":
			cfg.Observability.FlightRecorderEnabled = flagCfg.Observability.FlightRecorderEnabled
		case "observability-flight-recorder-min-age":
			cfg.Observability.FlightRecorderMinAge = flagCfg.Observability.FlightRecorderMinAge
		case "observability-flight-recorder-max-bytes":
			cfg.Observability.FlightRecorderMaxBytes = flagCfg.Observability.FlightRecorderMaxBytes
		}
	})

	if (cfg.ObjectStore.DataDir == "" || cfg.Layer.CacheDir == "" || cfg.Sandbox.StateDir == "" || (cfg.Sandbox.SSH.ListenAddr != "" && cfg.Sandbox.SSH.HostKeyPath == "")) && cfg.DataDir == "" {
		fmt.Fprintln(stderr, "bowld: --data-dir must not be empty")
		return 2
	}
	if cfg.Database.URL == "" {
		fmt.Fprintln(stderr, "bowld: --database-url, BOWL_DATABASE_URL, or database.url is required")
		return 2
	}
	if cfg.UnixSocket == "" && cfg.ListenAddr == "" {
		fmt.Fprintln(stderr, "bowld: at least one of --unix-socket or --listen-addr must be set")
		return 2
	}
	if cfg.Server.ShutdownTimeout <= 0 || cfg.Server.ReadHeaderTimeout <= 0 || cfg.Server.IdleTimeout <= 0 {
		fmt.Fprintln(stderr, "bowld: server timeouts must be > 0")
		return 2
	}
	if cfg.Sandbox.DefaultIdleTimeout < 0 || cfg.Sandbox.MaxTTL < 0 || cfg.Sandbox.BuildTimeout <= 0 {
		fmt.Fprintln(stderr, "bowld: sandbox idle timeout and max ttl must be >= 0 and build timeout must be > 0")
		return 2
	}
	if cfg.Observability.FlightRecorderEnabled && (cfg.Observability.FlightRecorderMinAge <= 0 || cfg.Observability.FlightRecorderMaxBytes <= 0) {
		fmt.Fprintln(stderr, "bowld: observability flight recorder min_age and max_bytes must be > 0")
		return 2
	}
	if cfg.ObjectStore.DataDir == "" {
		cfg.ObjectStore.DataDir = filepath.Join(cfg.DataDir, "objects")
	}
	if cfg.Layer.CacheDir == "" {
		cfg.Layer.CacheDir = filepath.Join(cfg.DataDir, "layers")
	}
	if cfg.Sandbox.StateDir == "" {
		cfg.Sandbox.StateDir = filepath.Join(cfg.DataDir, "sandboxes")
	}
	if cfg.Sandbox.SSH.ListenAddr != "" && cfg.Sandbox.SSH.HostKeyPath == "" {
		cfg.Sandbox.SSH.HostKeyPath = filepath.Join(cfg.DataDir, "ssh_host_ed25519_key")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := runFn(ctx, cfg); err != nil {
		fmt.Fprintf(stderr, "%v\n", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(runMain(os.Args[1:], os.LookupEnv, config.DefaultSearchPaths(), os.Stdout, os.Stderr, run))
}
