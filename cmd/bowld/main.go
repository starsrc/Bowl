package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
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
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/pkg/obs"
	"github.com/starsrc/bowl/pkg/version"
)

const (
	vfsMaintenanceInterval = 15 * time.Second
	vfsSweepBatchSize      = 256
)

type ServerGroup struct {
	unixPath        string
	unixListener    net.Listener
	tcpListener     net.Listener
	controlServer   *http.Server
	shutdownTimeout time.Duration

	adminUnixPath string
	adminListener net.Listener
	adminServer   *http.Server

	errCh chan error
	wg    sync.WaitGroup

	closeOnce sync.Once
}

func startServers(cfg Config, handler http.Handler, adminHandler http.Handler, logger *slog.Logger) (*ServerGroup, error) {
	if handler == nil {
		return nil, errors.New("bowld: http handler must not be nil")
	}
	if cfg.UnixSocket == "" && cfg.ListenAddr == "" {
		return nil, errors.New("bowld: at least one of --unix-socket or --listen-addr must be set")
	}

	readHeaderTimeout := cfg.Server.ReadHeaderTimeout
	if readHeaderTimeout <= 0 {
		readHeaderTimeout = config.DefaultServerReadHeaderTimeout
	}
	idleTimeout := cfg.Server.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = config.DefaultServerIdleTimeout
	}

	var errorLog *log.Logger
	if logger != nil {
		errorLog = slog.NewLogLogger(logger.Handler(), slog.LevelError)
	}

	sg := &ServerGroup{
		controlServer: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
			ErrorLog:          errorLog,
		},
		shutdownTimeout: shutdownTimeout(cfg),
		errCh:           make(chan error, 3),
	}

	cleanup := func() {
		if sg.adminListener != nil {
			_ = sg.adminListener.Close()
			if sg.adminUnixPath != "" {
				_ = os.Remove(sg.adminUnixPath)
			}
		}
		if sg.tcpListener != nil {
			_ = sg.tcpListener.Close()
		}
		if sg.unixListener != nil {
			_ = sg.unixListener.Close()
			if sg.unixPath != "" {
				_ = os.Remove(sg.unixPath)
			}
		}
	}

	if cfg.UnixSocket != "" {
		ln, err := listenUnixSocket(cfg.UnixSocket)
		if err != nil {
			cleanup()
			return nil, err
		}
		sg.unixPath = cfg.UnixSocket
		sg.unixListener = ln
	}

	if cfg.ListenAddr != "" {
		ln, err := net.Listen("tcp", cfg.ListenAddr)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("bowld: listen tcp %s: %w", cfg.ListenAddr, err)
		}
		sg.tcpListener = ln
	}

	if adminAddr := strings.TrimSpace(cfg.Observability.AdminAddr); adminAddr != "" && adminHandler != nil {
		if after, ok := strings.CutPrefix(adminAddr, "unix://"); ok {
			sockPath := after
			if sockPath == "" {
				cleanup()
				return nil, errors.New("bowld: admin unix socket path must not be empty")
			}
			ln, err := listenUnixSocket(sockPath)
			if err != nil {
				cleanup()
				return nil, fmt.Errorf("bowld: listen admin %s: %w", adminAddr, err)
			}
			sg.adminUnixPath = sockPath
			sg.adminListener = ln
		} else {
			ln, err := net.Listen("tcp", adminAddr)
			if err != nil {
				cleanup()
				return nil, fmt.Errorf("bowld: listen admin %s: %w", adminAddr, err)
			}
			sg.adminListener = ln
		}
		sg.adminServer = &http.Server{
			Handler:           adminHandler,
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
			ErrorLog:          errorLog,
		}
	}

	serve := func(srv *http.Server, ln net.Listener, label string) {
		sg.wg.Go(func() {
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				sg.errCh <- fmt.Errorf("bowld: %s server error: %w", label, err)
			}
		})
	}

	if sg.unixListener != nil {
		serve(sg.controlServer, sg.unixListener, "unix")
	}
	if sg.tcpListener != nil {
		serve(sg.controlServer, sg.tcpListener, "tcp")
	}
	if sg.adminListener != nil && sg.adminServer != nil {
		serve(sg.adminServer, sg.adminListener, "admin")
	}

	return sg, nil
}

func (sg *ServerGroup) UnixSocketPath() string {
	return sg.unixPath
}

func (sg *ServerGroup) TCPAddr() string {
	if sg.tcpListener == nil {
		return ""
	}
	return sg.tcpListener.Addr().String()
}

func (sg *ServerGroup) AdminAddr() string {
	if sg.adminListener == nil {
		return ""
	}
	return sg.adminListener.Addr().String()
}

func (sg *ServerGroup) Errors() <-chan error {
	return sg.errCh
}

func (sg *ServerGroup) Shutdown(ctx context.Context) error {
	var firstErr error
	sg.closeOnce.Do(func() {
		if ctx == nil {
			timeout := sg.shutdownTimeout
			if timeout <= 0 {
				timeout = config.DefaultServerShutdownTimeout
			}
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), timeout)
			defer cancel()
		}
		if sg.controlServer != nil {
			if err := sg.controlServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				firstErr = err
			}
		}
		if sg.adminServer != nil {
			if err := sg.adminServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) && firstErr == nil {
				firstErr = err
			}
		}
		sg.wg.Wait()
		if sg.unixPath != "" {
			if err := os.Remove(sg.unixPath); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
				firstErr = err
			}
		}
		if sg.adminUnixPath != "" {
			if err := os.Remove(sg.adminUnixPath); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

func listenUnixSocket(socketPath string) (net.Listener, error) {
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
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("bowld: chmod unix socket %q: %w", socketPath, err)
	}
	return ln, nil
}

type App struct {
	cfg            Config
	logger         *slog.Logger
	pool           *pgxpool.Pool
	objStore       *objectstore.Store
	vfsStore       *vfs.Store
	volStore       *volume.Store
	layerStore     *layer.Store
	envStore       *env.Store
	service        *control.Service
	metricsReg     *obs.Registry
	flightRecorder *obs.FlightRecorder
	servers        *ServerGroup
	closeOnce      sync.Once
}

func NewApp(ctx context.Context, cfg Config) (*App, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}

	logger, err := obs.NewLogger(os.Stderr, cfg.Logging.Level, cfg.Logging.Format)
	if err != nil {
		return nil, fmt.Errorf("bowld: init logger: %w", err)
	}

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("bowld: create data dir: %w", err)
	}

	pool, err := pgxpool.New(ctx, cfg.Database.URL)
	if err != nil {
		return nil, fmt.Errorf("bowld: connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("bowld: ping postgres: %w", err)
	}

	app := &App{
		cfg:    cfg,
		logger: logger,
		pool:   pool,
	}

	rollback := func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout(cfg))
		defer cancel()
		_ = app.Close(shutdownCtx)
	}

	if cfg.Observability.FlightRecorderEnabled {
		fr, err := obs.NewFlightRecorder(obs.FlightRecorderOptions{
			MinAge:   cfg.Observability.FlightRecorderMinAge,
			MaxBytes: uint64(cfg.Observability.FlightRecorderMaxBytes),
		})
		if err != nil {
			rollback()
			return nil, fmt.Errorf("bowld: init flight recorder: %w", err)
		}
		if err := fr.Start(); err != nil {
			rollback()
			return nil, fmt.Errorf("bowld: start flight recorder: %w", err)
		}
		app.flightRecorder = fr
	}

	objStore, err := objectstore.New(objectstore.Options{
		DataDir:       cfg.DataDir,
		MaxObjectSize: cfg.ObjectStore.MaxObjectSize,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init objectstore: %w", err)
	}
	app.objStore = objStore

	vfsStore, err := vfs.New(ctx, vfs.Options{
		DB:      pool,
		Objects: objStore,
		Loader:  volume.NewSnapshotLoader(),
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init vfs store: %w", err)
	}
	app.vfsStore = vfsStore

	volStore, err := volume.New(ctx, volume.Options{
		DB:              pool,
		Objects:         objStore,
		VFS:             vfsStore,
		DefaultMaxBytes: cfg.Volume.DefaultMaxBytes,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init volume store: %w", err)
	}
	app.volStore = volStore

	layerCacheDir := cfg.Layer.CacheDir
	if layerCacheDir == "" {
		layerCacheDir = filepath.Join(cfg.DataDir, "layers")
	}
	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		DataDir: layerCacheDir,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init layer store: %w", err)
	}
	app.layerStore = layerStore

	envStore, err := env.New(ctx, env.Options{
		DB:            pool,
		Objects:       objStore,
		Layers:        layerStore,
		DiskSizeBytes: cfg.Env.DiskSizeBytes,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init env store: %w", err)
	}
	app.envStore = envStore

	svc, err := control.New(control.Options{
		DB:      pool,
		VFS:     vfsStore,
		Volumes: volStore,
		Layers:  layerStore,
		Envs:    envStore,
		Logger:  logger,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init control service: %w", err)
	}
	app.service = svc

	app.metricsReg = newMetricsRegistry(app)
	var adminHandler http.Handler
	if strings.TrimSpace(cfg.Observability.AdminAddr) != "" {
		adminHandler = newAdminHandler(app.metricsReg, app.flightRecorder)
	}

	servers, err := startServers(cfg, svc.Handler(), adminHandler, logger)
	if err != nil {
		rollback()
		return nil, err
	}
	app.servers = servers

	return app, nil
}

func (a *App) Run(ctx context.Context) error {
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
				if err := a.vfsStore.ReapExpiredSessions(bgCtx); err != nil && !errors.Is(err, context.Canceled) {
					a.logger.ErrorContext(bgCtx, "vfs.reap_expired_sessions", "error", err)
				}
				if _, err := a.vfsStore.SweepDeletedObjects(bgCtx, vfsSweepBatchSize); err != nil && !errors.Is(err, context.Canceled) {
					a.logger.ErrorContext(bgCtx, "vfs.sweep_deleted_objects", "error", err)
				}
			}
		}
	})

	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-a.servers.Errors():
	}

	bgCancel()
	bgWG.Wait()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout(a.cfg))
	defer cancel()
	closeErr := a.Close(shutdownCtx)
	if serveErr != nil {
		return serveErr
	}
	return closeErr
}

func (a *App) Close(ctx context.Context) error {
	var firstErr error
	record := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	a.closeOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), shutdownTimeout(a.cfg))
			defer cancel()
		}
		if a.servers != nil {
			record(a.servers.Shutdown(ctx))
		}
		if a.volStore != nil {
			record(a.volStore.Close())
		}
		if a.pool != nil {
			a.pool.Close()
		}
		if a.flightRecorder != nil {
			a.flightRecorder.Stop()
		}
	})
	return firstErr
}

func Run(ctx context.Context, cfg Config) error {
	app, err := NewApp(ctx, cfg)
	if err != nil {
		return err
	}
	app.logger.Info("bowld.started",
		"version", version.Get().Version,
		"unix", app.servers.UnixSocketPath(),
		"tcp", app.servers.TCPAddr(),
		"admin", app.servers.AdminAddr(),
		"flight_recorder", app.flightRecorder != nil,
	)
	return app.Run(ctx)
}

func runMainWithSearchPaths(args []string, lookupEnv func(string) (string, bool), searchPaths []string, stdout, stderr io.Writer, runFn func(context.Context, Config) error) int {
	cfg, err := parseConfigWithOptions(args, lookupEnv, parseOptions{
		searchPaths: searchPaths,
		usageOut:    stdout,
	})
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		if errors.Is(err, errShowVersion) {
			fmt.Fprintln(stdout, version.String("bowld"))
			return 0
		}
		fmt.Fprintf(stderr, "%v\n", err)
		return 2
	}
	if err := validateConfig(cfg); err != nil {
		fmt.Fprintf(stderr, "%v\n", err)
		return 2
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
	os.Exit(runMainWithSearchPaths(os.Args[1:], os.LookupEnv, config.DefaultSearchPaths(), os.Stdout, os.Stderr, Run))
}
