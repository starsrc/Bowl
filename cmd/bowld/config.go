package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
)

type Config = config.Config

type parseOptions struct {
	searchPaths []string
	usageOut    io.Writer
}

var errShowVersion = errors.New("show version")

var bowldFlagKeyMap = map[string]string{
	"data-dir":                                "data_dir",
	"unix-socket":                             "unix_socket",
	"listen-addr":                             "listen_addr",
	"server-shutdown-timeout":                 "server.shutdown_timeout",
	"server-read-header-timeout":              "server.read_header_timeout",
	"server-idle-timeout":                     "server.idle_timeout",
	"database-url":                            "database.url",
	"objectstore-max-object-size":             "objectstore.max_object_size",
	"volume-block-data-dir":                   "volume.block_data_dir",
	"volume-block-direct-io":                  "volume.block_direct_io",
	"volume-max-cached-images":                "volume.max_cached_images",
	"volume-default-max-bytes":                "volume.default_max_bytes",
	"volume-pending-delete-grace":             "volume.pending_delete_grace",
	"layer-cache-dir":                         "layer.cache_dir",
	"log-level":                               "logging.level",
	"log-format":                              "logging.format",
	"observability-admin-addr":                "observability.admin_addr",
	"observability-slow-block-threshold":      "observability.slow_block_threshold",
	"observability-flight-recorder-enabled":   "observability.flight_recorder_enabled",
	"observability-flight-recorder-min-age":   "observability.flight_recorder_min_age",
	"observability-flight-recorder-max-bytes": "observability.flight_recorder_max_bytes",
}

func parseConfigWithOptions(args []string, lookupEnv func(string) (string, bool), opts parseOptions) (Config, error) {
	defaults := config.Default()
	cfg := defaults
	var configPath string
	var showVersion bool

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	fs.BoolVar(&showVersion, "version", false, "Print version and exit")
	fs.StringVar(&configPath, "config", "", "Path to YAML config file (empty disables default config search; env: BOWL_CONFIG)")

	fs.StringVar(&cfg.Database.URL, "database-url", defaults.Database.URL, "Postgres connection URL")
	fs.StringVar(&cfg.DataDir, "data-dir", defaults.DataDir, "Data directory")
	fs.StringVar(&cfg.UnixSocket, "unix-socket", defaults.UnixSocket, "Unix socket path (empty disables UDS)")
	fs.StringVar(&cfg.ListenAddr, "listen-addr", defaults.ListenAddr, "Optional TCP listen address")

	fs.DurationVar(&cfg.Server.ShutdownTimeout, "server-shutdown-timeout", defaults.Server.ShutdownTimeout, "Graceful shutdown timeout")
	fs.DurationVar(&cfg.Server.ReadHeaderTimeout, "server-read-header-timeout", defaults.Server.ReadHeaderTimeout, "Control HTTP server read header timeout")
	fs.DurationVar(&cfg.Server.IdleTimeout, "server-idle-timeout", defaults.Server.IdleTimeout, "Control HTTP server idle timeout")

	fs.Int64Var(&cfg.ObjectStore.MaxObjectSize, "objectstore-max-object-size", defaults.ObjectStore.MaxObjectSize, "Maximum objectstore object size in bytes")

	fs.StringVar(&cfg.Volume.BlockDataDir, "volume-block-data-dir", defaults.Volume.BlockDataDir, "Directory for volume block cache images (default: <data-dir>/blocks)")
	fs.BoolVar(&cfg.Volume.BlockDirectIO, "volume-block-direct-io", defaults.Volume.BlockDirectIO, "Open CoW delta files with O_DIRECT on Linux")
	fs.IntVar(&cfg.Volume.MaxCachedImages, "volume-max-cached-images", defaults.Volume.MaxCachedImages, "Maximum idle cached ext4 block images")
	fs.Int64Var(&cfg.Volume.DefaultMaxBytes, "volume-default-max-bytes", defaults.Volume.DefaultMaxBytes, "Default maximum volume size in bytes")
	fs.DurationVar(&cfg.Volume.PendingDeleteGrace, "volume-pending-delete-grace", defaults.Volume.PendingDeleteGrace, "Grace period before deleting unreferenced tree objects (0 disables)")

	fs.StringVar(&cfg.Layer.CacheDir, "layer-cache-dir", defaults.Layer.CacheDir, "Directory for local OCI layer blob cache (default: <data-dir>/layers)")

	fs.StringVar(&cfg.Logging.Level, "log-level", defaults.Logging.Level, "Log level: debug, info, warn, or error")
	fs.StringVar(&cfg.Logging.Format, "log-format", defaults.Logging.Format, "Log format: json or text")

	fs.StringVar(&cfg.Observability.AdminAddr, "observability-admin-addr", defaults.Observability.AdminAddr, "Optional admin HTTP listen address (tcp host:port or unix:///path) for /metrics and /debug/pprof")
	fs.DurationVar(&cfg.Observability.SlowBlockThreshold, "observability-slow-block-threshold", defaults.Observability.SlowBlockThreshold, "Duration threshold for slow block I/O warnings")
	fs.BoolVar(&cfg.Observability.FlightRecorderEnabled, "observability-flight-recorder-enabled", defaults.Observability.FlightRecorderEnabled, "Enable Go runtime/trace FlightRecorder")
	fs.DurationVar(&cfg.Observability.FlightRecorderMinAge, "observability-flight-recorder-min-age", defaults.Observability.FlightRecorderMinAge, "Minimum age of trace events kept by FlightRecorder")
	fs.Int64Var(&cfg.Observability.FlightRecorderMaxBytes, "observability-flight-recorder-max-bytes", defaults.Observability.FlightRecorderMaxBytes, "Approximate maximum memory in bytes for FlightRecorder")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) && opts.usageOut != nil {
			fs.SetOutput(opts.usageOut)
			fs.Usage()
		}
		return Config{}, err
	}
	if showVersion {
		return Config{}, errShowVersion
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("bowld: unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	configPathSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "config" {
			configPathSet = true
		}
	})

	res, err := config.Load(config.LoadOptions{
		ConfigPath:    configPath,
		ConfigPathSet: configPathSet,
		LookupEnv:     lookupEnv,
		SearchPaths:   opts.searchPaths,
		FlagValues:    config.NewStdlibFlagValues(fs, bowldFlagKeyMap),
	})
	if err != nil {
		return Config{}, fmt.Errorf("bowld: %w", err)
	}

	if err := validateCommon(res.Config); err != nil {
		return Config{}, err
	}
	return res.Config, nil
}

func validateCommon(c Config) error {
	if c.DataDir == "" {
		return errors.New("bowld: --data-dir must not be empty")
	}
	if c.Server.ShutdownTimeout < 0 {
		return fmt.Errorf("bowld: server.shutdown_timeout must be >= 0, got %s", c.Server.ShutdownTimeout)
	}
	if c.Server.ReadHeaderTimeout < 0 {
		return fmt.Errorf("bowld: server.read_header_timeout must be >= 0, got %s", c.Server.ReadHeaderTimeout)
	}
	if c.Server.IdleTimeout < 0 {
		return fmt.Errorf("bowld: server.idle_timeout must be >= 0, got %s", c.Server.IdleTimeout)
	}
	if c.ObjectStore.MaxObjectSize != 0 && c.ObjectStore.MaxObjectSize < objectstore.MinObjectSize {
		return fmt.Errorf("bowld: objectstore.max_object_size must be 0 or >= %d, got %d", objectstore.MinObjectSize, c.ObjectStore.MaxObjectSize)
	}
	if c.Volume.MaxCachedImages < 0 {
		return fmt.Errorf("bowld: volume.max_cached_images must be >= 0, got %d", c.Volume.MaxCachedImages)
	}
	if c.Volume.DefaultMaxBytes < 0 {
		return fmt.Errorf("bowld: volume.default_max_bytes must be >= 0, got %d", c.Volume.DefaultMaxBytes)
	}
	if c.Volume.PendingDeleteGrace < 0 {
		return fmt.Errorf("bowld: volume.pending_delete_grace must be >= 0, got %s", c.Volume.PendingDeleteGrace)
	}
	if _, err := obs.ParseLogLevel(c.Logging.Level); err != nil {
		return fmt.Errorf("bowld: %w", err)
	}
	if _, err := obs.NormalizeLogFormat(c.Logging.Format); err != nil {
		return fmt.Errorf("bowld: %w", err)
	}
	if c.Observability.SlowBlockThreshold < 0 {
		return errors.New("bowld: observability.slow_block_threshold must be >= 0")
	}
	if c.Observability.FlightRecorderMinAge < 0 || c.Observability.FlightRecorderMaxBytes < 0 {
		return errors.New("bowld: observability flight recorder settings must be >= 0")
	}
	return nil
}

func validateConfig(c Config) error {
	if err := validateCommon(c); err != nil {
		return err
	}
	if c.Database.URL == "" {
		return errors.New("bowld: --database-url, BOWL_DATABASE_URL, or database.url is required")
	}
	if c.UnixSocket == "" && c.ListenAddr == "" {
		return errors.New("bowld: at least one of --unix-socket or --listen-addr must be set")
	}
	return nil
}

func shutdownTimeout(c Config) time.Duration {
	if c.Server.ShutdownTimeout > 0 {
		return c.Server.ShutdownTimeout
	}
	return config.DefaultServerShutdownTimeout
}
