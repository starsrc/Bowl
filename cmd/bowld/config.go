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

func parseConfigWithOptions(args []string, lookupEnv func(string) (string, bool), opts parseOptions) (Config, error) {
	defaults := config.Default()
	var flagCfg Config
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

	fs.Int64Var(&flagCfg.ObjectStore.MaxObjectSize, "objectstore-max-object-size", defaults.ObjectStore.MaxObjectSize, "Maximum objectstore object size in bytes")
	fs.Int64Var(&flagCfg.Volume.DefaultMaxBytes, "volume-default-max-bytes", defaults.Volume.DefaultMaxBytes, "Default maximum volume size in bytes")
	fs.StringVar(&flagCfg.Layer.CacheDir, "layer-cache-dir", defaults.Layer.CacheDir, "Directory for local OCI layer blob cache (default: <data-dir>/layers)")
	fs.Int64Var(&flagCfg.Env.DiskSizeBytes, "env-disk-size-bytes", defaults.Env.DiskSizeBytes, "Default ext4 image disk size in bytes (0 = auto-size)")

	fs.StringVar(&flagCfg.Logging.Level, "log-level", defaults.Logging.Level, "Log level: debug, info, warn, or error")
	fs.StringVar(&flagCfg.Logging.Format, "log-format", defaults.Logging.Format, "Log format: json or text")

	fs.StringVar(&flagCfg.Observability.AdminAddr, "observability-admin-addr", defaults.Observability.AdminAddr, "Optional admin HTTP listen address (tcp host:port or unix:///path) for /metrics and /debug/pprof")
	fs.BoolVar(&flagCfg.Observability.FlightRecorderEnabled, "observability-flight-recorder-enabled", defaults.Observability.FlightRecorderEnabled, "Enable Go runtime/trace FlightRecorder")
	fs.DurationVar(&flagCfg.Observability.FlightRecorderMinAge, "observability-flight-recorder-min-age", defaults.Observability.FlightRecorderMinAge, "Minimum age of trace events kept by FlightRecorder")
	fs.Int64Var(&flagCfg.Observability.FlightRecorderMaxBytes, "observability-flight-recorder-max-bytes", defaults.Observability.FlightRecorderMaxBytes, "Approximate maximum memory in bytes for FlightRecorder")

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
		SearchPaths: opts.searchPaths,
	})
	if err != nil {
		return Config{}, fmt.Errorf("bowld: %w", err)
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
		case "objectstore-max-object-size":
			cfg.ObjectStore.MaxObjectSize = flagCfg.ObjectStore.MaxObjectSize
		case "volume-default-max-bytes":
			cfg.Volume.DefaultMaxBytes = flagCfg.Volume.DefaultMaxBytes
		case "layer-cache-dir":
			cfg.Layer.CacheDir = flagCfg.Layer.CacheDir
		case "env-disk-size-bytes":
			cfg.Env.DiskSizeBytes = flagCfg.Env.DiskSizeBytes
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

	if err := validateCommon(cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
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
	if c.Volume.DefaultMaxBytes < 0 {
		return fmt.Errorf("bowld: volume.default_max_bytes must be >= 0, got %d", c.Volume.DefaultMaxBytes)
	}
	if c.Env.DiskSizeBytes < 0 {
		return fmt.Errorf("bowld: env.disk_size_bytes must be >= 0, got %d", c.Env.DiskSizeBytes)
	}
	if _, err := obs.ParseLogLevel(c.Logging.Level); err != nil {
		return fmt.Errorf("bowld: %w", err)
	}
	if _, err := obs.ValidateLogFormat(c.Logging.Format); err != nil {
		return fmt.Errorf("bowld: %w", err)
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
