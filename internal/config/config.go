package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"go.yaml.in/yaml/v3"
)

const (
	EnvConfigPath     = "BOWL_CONFIG"
	DefaultConfigFile = "bowl.yaml"

	DefaultDataDir                 = "./data"
	DefaultUnixSocket              = "/tmp/bowl/bowld.sock"
	DefaultServerShutdownTimeout   = 15 * time.Second
	DefaultServerReadHeaderTimeout = 10 * time.Second
	DefaultServerIdleTimeout       = 60 * time.Second
)

type Config struct {
	DataDir       string              `yaml:"data_dir"`
	UnixSocket    string              `yaml:"unix_socket"`
	ListenAddr    string              `yaml:"listen_addr"`
	Server        ServerConfig        `yaml:"server"`
	Database      DatabaseConfig      `yaml:"database"`
	ObjectStore   ObjectStoreConfig   `yaml:"objectstore"`
	Volume        VolumeConfig        `yaml:"volume"`
	Layer         LayerConfig         `yaml:"layer"`
	Env           EnvConfig           `yaml:"env"`
	Logging       LoggingConfig       `yaml:"logging"`
	Observability ObservabilityConfig `yaml:"observability"`
	Client        ClientConfig        `yaml:"client"`
}

type ServerConfig struct {
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
}

type DatabaseConfig struct {
	URL string `yaml:"url"`
}

type ObjectStoreConfig struct {
	MaxObjectSize int64 `yaml:"max_object_size"`
}

type VolumeConfig struct {
	DefaultMaxBytes int64 `yaml:"default_max_bytes"`
}

type LayerConfig struct {
	CacheDir string `yaml:"cache_dir"`
}

type EnvConfig struct {
	DiskSizeBytes int64 `yaml:"disk_size_bytes"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type ObservabilityConfig struct {
	AdminAddr              string        `yaml:"admin_addr"`
	FlightRecorderEnabled  bool          `yaml:"flight_recorder_enabled"`
	FlightRecorderMinAge   time.Duration `yaml:"flight_recorder_min_age"`
	FlightRecorderMaxBytes int64         `yaml:"flight_recorder_max_bytes"`
}

type ClientConfig struct {
	Host   string `yaml:"host"`
	Socket string `yaml:"socket"`
	JSON   bool   `yaml:"json"`
	Quiet  bool   `yaml:"quiet"`
}

type LoadOptions struct {
	ConfigPath  string
	DisableFile bool
	SearchPaths []string
	LookupEnv   func(string) (string, bool)
}

func Default() Config {
	return Config{
		DataDir:    DefaultDataDir,
		UnixSocket: DefaultUnixSocket,
		Server: ServerConfig{
			ShutdownTimeout:   DefaultServerShutdownTimeout,
			ReadHeaderTimeout: DefaultServerReadHeaderTimeout,
			IdleTimeout:       DefaultServerIdleTimeout,
		},
		ObjectStore: ObjectStoreConfig{MaxObjectSize: 4 << 20},
		Volume:      VolumeConfig{DefaultMaxBytes: 16 << 30},
		Logging:     LoggingConfig{Level: "info", Format: "json"},
		Observability: ObservabilityConfig{
			FlightRecorderMinAge:   10 * time.Second,
			FlightRecorderMaxBytes: 10 << 20,
		},
	}
}

func DefaultSearchPaths() []string {
	paths := []string{"."}
	if home, err := os.UserHomeDir(); err == nil {
		paths = append(paths, filepath.Join(home, ".config", "bowl"))
	}
	return append(paths, "/etc/bowl")
}

func Load(opts LoadOptions) (Config, error) {
	lookup := opts.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}

	cfg := Default()
	if !opts.DisableFile {
		path := opts.ConfigPath
		if path == "" {
			path, _ = lookup(EnvConfigPath)
		}
		if path == "" {
			for _, dir := range opts.SearchPaths {
				candidate := filepath.Join(dir, DefaultConfigFile)
				if _, err := os.Stat(candidate); err == nil {
					path = candidate
					break
				}
			}
		}
		if path != "" {
			data, err := os.ReadFile(path)
			if err != nil {
				return Config{}, fmt.Errorf("config: read %s: %w", path, err)
			}
			dec := yaml.NewDecoder(bytes.NewReader(data))
			dec.KnownFields(true)
			if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
				return Config{}, fmt.Errorf("config: decode %s: %w", path, err)
			}
		}
	}

	for _, b := range []struct {
		env string
		dst *string
	}{
		{"BOWL_DATA_DIR", &cfg.DataDir},
		{"BOWL_UNIX_SOCKET", &cfg.UnixSocket},
		{"BOWL_LISTEN_ADDR", &cfg.ListenAddr},
		{"BOWL_DATABASE_URL", &cfg.Database.URL},
		{"BOWL_LAYER_CACHE_DIR", &cfg.Layer.CacheDir},
		{"BOWL_LOG_LEVEL", &cfg.Logging.Level},
		{"BOWL_LOG_FORMAT", &cfg.Logging.Format},
		{"BOWL_ADMIN_ADDR", &cfg.Observability.AdminAddr},
		{"BOWL_HOST", &cfg.Client.Host},
		{"BOWL_SOCKET", &cfg.Client.Socket},
	} {
		if v, ok := lookup(b.env); ok {
			*b.dst = v
		}
	}

	for _, b := range []struct {
		env string
		dst *int64
	}{
		{"BOWL_OBJECTSTORE_MAX_OBJECT_SIZE", &cfg.ObjectStore.MaxObjectSize},
		{"BOWL_VOLUME_DEFAULT_MAX_BYTES", &cfg.Volume.DefaultMaxBytes},
		{"BOWL_ENV_DISK_SIZE_BYTES", &cfg.Env.DiskSizeBytes},
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MAX_BYTES", &cfg.Observability.FlightRecorderMaxBytes},
	} {
		if raw, ok := lookup(b.env); ok {
			v, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				return Config{}, fmt.Errorf("config: invalid %s=%q: %w", b.env, raw, err)
			}
			*b.dst = v
		}
	}

	for _, b := range []struct {
		env string
		dst *time.Duration
	}{
		{"BOWL_SERVER_SHUTDOWN_TIMEOUT", &cfg.Server.ShutdownTimeout},
		{"BOWL_SERVER_READ_HEADER_TIMEOUT", &cfg.Server.ReadHeaderTimeout},
		{"BOWL_SERVER_IDLE_TIMEOUT", &cfg.Server.IdleTimeout},
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MIN_AGE", &cfg.Observability.FlightRecorderMinAge},
	} {
		if raw, ok := lookup(b.env); ok {
			v, err := time.ParseDuration(raw)
			if err != nil {
				return Config{}, fmt.Errorf("config: invalid %s=%q: %w", b.env, raw, err)
			}
			*b.dst = v
		}
	}

	for _, b := range []struct {
		env string
		dst *bool
	}{
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED", &cfg.Observability.FlightRecorderEnabled},
		{"BOWL_JSON", &cfg.Client.JSON},
		{"BOWL_QUIET", &cfg.Client.Quiet},
	} {
		if raw, ok := lookup(b.env); ok {
			v, err := strconv.ParseBool(raw)
			if err != nil {
				return Config{}, fmt.Errorf("config: invalid %s=%q: %w", b.env, raw, err)
			}
			*b.dst = v
		}
	}

	return cfg, nil
}
