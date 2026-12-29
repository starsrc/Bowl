package config

import (
	"path/filepath"
	"strings"
	"time"
)

const (
	DefaultConfigName = "bowl"
	DefaultConfigType = "yaml"

	DefaultDataDir    = "./data"
	DefaultUnixSocket = "/tmp/bowl/bowld.sock"

	DefaultServerShutdownTimeout   = 15 * time.Second
	DefaultServerReadHeaderTimeout = 10 * time.Second
	DefaultServerIdleTimeout       = 60 * time.Second

	DefaultObjectStoreMaxObjectSize int64 = 4 << 20

	DefaultVolumeMaxCachedImages          = 16
	DefaultVolumeMaxBytes           int64 = 16 << 30
	DefaultVolumePendingDeleteGrace       = 30 * time.Second

	DefaultLogLevel  = "info"
	DefaultLogFormat = "json"

	DefaultSlowBlockThreshold           = 100 * time.Millisecond
	DefaultFlightRecorderMinAge         = 10 * time.Second
	DefaultFlightRecorderMaxBytes int64 = 10 << 20
)

type Config struct {
	DataDir       string              `mapstructure:"data_dir"`
	UnixSocket    string              `mapstructure:"unix_socket"`
	ListenAddr    string              `mapstructure:"listen_addr"`
	Server        ServerConfig        `mapstructure:"server"`
	Database      DatabaseConfig      `mapstructure:"database"`
	ObjectStore   ObjectStoreConfig   `mapstructure:"objectstore"`
	Volume        VolumeConfig        `mapstructure:"volume"`
	Layer         LayerConfig         `mapstructure:"layer"`
	Logging       LoggingConfig       `mapstructure:"logging"`
	Observability ObservabilityConfig `mapstructure:"observability"`
	Client        ClientConfig        `mapstructure:"client"`
}

type ServerConfig struct {
	ShutdownTimeout   time.Duration `mapstructure:"shutdown_timeout"`
	ReadHeaderTimeout time.Duration `mapstructure:"read_header_timeout"`
	IdleTimeout       time.Duration `mapstructure:"idle_timeout"`
}

type DatabaseConfig struct {
	URL string `mapstructure:"url"`
}

type ObjectStoreConfig struct {
	MaxObjectSize int64 `mapstructure:"max_object_size"`
}

type VolumeConfig struct {
	BlockDataDir       string        `mapstructure:"block_data_dir"`
	BlockDirectIO      bool          `mapstructure:"block_direct_io"`
	MaxCachedImages    int           `mapstructure:"max_cached_images"`
	DefaultMaxBytes    int64         `mapstructure:"default_max_bytes"`
	PendingDeleteGrace time.Duration `mapstructure:"pending_delete_grace"`
}

type LayerConfig struct {
	CacheDir string `mapstructure:"cache_dir"`
}

type LoggingConfig struct {
	Level  string `mapstructure:"level"`
	Format string `mapstructure:"format"`
}

type ObservabilityConfig struct {
	AdminAddr              string        `mapstructure:"admin_addr"`
	SlowBlockThreshold     time.Duration `mapstructure:"slow_block_threshold"`
	FlightRecorderEnabled  bool          `mapstructure:"flight_recorder_enabled"`
	FlightRecorderMinAge   time.Duration `mapstructure:"flight_recorder_min_age"`
	FlightRecorderMaxBytes int64         `mapstructure:"flight_recorder_max_bytes"`
}

type ClientConfig struct {
	Host   string `mapstructure:"host"`
	Socket string `mapstructure:"socket"`
	JSON   bool   `mapstructure:"json"`
	Quiet  bool   `mapstructure:"quiet"`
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
		ObjectStore: ObjectStoreConfig{
			MaxObjectSize: DefaultObjectStoreMaxObjectSize,
		},
		Volume: VolumeConfig{
			MaxCachedImages:    DefaultVolumeMaxCachedImages,
			DefaultMaxBytes:    DefaultVolumeMaxBytes,
			PendingDeleteGrace: DefaultVolumePendingDeleteGrace,
		},
		Logging: LoggingConfig{
			Level:  DefaultLogLevel,
			Format: DefaultLogFormat,
		},
		Observability: ObservabilityConfig{
			SlowBlockThreshold:     DefaultSlowBlockThreshold,
			FlightRecorderMinAge:   DefaultFlightRecorderMinAge,
			FlightRecorderMaxBytes: DefaultFlightRecorderMaxBytes,
		},
	}
}

func (c Config) EffectiveVolumeBlockDataDir() string {
	if v := strings.TrimSpace(c.Volume.BlockDataDir); v != "" {
		return v
	}
	if d := strings.TrimSpace(c.DataDir); d != "" {
		return filepath.Join(d, "blocks")
	}
	return ""
}

func (c Config) EffectiveLayerCacheDir() string {
	if v := strings.TrimSpace(c.Layer.CacheDir); v != "" {
		return v
	}
	if d := strings.TrimSpace(c.DataDir); d != "" {
		return filepath.Join(d, "layers")
	}
	return ""
}

func (c *Config) Normalize() {
	c.trimStrings()
	c.Logging.Level = strings.ToLower(c.Logging.Level)
	if c.Logging.Level == "" {
		c.Logging.Level = DefaultLogLevel
	}
	c.Logging.Format = strings.ToLower(c.Logging.Format)
	if c.Logging.Format == "" {
		c.Logging.Format = DefaultLogFormat
	}
}

func (c *Config) trimStrings() {
	c.DataDir = strings.TrimSpace(c.DataDir)
	c.UnixSocket = strings.TrimSpace(c.UnixSocket)
	c.ListenAddr = strings.TrimSpace(c.ListenAddr)
	c.Database.URL = strings.TrimSpace(c.Database.URL)
	c.Volume.BlockDataDir = strings.TrimSpace(c.Volume.BlockDataDir)
	c.Layer.CacheDir = strings.TrimSpace(c.Layer.CacheDir)
	c.Logging.Level = strings.TrimSpace(c.Logging.Level)
	c.Logging.Format = strings.TrimSpace(c.Logging.Format)
	c.Observability.AdminAddr = strings.TrimSpace(c.Observability.AdminAddr)
	c.Client.Host = strings.TrimSpace(c.Client.Host)
	c.Client.Socket = strings.TrimSpace(c.Client.Socket)
}
