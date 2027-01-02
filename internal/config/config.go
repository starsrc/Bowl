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
	Sandbox       SandboxConfig       `yaml:"sandbox"`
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
	DataDir       string `yaml:"data_dir"`
	MaxObjectSize int64  `yaml:"max_object_size"`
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

type SandboxConfig struct {
	StateDir               string               `yaml:"state_dir"`
	FirecrackerBin         string               `yaml:"firecracker_bin"`
	KernelImagePath        string               `yaml:"kernel_image_path"`
	AgentLayerRef          string               `yaml:"agent_layer_ref"`
	MaxNBDDevices          int                  `yaml:"max_nbd_devices"`
	DefaultVCPU            int                  `yaml:"default_vcpu"`
	DefaultMemoryMB        int                  `yaml:"default_memory_mb"`
	DefaultRootfsSizeBytes int64                `yaml:"default_rootfs_size_bytes"`
	DefaultIdleTimeout     time.Duration        `yaml:"default_idle_timeout"`
	MaxTTL                 time.Duration        `yaml:"max_ttl"`
	BuildTimeout           time.Duration        `yaml:"build_timeout"`
	Network                SandboxNetworkConfig `yaml:"network"`
	SSH                    SandboxSSHConfig     `yaml:"ssh"`
}

type SandboxSSHConfig struct {
	ListenAddr  string `yaml:"listen_addr"`
	HostKeyPath string `yaml:"host_key_path"`
}

type SandboxNetworkConfig struct {
	HostCIDR        string   `yaml:"host_cidr"`
	VrtCIDR         string   `yaml:"vrt_cidr"`
	GlobalDenyOut   []string `yaml:"global_deny_out"`
	DNSUpstreams    []string `yaml:"dns_upstreams"`
	ManageDockerFwd bool     `yaml:"manage_docker_fwd"`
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
		Sandbox: SandboxConfig{
			FirecrackerBin:         "firecracker",
			MaxNBDDevices:          64,
			DefaultVCPU:            2,
			DefaultMemoryMB:        512,
			DefaultRootfsSizeBytes: 8 << 30,
			DefaultIdleTimeout:     5 * time.Minute,
			BuildTimeout:           5 * time.Minute,
			Network: SandboxNetworkConfig{
				HostCIDR:        "10.11.0.0/16",
				VrtCIDR:         "10.12.0.0/16",
				GlobalDenyOut:   []string{"169.254.0.0/16", "127.0.0.0/8", "100.64.0.0/10"},
				DNSUpstreams:    []string{},
				ManageDockerFwd: true,
			},
		},
		Logging: LoggingConfig{Level: "info", Format: "json"},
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
		{"BOWL_OBJECTSTORE_DATA_DIR", &cfg.ObjectStore.DataDir},
		{"BOWL_LAYER_CACHE_DIR", &cfg.Layer.CacheDir},
		{"BOWL_SANDBOX_STATE_DIR", &cfg.Sandbox.StateDir},
		{"BOWL_SANDBOX_FIRECRACKER_BIN", &cfg.Sandbox.FirecrackerBin},
		{"BOWL_SANDBOX_KERNEL_IMAGE_PATH", &cfg.Sandbox.KernelImagePath},
		{"BOWL_SANDBOX_AGENT_LAYER_REF", &cfg.Sandbox.AgentLayerRef},
		{"BOWL_SANDBOX_NETWORK_HOST_CIDR", &cfg.Sandbox.Network.HostCIDR},
		{"BOWL_SANDBOX_NETWORK_VRT_CIDR", &cfg.Sandbox.Network.VrtCIDR},
		{"BOWL_SANDBOX_SSH_LISTEN_ADDR", &cfg.Sandbox.SSH.ListenAddr},
		{"BOWL_SANDBOX_SSH_HOST_KEY_PATH", &cfg.Sandbox.SSH.HostKeyPath},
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
		dst *int
	}{
		{"BOWL_SANDBOX_MAX_NBD_DEVICES", &cfg.Sandbox.MaxNBDDevices},
		{"BOWL_SANDBOX_DEFAULT_VCPU", &cfg.Sandbox.DefaultVCPU},
		{"BOWL_SANDBOX_DEFAULT_MEMORY_MB", &cfg.Sandbox.DefaultMemoryMB},
	} {
		if raw, ok := lookup(b.env); ok {
			v, err := strconv.Atoi(raw)
			if err != nil {
				return Config{}, fmt.Errorf("config: invalid %s=%q: %w", b.env, raw, err)
			}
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
		{"BOWL_SANDBOX_DEFAULT_ROOTFS_SIZE_BYTES", &cfg.Sandbox.DefaultRootfsSizeBytes},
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
		{"BOWL_SANDBOX_DEFAULT_IDLE_TIMEOUT", &cfg.Sandbox.DefaultIdleTimeout},
		{"BOWL_SANDBOX_MAX_TTL", &cfg.Sandbox.MaxTTL},
		{"BOWL_SANDBOX_BUILD_TIMEOUT", &cfg.Sandbox.BuildTimeout},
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
		{"BOWL_SANDBOX_NETWORK_MANAGE_DOCKER_FWD", &cfg.Sandbox.Network.ManageDockerFwd},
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
