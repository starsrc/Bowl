package config

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

const EnvConfigPath = "BOWL_CONFIG"

type LoadOptions struct {
	ConfigPath    string
	ConfigPathSet bool
	LookupEnv     func(string) (string, bool)
	SearchPaths   []string
	FlagValues    map[string]viper.FlagValue
}

type LoadResult struct {
	Config     Config
	YAMLConfig Config
}

type valueKind uint8

const (
	kindString valueKind = iota
	kindBool
	kindInt
	kindInt64
	kindDuration
)

type envBinding struct {
	key      string
	envNames []string
	kind     valueKind
}

var envBindings = []envBinding{
	{key: "data_dir", envNames: []string{"BOWL_DATA_DIR"}, kind: kindString},
	{key: "unix_socket", envNames: []string{"BOWL_UNIX_SOCKET"}, kind: kindString},
	{key: "listen_addr", envNames: []string{"BOWL_LISTEN_ADDR"}, kind: kindString},

	{key: "server.shutdown_timeout", envNames: []string{"BOWL_SERVER_SHUTDOWN_TIMEOUT"}, kind: kindDuration},
	{key: "server.read_header_timeout", envNames: []string{"BOWL_SERVER_READ_HEADER_TIMEOUT"}, kind: kindDuration},
	{key: "server.idle_timeout", envNames: []string{"BOWL_SERVER_IDLE_TIMEOUT"}, kind: kindDuration},

	{key: "database.url", envNames: []string{"BOWL_DATABASE_URL"}, kind: kindString},

	{key: "objectstore.max_object_size", envNames: []string{"BOWL_OBJECTSTORE_MAX_OBJECT_SIZE"}, kind: kindInt64},

	{key: "volume.block_data_dir", envNames: []string{"BOWL_VOLUME_BLOCK_DATA_DIR"}, kind: kindString},
	{key: "volume.block_direct_io", envNames: []string{"BOWL_VOLUME_BLOCK_DIRECT_IO"}, kind: kindBool},
	{key: "volume.max_cached_images", envNames: []string{"BOWL_VOLUME_MAX_CACHED_IMAGES"}, kind: kindInt},
	{key: "volume.default_max_bytes", envNames: []string{"BOWL_VOLUME_DEFAULT_MAX_BYTES"}, kind: kindInt64},
	{key: "volume.pending_delete_grace", envNames: []string{"BOWL_VOLUME_PENDING_DELETE_GRACE"}, kind: kindDuration},

	{key: "layer.cache_dir", envNames: []string{"BOWL_LAYER_CACHE_DIR"}, kind: kindString},

	{key: "logging.level", envNames: []string{"BOWL_LOG_LEVEL", "BOWL_LOGGING_LEVEL"}, kind: kindString},
	{key: "logging.format", envNames: []string{"BOWL_LOG_FORMAT", "BOWL_LOGGING_FORMAT"}, kind: kindString},

	{key: "observability.admin_addr", envNames: []string{"BOWL_ADMIN_ADDR", "BOWL_OBSERVABILITY_ADMIN_ADDR"}, kind: kindString},
	{key: "observability.slow_block_threshold", envNames: []string{"BOWL_OBSERVABILITY_SLOW_BLOCK_THRESHOLD"}, kind: kindDuration},
	{key: "observability.flight_recorder_enabled", envNames: []string{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED"}, kind: kindBool},
	{key: "observability.flight_recorder_min_age", envNames: []string{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MIN_AGE"}, kind: kindDuration},
	{key: "observability.flight_recorder_max_bytes", envNames: []string{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MAX_BYTES"}, kind: kindInt64},

	{key: "client.host", envNames: []string{"BOWL_HOST", "BOWL_CLIENT_HOST"}, kind: kindString},
	{key: "client.socket", envNames: []string{"BOWL_SOCKET", "BOWL_CLIENT_SOCKET"}, kind: kindString},
	{key: "client.json", envNames: []string{"BOWL_JSON", "BOWL_CLIENT_JSON"}, kind: kindBool},
	{key: "client.quiet", envNames: []string{"BOWL_QUIET", "BOWL_CLIENT_QUIET"}, kind: kindBool},
}

func DefaultSearchPaths(lookupEnv func(string) (string, bool)) []string {
	paths := []string{"."}
	var home string
	if lookupEnv != nil {
		if h, ok := lookupEnv("HOME"); ok {
			home = strings.TrimSpace(h)
		}
	} else if h, err := os.UserHomeDir(); err == nil {
		home = strings.TrimSpace(h)
	}
	if home != "" {
		paths = append(paths, filepath.Join(home, ".config", "bowl"))
	}
	paths = append(paths, "/etc/bowl")
	return paths
}

type stdlibFlagValue struct {
	flag    *flag.Flag
	changed bool
	valType string
}

func (f stdlibFlagValue) HasChanged() bool    { return f.changed }
func (f stdlibFlagValue) Name() string        { return f.flag.Name }
func (f stdlibFlagValue) ValueString() string { return f.flag.Value.String() }
func (f stdlibFlagValue) ValueType() string   { return f.valType }

func stdlibValueType(v flag.Value) string {
	if bf, ok := v.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
		return "bool"
	}
	if v == nil {
		return "string"
	}
	switch reflect.TypeOf(v).String() {
	case "*flag.intValue":
		return "int"
	case "*flag.durationValue":
		return "duration"
	default:
		return "string"
	}
}

func NewStdlibFlagValues(fs *flag.FlagSet, keyByFlag map[string]string) map[string]viper.FlagValue {
	if fs == nil || len(keyByFlag) == 0 {
		return nil
	}
	changed := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		changed[f.Name] = true
	})
	out := make(map[string]viper.FlagValue, len(keyByFlag))
	fs.VisitAll(func(f *flag.Flag) {
		key, ok := keyByFlag[f.Name]
		if !ok || key == "" {
			return
		}
		out[key] = stdlibFlagValue{
			flag:    f,
			changed: changed[f.Name],
			valType: stdlibValueType(f.Value),
		}
	})
	return out
}

type pflagAdapter struct {
	flag *pflag.Flag
}

func (f pflagAdapter) HasChanged() bool    { return f.flag.Changed }
func (f pflagAdapter) Name() string        { return f.flag.Name }
func (f pflagAdapter) ValueString() string { return f.flag.Value.String() }
func (f pflagAdapter) ValueType() string   { return f.flag.Value.Type() }

func NewPFlagValues(fs *pflag.FlagSet, keyByFlag map[string]string) map[string]viper.FlagValue {
	if fs == nil || len(keyByFlag) == 0 {
		return nil
	}
	out := make(map[string]viper.FlagValue, len(keyByFlag))
	for flagName, key := range keyByFlag {
		if key == "" {
			continue
		}
		f := fs.Lookup(flagName)
		if f == nil {
			continue
		}
		out[key] = pflagAdapter{flag: f}
	}
	return out
}

func Load(opts LoadOptions) (LoadResult, error) {
	lookup := opts.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}

	v := viper.New()
	v.SetConfigType(DefaultConfigType)

	var yamlCfg Config

	shouldRead, required := configureFileSource(v, opts, lookup)
	if shouldRead {
		if err := v.ReadInConfig(); err != nil {
			var notFound viper.ConfigFileNotFoundError
			if required || (!errors.As(err, &notFound) && !errors.Is(err, os.ErrNotExist)) {
				return LoadResult{}, fmt.Errorf("config: read config file: %w", err)
			}
		} else {
			if err := v.UnmarshalExact(&yamlCfg); err != nil {
				return LoadResult{}, fmt.Errorf("config: decode yaml %s: %w", v.ConfigFileUsed(), err)
			}
			yamlCfg.trimStrings()
		}
	}

	setDefaults(v, Default())

	envMap, err := buildEnvOverlayMap(lookup)
	if err != nil {
		return LoadResult{}, err
	}
	if len(envMap) > 0 {
		if err := v.MergeConfigMap(envMap); err != nil {
			return LoadResult{}, fmt.Errorf("config: merge environment: %w", err)
		}
	}

	for key, fv := range opts.FlagValues {
		if fv == nil {
			continue
		}
		if err := v.BindFlagValue(key, fv); err != nil {
			return LoadResult{}, fmt.Errorf("config: bind flag %q: %w", key, err)
		}
	}

	cfg := Default()
	if err := v.UnmarshalExact(&cfg); err != nil {
		return LoadResult{}, fmt.Errorf("config: unmarshal: %w", err)
	}
	cfg.Normalize()

	return LoadResult{
		Config:     cfg,
		YAMLConfig: yamlCfg,
	}, nil
}

func configureFileSource(v *viper.Viper, opts LoadOptions, lookup func(string) (string, bool)) (shouldRead bool, required bool) {
	if opts.ConfigPathSet {
		trimmed := strings.TrimSpace(opts.ConfigPath)
		if trimmed == "" {
			return false, false
		}
		v.SetConfigFile(trimmed)
		return true, true
	}

	if envPath, ok := lookup(EnvConfigPath); ok && strings.TrimSpace(envPath) != "" {
		v.SetConfigFile(strings.TrimSpace(envPath))
		return true, true
	}

	added := 0
	for _, dir := range opts.SearchPaths {
		trimmed := strings.TrimSpace(dir)
		if trimmed == "" {
			continue
		}
		v.AddConfigPath(trimmed)
		added++
	}
	if added == 0 {
		return false, false
	}
	v.SetConfigName(DefaultConfigName)
	return true, false
}

func setDefaults(v *viper.Viper, d Config) {
	v.SetDefault("data_dir", d.DataDir)
	v.SetDefault("unix_socket", d.UnixSocket)
	v.SetDefault("listen_addr", d.ListenAddr)

	v.SetDefault("server.shutdown_timeout", d.Server.ShutdownTimeout)
	v.SetDefault("server.read_header_timeout", d.Server.ReadHeaderTimeout)
	v.SetDefault("server.idle_timeout", d.Server.IdleTimeout)

	v.SetDefault("database.url", d.Database.URL)

	v.SetDefault("objectstore.max_object_size", d.ObjectStore.MaxObjectSize)

	v.SetDefault("volume.block_data_dir", d.Volume.BlockDataDir)
	v.SetDefault("volume.block_direct_io", d.Volume.BlockDirectIO)
	v.SetDefault("volume.max_cached_images", d.Volume.MaxCachedImages)
	v.SetDefault("volume.default_max_bytes", d.Volume.DefaultMaxBytes)
	v.SetDefault("volume.pending_delete_grace", d.Volume.PendingDeleteGrace)

	v.SetDefault("layer.cache_dir", d.Layer.CacheDir)

	v.SetDefault("logging.level", d.Logging.Level)
	v.SetDefault("logging.format", d.Logging.Format)

	v.SetDefault("observability.admin_addr", d.Observability.AdminAddr)
	v.SetDefault("observability.slow_block_threshold", d.Observability.SlowBlockThreshold)
	v.SetDefault("observability.flight_recorder_enabled", d.Observability.FlightRecorderEnabled)
	v.SetDefault("observability.flight_recorder_min_age", d.Observability.FlightRecorderMinAge)
	v.SetDefault("observability.flight_recorder_max_bytes", d.Observability.FlightRecorderMaxBytes)

	v.SetDefault("client.host", d.Client.Host)
	v.SetDefault("client.socket", d.Client.Socket)
	v.SetDefault("client.json", d.Client.JSON)
	v.SetDefault("client.quiet", d.Client.Quiet)
}

func buildEnvOverlayMap(lookup func(string) (string, bool)) (map[string]any, error) {
	if lookup == nil {
		return nil, nil
	}
	overlay := make(map[string]any)
	for _, b := range envBindings {
		val, found, err := lookupTypedEnv(lookup, b)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		setNestedKey(overlay, b.key, val)
	}
	return overlay, nil
}

func lookupTypedEnv(lookup func(string) (string, bool), b envBinding) (any, bool, error) {
	for _, name := range b.envNames {
		raw, ok := lookup(name)
		if !ok {
			continue
		}
		if b.kind == kindString {
			return raw, true, nil
		}
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		switch b.kind {
		case kindBool:
			parsed, err := strconv.ParseBool(trimmed)
			if err != nil {
				return nil, false, fmt.Errorf("config: invalid %s=%q: %w", name, raw, err)
			}
			return parsed, true, nil
		case kindInt:
			parsed, err := strconv.Atoi(trimmed)
			if err != nil {
				return nil, false, fmt.Errorf("config: invalid %s=%q: %w", name, raw, err)
			}
			return parsed, true, nil
		case kindInt64:
			parsed, err := strconv.ParseInt(trimmed, 10, 64)
			if err != nil {
				return nil, false, fmt.Errorf("config: invalid %s=%q: %w", name, raw, err)
			}
			return parsed, true, nil
		case kindDuration:
			parsed, err := time.ParseDuration(trimmed)
			if err != nil {
				return nil, false, fmt.Errorf("config: invalid %s=%q: %w", name, raw, err)
			}
			return parsed, true, nil
		}
	}
	return nil, false, nil
}

func setNestedKey(root map[string]any, dottedKey string, val any) {
	parts := strings.Split(dottedKey, ".")
	cur := root
	for i := 0; i < len(parts)-1; i++ {
		part := parts[i]
		next, ok := cur[part].(map[string]any)
		if !ok {
			next = make(map[string]any)
			cur[part] = next
		}
		cur = next
	}
	cur[parts[len(parts)-1]] = val
}
