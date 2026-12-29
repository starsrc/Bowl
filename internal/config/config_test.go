package config

import (
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/spf13/pflag"
)

func emptyLookup(string) (string, bool) {
	return "", false
}

func mapLookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func writeYAML(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	return p
}

func TestDefaultAndEffectivePaths(t *testing.T) {
	cfg := Default()
	if cfg.DataDir != "./data" || cfg.UnixSocket != DefaultUnixSocket {
		t.Fatalf("unexpected core defaults: %+v", cfg)
	}
	if cfg.Server.ShutdownTimeout != 15*time.Second || cfg.Server.ReadHeaderTimeout != 10*time.Second || cfg.Server.IdleTimeout != 60*time.Second {
		t.Fatalf("unexpected server defaults: %+v", cfg.Server)
	}
	if cfg.ObjectStore.MaxObjectSize != 4<<20 {
		t.Fatalf("unexpected objectstore defaults: max_object_size=%d", cfg.ObjectStore.MaxObjectSize)
	}
	if cfg.Volume.DefaultMaxBytes != 16<<30 ||
		cfg.Volume.PendingDeleteGrace != 30*time.Second {
		t.Fatalf("unexpected volume defaults: %+v", cfg.Volume)
	}
	if cfg.Env.MaxCachedImages != 16 ||
		cfg.Env.PendingDeleteGrace != 30*time.Second {
		t.Fatalf("unexpected env defaults: %+v", cfg.Env)
	}

	if got := cfg.EffectiveEnvCacheDir(); got != filepath.Join("./data", "envs") {
		t.Fatalf("EffectiveEnvCacheDir() = %q", got)
	}

	cfg.Env.CacheDir = "/mnt/envs"
	if got := cfg.EffectiveEnvCacheDir(); got != "/mnt/envs" {
		t.Fatalf("explicit EffectiveEnvCacheDir() = %q", got)
	}

	gotPaths := DefaultSearchPaths(mapLookup(map[string]string{"HOME": "/tmp/test-home"}))
	wantPaths := []string{".", filepath.Join("/tmp/test-home", ".config", "bowl"), "/etc/bowl"}
	if !reflect.DeepEqual(gotPaths, wantPaths) {
		t.Fatalf("DefaultSearchPaths = %v, want %v", gotPaths, wantPaths)
	}
	gotNoHome := DefaultSearchPaths(emptyLookup)
	wantNoHome := []string{".", "/etc/bowl"}
	if !reflect.DeepEqual(gotNoHome, wantNoHome) {
		t.Fatalf("DefaultSearchPaths(no home) = %v, want %v", gotNoHome, wantNoHome)
	}
}

func TestExampleYAMLMatchesDefaults(t *testing.T) {
	examplePath := filepath.Join("..", "..", "bowl.example.yaml")
	res, err := Load(LoadOptions{
		ConfigPath:    examplePath,
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	})
	if err != nil {
		t.Fatalf("Load(bowl.example.yaml): %v", err)
	}
	if !reflect.DeepEqual(res.Config, Default()) {
		t.Fatalf("bowl.example.yaml config differs from Default():\ngot:  %+v\nwant: %+v", res.Config, Default())
	}
}

func TestFourTierPrecedenceAndEmptyOverrides(t *testing.T) {
	dir := t.TempDir()
	yamlPath := writeYAML(t, dir, "bowl.yaml", `
data_dir: "/yaml/data"
unix_socket: "/yaml/bowld.sock"
listen_addr: "127.0.0.1:7000"
database:
  url: "postgres://yaml/db"
env:
  max_cached_images: 8
  pending_delete_grace: "45s"
server:
  idle_timeout: "3s"
objectstore:
  max_object_size: 1048576
`)

	resYAML, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	})
	if err != nil {
		t.Fatalf("Load YAML: %v", err)
	}
	if resYAML.Config.DataDir != "/yaml/data" ||
		resYAML.Config.UnixSocket != "/yaml/bowld.sock" ||
		resYAML.Config.Database.URL != "postgres://yaml/db" ||
		resYAML.Config.Env.MaxCachedImages != 8 ||
		resYAML.Config.Env.PendingDeleteGrace != 45*time.Second ||
		resYAML.Config.Server.IdleTimeout != 3*time.Second ||
		resYAML.Config.ObjectStore.MaxObjectSize != 1048576 {
		t.Fatalf("unexpected YAML config: %+v", resYAML.Config)
	}

	env := mapLookup(map[string]string{
		"BOWL_UNIX_SOCKET":                 "",
		"BOWL_DATABASE_URL":                "postgres://env/db",
		"BOWL_ENV_MAX_CACHED_IMAGES":       "12",
		"BOWL_ENV_PENDING_DELETE_GRACE":    "10s",
		"BOWL_SERVER_IDLE_TIMEOUT":         "5s",
		"BOWL_OBJECTSTORE_MAX_OBJECT_SIZE": "2097152",
	})
	resEnv, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     env,
	})
	if err != nil {
		t.Fatalf("Load Env > YAML: %v", err)
	}
	if resEnv.Config.UnixSocket != "" {
		t.Fatalf("expected BOWL_UNIX_SOCKET=\"\" to clear YAML unix_socket, got %q", resEnv.Config.UnixSocket)
	}
	if resEnv.Config.DataDir != "/yaml/data" ||
		resEnv.Config.Database.URL != "postgres://env/db" ||
		resEnv.Config.Env.MaxCachedImages != 12 ||
		resEnv.Config.Env.PendingDeleteGrace != 10*time.Second ||
		resEnv.Config.Server.IdleTimeout != 5*time.Second ||
		resEnv.Config.ObjectStore.MaxObjectSize != 2097152 {
		t.Fatalf("unexpected Env > YAML config: %+v", resEnv.Config)
	}

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	var (
		dataDir         string
		unixSocket      string
		dbURL           string
		maxCachedImages int
		envGrace        time.Duration
		idleTimeout     time.Duration
		maxObjSize      int64
	)
	fs.StringVar(&dataDir, "data-dir", DefaultDataDir, "")
	fs.StringVar(&unixSocket, "unix-socket", DefaultUnixSocket, "")
	fs.StringVar(&dbURL, "database-url", "", "")
	fs.IntVar(&maxCachedImages, "env-max-cached-images", DefaultEnvMaxCachedImages, "")
	fs.DurationVar(&envGrace, "env-pending-delete-grace", DefaultEnvPendingDeleteGrace, "")
	fs.DurationVar(&idleTimeout, "server-idle-timeout", DefaultServerIdleTimeout, "")
	fs.Int64Var(&maxObjSize, "objectstore-max-object-size", DefaultObjectStoreMaxObjectSize, "")

	if err := fs.Parse([]string{
		"--unix-socket", "",
		"--env-max-cached-images", "2",
		"--env-pending-delete-grace", "5s",
		"--server-idle-timeout", "250ms",
		"--objectstore-max-object-size", "4194304",
	}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}

	keyByFlag := map[string]string{
		"data-dir":                    "data_dir",
		"unix-socket":                 "unix_socket",
		"database-url":                "database.url",
		"env-max-cached-images":       "env.max_cached_images",
		"env-pending-delete-grace":    "env.pending_delete_grace",
		"server-idle-timeout":         "server.idle_timeout",
		"objectstore-max-object-size": "objectstore.max_object_size",
	}

	envWithSock := mapLookup(map[string]string{
		"BOWL_UNIX_SOCKET":              "/env/bowld.sock",
		"BOWL_DATABASE_URL":             "postgres://env/db",
		"BOWL_ENV_PENDING_DELETE_GRACE": "20s",
	})
	resFlag, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     envWithSock,
		FlagValues:    NewStdlibFlagValues(fs, keyByFlag),
	})
	if err != nil {
		t.Fatalf("Load Flag > Env > YAML: %v", err)
	}
	if resFlag.Config.DataDir != "/yaml/data" {
		t.Fatalf("unset --data-dir clobbered YAML: got %q", resFlag.Config.DataDir)
	}
	if resFlag.Config.Database.URL != "postgres://env/db" {
		t.Fatalf("unset --database-url clobbered env: got %q", resFlag.Config.Database.URL)
	}
	if resFlag.Config.UnixSocket != "" {
		t.Fatalf("explicit --unix-socket \"\" failed to override env/YAML: got %q", resFlag.Config.UnixSocket)
	}
	if resFlag.Config.Env.MaxCachedImages != 2 || resFlag.Config.Server.IdleTimeout != 250*time.Millisecond {
		t.Fatalf("explicit int/duration flags did not override env/YAML: env=%+v srv=%+v", resFlag.Config.Env, resFlag.Config.Server)
	}
	if resFlag.Config.Env.PendingDeleteGrace != 5*time.Second {
		t.Fatalf("explicit --env-pending-delete-grace=5s did not override env: got %s", resFlag.Config.Env.PendingDeleteGrace)
	}
	if resFlag.Config.ObjectStore.MaxObjectSize != 4194304 {
		t.Fatalf("explicit int64 flag did not override YAML: got %d", resFlag.Config.ObjectStore.MaxObjectSize)
	}
}

func TestSearchPathsAndConfigPathResolution(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	dir3 := t.TempDir()
	explicitDir := t.TempDir()

	p1 := writeYAML(t, dir1, "bowl.yaml", "data_dir: /from/dir1\n")
	p2 := writeYAML(t, dir2, "bowl.yaml", "data_dir: /from/dir2\n")
	p3 := writeYAML(t, dir3, "bowl.yaml", "data_dir: /from/dir3\n")
	pEnv := writeYAML(t, explicitDir, "env.yaml", "data_dir: /from/env-file\n")
	pFlag := writeYAML(t, explicitDir, "flag.yaml", "data_dir: /from/flag-file\n")

	searchPaths := []string{dir1, dir2, dir3}

	res, err := Load(LoadOptions{LookupEnv: emptyLookup, SearchPaths: searchPaths})
	if err != nil || res.Config.DataDir != "/from/dir1" {
		t.Fatalf("search dir1: cfg=%q err=%v", res.Config.DataDir, err)
	}

	_ = os.Remove(p1)
	res, err = Load(LoadOptions{LookupEnv: emptyLookup, SearchPaths: searchPaths})
	if err != nil || res.Config.DataDir != "/from/dir2" {
		t.Fatalf("search dir2: cfg=%q err=%v", res.Config.DataDir, err)
	}

	_ = os.Remove(p2)
	res, err = Load(LoadOptions{LookupEnv: emptyLookup, SearchPaths: searchPaths})
	if err != nil || res.Config.DataDir != "/from/dir3" {
		t.Fatalf("search dir3: cfg=%q err=%v", res.Config.DataDir, err)
	}

	res, err = Load(LoadOptions{
		LookupEnv:   mapLookup(map[string]string{"BOWL_CONFIG": pEnv}),
		SearchPaths: searchPaths,
	})
	if err != nil || res.Config.DataDir != "/from/env-file" {
		t.Fatalf("BOWL_CONFIG override: cfg=%q err=%v", res.Config.DataDir, err)
	}

	res, err = Load(LoadOptions{
		ConfigPath:    pFlag,
		ConfigPathSet: true,
		LookupEnv:     mapLookup(map[string]string{"BOWL_CONFIG": pEnv}),
		SearchPaths:   searchPaths,
	})
	if err != nil || res.Config.DataDir != "/from/flag-file" {
		t.Fatalf("--config override: cfg=%q err=%v", res.Config.DataDir, err)
	}

	res, err = Load(LoadOptions{
		ConfigPath:    "",
		ConfigPathSet: true,
		LookupEnv:     mapLookup(map[string]string{"BOWL_CONFIG": pEnv}),
		SearchPaths:   searchPaths,
	})
	if err != nil || res.Config.DataDir != DefaultDataDir {
		t.Fatalf("explicit empty --config should disable YAML loading: cfg=%q err=%v", res.Config.DataDir, err)
	}

	_ = os.Remove(p3)
	res, err = Load(LoadOptions{LookupEnv: emptyLookup, SearchPaths: searchPaths})
	if err != nil || res.Config.DataDir != DefaultDataDir {
		t.Fatalf("missing search path config should silently skip: cfg=%q err=%v", res.Config.DataDir, err)
	}

	if _, err := Load(LoadOptions{
		ConfigPath:    filepath.Join(explicitDir, "does-not-exist.yaml"),
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	}); err == nil {
		t.Fatalf("expected error for missing explicit --config")
	}

	if _, err := Load(LoadOptions{
		LookupEnv: mapLookup(map[string]string{"BOWL_CONFIG": filepath.Join(explicitDir, "does-not-exist.yaml")}),
	}); err == nil {
		t.Fatalf("expected error for missing BOWL_CONFIG")
	}
}

func TestYAMLStrictValidationAndEmptySections(t *testing.T) {
	dir := t.TempDir()

	unknownPath := writeYAML(t, dir, "unknown.yaml", "unknown_field: 123\n")
	if _, err := Load(LoadOptions{ConfigPath: unknownPath, ConfigPathSet: true, LookupEnv: emptyLookup}); err == nil {
		t.Fatalf("expected error for unknown YAML key")
	}

	nestedUnknownPath := writeYAML(t, dir, "nested-unknown.yaml", "volume:\n  bogus_option: 1\n")
	if _, err := Load(LoadOptions{ConfigPath: nestedUnknownPath, ConfigPathSet: true, LookupEnv: emptyLookup}); err == nil {
		t.Fatalf("expected error for unknown nested YAML key")
	}

	emptyFile := writeYAML(t, dir, "empty.yaml", "# only comments\n")
	resEmpty, err := Load(LoadOptions{ConfigPath: emptyFile, ConfigPathSet: true, LookupEnv: emptyLookup})
	if err != nil {
		t.Fatalf("Load empty YAML: %v", err)
	}
	if !reflect.DeepEqual(resEmpty.Config, Default()) {
		t.Fatalf("empty YAML altered defaults: %+v", resEmpty.Config)
	}

	nilSection := writeYAML(t, dir, "nil-section.yaml", "volume:\nenv:\nserver:\n")
	resNil, err := Load(LoadOptions{ConfigPath: nilSection, ConfigPathSet: true, LookupEnv: emptyLookup})
	if err != nil {
		t.Fatalf("Load nil-section YAML: %v", err)
	}
	if resNil.Config.Volume.DefaultMaxBytes != DefaultVolumeMaxBytes || resNil.Config.Env.MaxCachedImages != DefaultEnvMaxCachedImages {
		t.Fatalf("empty volume/env YAML block zeroed defaults: vol=%+v env=%+v", resNil.Config.Volume, resNil.Config.Env)
	}
	if resNil.Config.Server.ShutdownTimeout != DefaultServerShutdownTimeout {
		t.Fatalf("empty server: YAML block zeroed defaults: %+v", resNil.Config.Server)
	}
}

func TestAllSubsystemSectionsEnvAliasesAndErrors(t *testing.T) {
	dir := t.TempDir()
	fullYAML := writeYAML(t, dir, "full.yaml", `
data_dir: "/srv/bowl"
unix_socket: "/run/bowl.sock"
listen_addr: "127.0.0.1:8080"
server:
  shutdown_timeout: "20s"
  read_header_timeout: "12s"
  idle_timeout: "90s"
database:
  url: "postgres://user:pass@127.0.0.1:5432/bowl"
objectstore:
  max_object_size: 8388608
volume:
  default_max_bytes: 34359738368
env:
  cache_dir: "/srv/envs"
  max_cached_images: 32
  pending_delete_grace: "45s"
client:
  host: "https://api.example.com"
  socket: "/run/client.sock"
  json: true
  quiet: true
`)

	res, err := Load(LoadOptions{ConfigPath: fullYAML, ConfigPathSet: true, LookupEnv: emptyLookup})
	if err != nil {
		t.Fatalf("Load full YAML: %v", err)
	}
	c := res.Config
	if c.Server.ShutdownTimeout != 20*time.Second ||
		c.ObjectStore.MaxObjectSize != 8388608 ||
		c.Volume.DefaultMaxBytes != 34359738368 ||
		c.Env.CacheDir != "/srv/envs" || c.Env.MaxCachedImages != 32 || c.Env.PendingDeleteGrace != 45*time.Second ||
		c.Client.Host != "https://api.example.com" || !c.Client.JSON || !c.Client.Quiet {
		t.Fatalf("unexpected full YAML decode: %+v", c)
	}

	aliasRes, err := Load(LoadOptions{
		LookupEnv: mapLookup(map[string]string{
			"BOWL_CLIENT_HOST":           "http://canonical:8080",
			"BOWL_CLIENT_JSON":           "true",
			"BOWL_JSON":                  " ",
			"BOWL_ENV_MAX_CACHED_IMAGES": "   ",
		}),
	})
	if err != nil {
		t.Fatalf("Load aliases: %v", err)
	}
	if aliasRes.Config.Client.Host != "http://canonical:8080" {
		t.Fatalf("expected BOWL_CLIENT_HOST, got %q", aliasRes.Config.Client.Host)
	}
	if !aliasRes.Config.Client.JSON {
		t.Fatalf("expected canonical BOWL_CLIENT_JSON when BOWL_JSON is whitespace")
	}
	if aliasRes.Config.Env.MaxCachedImages != DefaultEnvMaxCachedImages {
		t.Fatalf("whitespace BOWL_ENV_MAX_CACHED_IMAGES should fall back to default, got %d", aliasRes.Config.Env.MaxCachedImages)
	}

	invalidEnvCases := []map[string]string{
		{"BOWL_ENV_MAX_CACHED_IMAGES": "abc"},
		{"BOWL_ENV_PENDING_DELETE_GRACE": "bad"},
		{"BOWL_OBJECTSTORE_MAX_OBJECT_SIZE": "nope"},
		{"BOWL_SERVER_SHUTDOWN_TIMEOUT": "15xx"},
	}
	for _, envCase := range invalidEnvCases {
		if _, err := Load(LoadOptions{LookupEnv: mapLookup(envCase)}); err == nil {
			t.Fatalf("expected error for invalid env %v", envCase)
		}
	}
}

func TestPFlagValuesAdapter(t *testing.T) {
	fs := pflag.NewFlagSet("bowl", pflag.ContinueOnError)
	var jsonOut, quiet bool
	fs.BoolVar(&jsonOut, "json", false, "")
	fs.BoolVarP(&quiet, "quiet", "q", false, "")
	if err := fs.Parse([]string{"--json=false"}); err != nil {
		t.Fatalf("pflag parse: %v", err)
	}

	res, err := Load(LoadOptions{
		LookupEnv: mapLookup(map[string]string{
			"BOWL_JSON":  "true",
			"BOWL_QUIET": "true",
		}),
		FlagValues: NewPFlagValues(fs, map[string]string{
			"json":  "client.json",
			"quiet": "client.quiet",
		}),
	})
	if err != nil {
		t.Fatalf("Load with pflag: %v", err)
	}
	if res.Config.Client.JSON {
		t.Fatalf("explicit --json=false should override BOWL_JSON=true")
	}
	if !res.Config.Client.Quiet {
		t.Fatalf("unset --quiet should preserve BOWL_QUIET=true")
	}
}

func TestLoggingAndObservabilityConfig(t *testing.T) {
	def := Default()
	if def.Logging.Level != DefaultLogLevel || def.Logging.Format != DefaultLogFormat {
		t.Fatalf("unexpected logging defaults: %+v", def.Logging)
	}
	if def.Observability.AdminAddr != "" ||
		def.Observability.FlightRecorderEnabled ||
		def.Observability.FlightRecorderMinAge != DefaultFlightRecorderMinAge ||
		def.Observability.FlightRecorderMaxBytes != DefaultFlightRecorderMaxBytes {
		t.Fatalf("unexpected observability defaults: %+v", def.Observability)
	}

	dir := t.TempDir()
	yamlPath := writeYAML(t, dir, "bowl.yaml", `
logging:
  level: "WARN"
  format: "TEXT"
observability:
  admin_addr: "127.0.0.1:9090"
  flight_recorder_enabled: true
  flight_recorder_min_age: "20s"
  flight_recorder_max_bytes: 20971520
`)

	resYAML, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	})
	if err != nil {
		t.Fatalf("Load YAML: %v", err)
	}
	if resYAML.Config.Logging.Level != "warn" || resYAML.Config.Logging.Format != "text" {
		t.Fatalf("unexpected YAML logging config: %+v", resYAML.Config.Logging)
	}
	if resYAML.Config.Observability.AdminAddr != "127.0.0.1:9090" ||
		!resYAML.Config.Observability.FlightRecorderEnabled ||
		resYAML.Config.Observability.FlightRecorderMinAge != 20*time.Second ||
		resYAML.Config.Observability.FlightRecorderMaxBytes != 20971520 {
		t.Fatalf("unexpected YAML observability config: %+v", resYAML.Config.Observability)
	}

	resEnvCanonical, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_LOGGING_LEVEL":                           "debug",
			"BOWL_LOGGING_FORMAT":                          "json",
			"BOWL_OBSERVABILITY_ADMIN_ADDR":                "unix:///tmp/obs-admin.sock",
			"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED":   "false",
			"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MIN_AGE":   "30s",
			"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MAX_BYTES": "4194304",
		}),
	})
	if err != nil {
		t.Fatalf("Load canonical env: %v", err)
	}
	if resEnvCanonical.Config.Logging.Level != "debug" || resEnvCanonical.Config.Logging.Format != "json" {
		t.Fatalf("unexpected canonical env logging: %+v", resEnvCanonical.Config.Logging)
	}
	if resEnvCanonical.Config.Observability.AdminAddr != "unix:///tmp/obs-admin.sock" ||
		resEnvCanonical.Config.Observability.FlightRecorderEnabled ||
		resEnvCanonical.Config.Observability.FlightRecorderMinAge != 30*time.Second ||
		resEnvCanonical.Config.Observability.FlightRecorderMaxBytes != 4194304 {
		t.Fatalf("unexpected canonical env observability: %+v", resEnvCanonical.Config.Observability)
	}

	resEnvShort, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_LOG_LEVEL":                "error",
			"BOWL_LOGGING_LEVEL":            "debug",
			"BOWL_LOG_FORMAT":               "json",
			"BOWL_LOGGING_FORMAT":           "text",
			"BOWL_ADMIN_ADDR":               "127.0.0.1:9191",
			"BOWL_OBSERVABILITY_ADMIN_ADDR": "127.0.0.1:9292",
		}),
	})
	if err != nil {
		t.Fatalf("Load short env aliases: %v", err)
	}
	if resEnvShort.Config.Logging.Level != "error" ||
		resEnvShort.Config.Logging.Format != "json" ||
		resEnvShort.Config.Observability.AdminAddr != "127.0.0.1:9191" {
		t.Fatalf("expected short env aliases to take priority: log=%+v obs=%+v", resEnvShort.Config.Logging, resEnvShort.Config.Observability)
	}

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	var (
		logLevel   string
		logFormat  string
		adminAddr  string
		frEnabled  bool
		frMinAge   time.Duration
		frMaxBytes int64
	)
	fs.StringVar(&logLevel, "log-level", DefaultLogLevel, "")
	fs.StringVar(&logFormat, "log-format", DefaultLogFormat, "")
	fs.StringVar(&adminAddr, "observability-admin-addr", "", "")
	fs.BoolVar(&frEnabled, "observability-flight-recorder-enabled", false, "")
	fs.DurationVar(&frMinAge, "observability-flight-recorder-min-age", DefaultFlightRecorderMinAge, "")
	fs.Int64Var(&frMaxBytes, "observability-flight-recorder-max-bytes", DefaultFlightRecorderMaxBytes, "")
	if err := fs.Parse([]string{
		"--log-level", "info",
		"--observability-admin-addr", "127.0.0.1:9999",
		"--observability-flight-recorder-enabled=true",
	}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}

	resFlag, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_LOG_LEVEL":  "error",
			"BOWL_LOG_FORMAT": "json",
			"BOWL_ADMIN_ADDR": "127.0.0.1:9191",
			"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED": "false",
		}),
		FlagValues: NewStdlibFlagValues(fs, map[string]string{
			"log-level":                               "logging.level",
			"log-format":                              "logging.format",
			"observability-admin-addr":                "observability.admin_addr",
			"observability-flight-recorder-enabled":   "observability.flight_recorder_enabled",
			"observability-flight-recorder-min-age":   "observability.flight_recorder_min_age",
			"observability-flight-recorder-max-bytes": "observability.flight_recorder_max_bytes",
		}),
	})
	if err != nil {
		t.Fatalf("Load flag>env>yaml: %v", err)
	}
	if resFlag.Config.Logging.Level != "info" ||
		resFlag.Config.Logging.Format != "json" ||
		resFlag.Config.Observability.AdminAddr != "127.0.0.1:9999" ||
		!resFlag.Config.Observability.FlightRecorderEnabled {
		t.Fatalf("unexpected flag>env>yaml precedence: log=%+v obs=%+v", resFlag.Config.Logging, resFlag.Config.Observability)
	}

	invalidEnvCases := []map[string]string{
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED": "notabool"},
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MIN_AGE": "10zz"},
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MAX_BYTES": "notanint"},
	}
	for _, envCase := range invalidEnvCases {
		if _, err := Load(LoadOptions{LookupEnv: mapLookup(envCase)}); err == nil {
			t.Fatalf("expected error for invalid env %v", envCase)
		}
	}
}

func TestVolumePendingDeleteGraceConfig(t *testing.T) {
	dir := t.TempDir()
	yamlPath := writeYAML(t, dir, "bowl.yaml", `
volume:
  pending_delete_grace: "45s"
`)

	resYAML, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	})
	if err != nil {
		t.Fatalf("Load YAML: %v", err)
	}
	if resYAML.Config.Volume.PendingDeleteGrace != 45*time.Second {
		t.Fatalf("unexpected YAML volume grace config: %+v", resYAML.Config.Volume)
	}

	resEnvDisable, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_VOLUME_PENDING_DELETE_GRACE": "0s",
		}),
	})
	if err != nil {
		t.Fatalf("Load env override: %v", err)
	}
	if resEnvDisable.Config.Volume.PendingDeleteGrace != 0 {
		t.Fatalf("unexpected env volume grace config: %+v", resEnvDisable.Config.Volume)
	}

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	var grace time.Duration
	fs.DurationVar(&grace, "volume-pending-delete-grace", DefaultVolumePendingDeleteGrace, "")
	if err := fs.Parse([]string{"--volume-pending-delete-grace", "1m"}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}

	resFlag, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_VOLUME_PENDING_DELETE_GRACE": "0s",
		}),
		FlagValues: NewStdlibFlagValues(fs, map[string]string{
			"volume-pending-delete-grace": "volume.pending_delete_grace",
		}),
	})
	if err != nil {
		t.Fatalf("Load flag override: %v", err)
	}
	if resFlag.Config.Volume.PendingDeleteGrace != time.Minute {
		t.Fatalf("unexpected flag volume grace config: %+v", resFlag.Config.Volume)
	}

	if _, err := Load(LoadOptions{LookupEnv: mapLookup(map[string]string{"BOWL_VOLUME_PENDING_DELETE_GRACE": "bad"})}); err == nil {
		t.Fatalf("expected error for invalid BOWL_VOLUME_PENDING_DELETE_GRACE")
	}
}
