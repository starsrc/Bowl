package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/volume"
)

func StartServers(cfg Config, handler http.Handler) (*ServerGroup, error) {
	return startServers(cfg, handler, nil, nil)
}

func runMain(args []string, lookupEnv func(string) (string, bool), stdout, stderr io.Writer, runFn func(context.Context, Config) error) int {
	return runMainWithSearchPaths(args, lookupEnv, nil, stdout, stderr, runFn)
}

func parseConfig(args []string, lookupEnv func(string) (string, bool)) (Config, error) {
	return parseConfigWithOptions(args, lookupEnv, parseOptions{usageOut: io.Discard})
}

func parseConfigWithSearchPaths(args []string, lookupEnv func(string) (string, bool), searchPaths []string) (Config, error) {
	return parseConfigWithOptions(args, lookupEnv, parseOptions{
		searchPaths: searchPaths,
		usageOut:    io.Discard,
	})
}

func TestParseConfigEnvAndFlagPrecedence(t *testing.T) {
	env := map[string]string{
		"BOWL_DATABASE_URL": "postgres://env/db",
		"BOWL_DATA_DIR":     "/var/lib/bowl",
		"BOWL_UNIX_SOCKET":  "/tmp/env.sock",
		"BOWL_LISTEN_ADDR":  "127.0.0.1:9090",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfg, err := parseConfig(nil, lookup)
	if err != nil {
		t.Fatalf("parseConfig from env: %v", err)
	}
	if cfg.Database.URL != "postgres://env/db" ||
		cfg.DataDir != "/var/lib/bowl" ||
		cfg.UnixSocket != "/tmp/env.sock" ||
		cfg.ListenAddr != "127.0.0.1:9090" {
		t.Fatalf("unexpected config from env: %+v", cfg)
	}
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("validateConfig: %v", err)
	}

	cfgOverride, err := parseConfig([]string{
		"--database-url", "postgres://flag/db",
		"--unix-socket", "",
	}, lookup)
	if err != nil {
		t.Fatalf("parseConfig override: %v", err)
	}
	if cfgOverride.Database.URL != "postgres://flag/db" || cfgOverride.UnixSocket != "" {
		t.Fatalf("unexpected override config: %+v", cfgOverride)
	}
	if err := validateConfig(cfgOverride); err != nil {
		t.Fatalf("validateConfig override: %v", err)
	}
}

func TestParseConfigDefaultsAndValidationErrors(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }

	cfg, err := parseConfig(nil, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig defaults: %v", err)
	}
	if cfg.DataDir != "./data" || cfg.UnixSocket != client.DefaultSocketPath {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if err := validateConfig(cfg); err == nil {
		t.Fatalf("expected error when database-url missing")
	}

	invalidCases := [][]string{
		{"--objectstore-max-object-size", "1024"},
		{"--server-shutdown-timeout", "-1s"},
		{"--volume-pending-delete-grace", "-1s"},
	}
	for _, args := range invalidCases {
		if _, err := parseConfig(args, emptyEnv); err == nil {
			t.Fatalf("expected error for args %v", args)
		}
	}

	cfgNoListeners, err := parseConfig([]string{"--database-url", "postgres://x", "--unix-socket", ""}, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig no listeners: %v", err)
	}
	if err := validateConfig(cfgNoListeners); err == nil {
		t.Fatalf("expected error when neither unix-socket nor listen-addr is set")
	}
}

func TestParseConfigYAMLSearchPathsAndFourTierPrecedence(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	dir3 := t.TempDir()
	emptyEnv := func(string) (string, bool) { return "", false }

	writeYAML := func(dir, name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		return p
	}

	p1 := writeYAML(dir1, "bowl.yaml", `
data_dir: "/dir1/data"
unix_socket: "/dir1/bowld.sock"
listen_addr: "127.0.0.1:7101"
database:
  url: "postgres://dir1/db"
server:
  shutdown_timeout: "22s"
  read_header_timeout: "7s"
  idle_timeout: "45s"
objectstore:
  max_object_size: 8388608
volume:
  block_data_dir: "/dir1/blocks"
  max_cached_images: 32
  default_max_bytes: 1073741824
`)
	p2 := writeYAML(dir2, "bowl.yaml", "data_dir: \"/dir2/data\"\ndatabase:\n  url: \"postgres://dir2/db\"\n")
	writeYAML(dir3, "bowl.yaml", "data_dir: \"/dir3/data\"\ndatabase:\n  url: \"postgres://dir3/db\"\n")

	searchPaths := []string{dir1, dir2, dir3}

	cfg1, err := parseConfigWithSearchPaths(nil, emptyEnv, searchPaths)
	if err != nil {
		t.Fatalf("parseConfigWithSearchPaths(dir1): %v", err)
	}
	if cfg1.DataDir != "/dir1/data" ||
		cfg1.UnixSocket != "/dir1/bowld.sock" ||
		cfg1.Server.ShutdownTimeout != 22*time.Second ||
		cfg1.Server.ReadHeaderTimeout != 7*time.Second ||
		cfg1.Server.IdleTimeout != 45*time.Second ||
		cfg1.ObjectStore.MaxObjectSize != 8388608 ||
		cfg1.EffectiveVolumeBlockDataDir() != "/dir1/blocks" ||
		cfg1.Volume.MaxCachedImages != 32 ||
		cfg1.Volume.DefaultMaxBytes != 1073741824 {
		t.Fatalf("unexpected YAML config: %+v", cfg1)
	}

	env := map[string]string{
		"BOWL_UNIX_SOCKET":              "",
		"BOWL_SERVER_IDLE_TIMEOUT":      "75s",
		"BOWL_VOLUME_MAX_CACHED_IMAGES": "24",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfgEnv, err := parseConfigWithSearchPaths(nil, lookup, searchPaths)
	if err != nil {
		t.Fatalf("parseConfigWithSearchPaths env>yaml: %v", err)
	}
	if cfgEnv.UnixSocket != "" {
		t.Fatalf("expected BOWL_UNIX_SOCKET=\"\" to clear YAML unix_socket, got %q", cfgEnv.UnixSocket)
	}
	if cfgEnv.Server.IdleTimeout != 75*time.Second ||
		cfgEnv.Volume.MaxCachedImages != 24 ||
		cfgEnv.DataDir != "/dir1/data" {
		t.Fatalf("unexpected env>yaml config: %+v", cfgEnv)
	}

	cfgFlag, err := parseConfigWithSearchPaths([]string{
		"--unix-socket", "",
		"--server-idle-timeout", "33s",
		"--volume-max-cached-images", "8",
	}, func(k string) (string, bool) {
		if k == "BOWL_UNIX_SOCKET" {
			return "/env/override.sock", true
		}
		return lookup(k)
	}, searchPaths)
	if err != nil {
		t.Fatalf("parseConfigWithSearchPaths flag>env>yaml: %v", err)
	}
	if cfgFlag.UnixSocket != "" ||
		cfgFlag.Server.IdleTimeout != 33*time.Second ||
		cfgFlag.Volume.MaxCachedImages != 8 ||
		cfgFlag.DataDir != "/dir1/data" {
		t.Fatalf("unexpected flag>env>yaml config: %+v", cfgFlag)
	}

	cfgDisabled, err := parseConfigWithSearchPaths([]string{"--config", ""}, func(k string) (string, bool) {
		if k == "BOWL_CONFIG" {
			return p1, true
		}
		return "", false
	}, searchPaths)
	if err != nil {
		t.Fatalf("parseConfigWithSearchPaths(--config \"\"): %v", err)
	}
	if cfgDisabled.DataDir != config.DefaultDataDir || cfgDisabled.Database.URL != "" {
		t.Fatalf("expected --config \"\" to disable config loading, got %+v", cfgDisabled)
	}

	if err := os.Remove(p1); err != nil {
		t.Fatalf("remove p1: %v", err)
	}
	cfg2, err := parseConfigWithSearchPaths(nil, emptyEnv, searchPaths)
	if err != nil || cfg2.DataDir != "/dir2/data" {
		t.Fatalf("expected dir2 fallback: cfg=%+v err=%v", cfg2, err)
	}

	if err := os.Remove(p2); err != nil {
		t.Fatalf("remove p2: %v", err)
	}
	cfg3, err := parseConfigWithSearchPaths(nil, emptyEnv, searchPaths)
	if err != nil || cfg3.DataDir != "/dir3/data" {
		t.Fatalf("expected dir3 fallback: cfg=%+v err=%v", cfg3, err)
	}

	unknownYAML := writeYAML(t.TempDir(), "bad.yaml", "unknown_field: 123\n")
	if _, err := parseConfig([]string{"--config", unknownYAML}, emptyEnv); err == nil {
		t.Fatalf("expected error for unknown YAML key")
	}

	if _, err := parseConfig([]string{"--config", filepath.Join(t.TempDir(), "missing.yaml")}, emptyEnv); err == nil {
		t.Fatalf("expected error for missing explicit --config file")
	}
}

func TestRunMainWithSearchPaths(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "bowl.yaml")
	if err := os.WriteFile(yamlPath, []byte("database:\n  url: \"postgres://yaml/db\"\nlisten_addr: \"127.0.0.1:0\"\n"), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	var gotCfg Config
	var stdout, stderr bytes.Buffer
	code := runMainWithSearchPaths(nil, func(string) (string, bool) { return "", false }, []string{dir}, &stdout, &stderr, func(_ context.Context, cfg Config) error {
		gotCfg = cfg
		return nil
	})
	if code != 0 {
		t.Fatalf("runMainWithSearchPaths = %d, stderr=%q", code, stderr.String())
	}
	if gotCfg.Database.URL != "postgres://yaml/db" || gotCfg.ListenAddr != "127.0.0.1:0" {
		t.Fatalf("unexpected runMainWithSearchPaths config: %+v", gotCfg)
	}
}

func TestStartServersUDSTCPAndGracefulShutdown(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "bowld-srv-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	sockPath := filepath.Join(tmpDir, "bowld.sock")

	svc, err := control.New(control.Options{})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	cfg := Config{
		UnixSocket: sockPath,
		ListenAddr: "127.0.0.1:0",
		Server: config.ServerConfig{
			ShutdownTimeout:   7 * time.Second,
			ReadHeaderTimeout: 3 * time.Second,
			IdleTimeout:       12 * time.Second,
		},
	}
	sg, err := StartServers(cfg, control.NewHTTPHandler(svc))
	if err != nil {
		t.Fatalf("StartServers: %v", err)
	}
	if sg.controlServer.ReadHeaderTimeout != 3*time.Second || sg.controlServer.IdleTimeout != 12*time.Second || sg.shutdownTimeout != 7*time.Second {
		t.Fatalf("server timeouts not wired: readHeader=%s idle=%s shutdown=%s", sg.controlServer.ReadHeaderTimeout, sg.controlServer.IdleTimeout, sg.shutdownTimeout)
	}

	fi, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatalf("Lstat unix socket: %v", err)
	}
	if fi.Mode()&os.ModeSocket == 0 {
		t.Fatalf("expected socket mode, got %v", fi.Mode())
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("socket perm = %o, want 0600", fi.Mode().Perm())
	}

	udsCli, err := client.New(client.Options{SocketPath: sockPath})
	if err != nil {
		t.Fatalf("client.New UDS: %v", err)
	}
	tcpCli, err := client.New(client.Options{BaseURL: "http://" + sg.TCPAddr()})
	if err != nil {
		t.Fatalf("client.New TCP: %v", err)
	}

	ctx := context.Background()
	hUDS, err := udsCli.Health(ctx)
	if err != nil || hUDS.Status != "ok" {
		t.Fatalf("UDS Health: %+v err=%v", hUDS, err)
	}
	hTCP, err := tcpCli.Health(ctx)
	if err != nil || hTCP.Status != "ok" {
		t.Fatalf("TCP Health: %+v err=%v", hTCP, err)
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := sg.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	if _, err := os.Lstat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("expected unix socket removed on shutdown, stat err=%v", err)
	}

	regularFile := filepath.Join(tmpDir, "not-a-socket")
	if err := os.WriteFile(regularFile, []byte("keep"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := StartServers(Config{UnixSocket: regularFile}, http.NewServeMux()); err == nil {
		t.Fatalf("expected error refusing to overwrite non-socket file")
	}
}

func TestHelpFlagOutputsUsageAndExitsZero(t *testing.T) {
	secretEnv := func(k string) (string, bool) {
		if k == "BOWL_DATABASE_URL" {
			return "postgres://secret-user:secret-pass@db/bowl", true
		}
		return "", false
	}
	noopRun := func(context.Context, Config) error {
		t.Fatalf("Run should not be called on help or flag error")
		return nil
	}

	for _, helpArg := range []string{"-h", "--help"} {
		t.Run(helpArg, func(t *testing.T) {
			var stdout bytes.Buffer
			var stderr bytes.Buffer
			code := runMain([]string{helpArg}, secretEnv, &stdout, &stderr, noopRun)
			if code != 0 {
				t.Fatalf("runMain(%q) = %d, want 0 (stderr=%q)", helpArg, code, stderr.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("expected empty stderr for %s, got %q", helpArg, stderr.String())
			}
			out := stdout.String()
			if !strings.Contains(out, "Usage of bowld:") || !strings.Contains(out, "-database-url") || !strings.Contains(out, "-config") {
				t.Fatalf("expected usage text on stdout for %s, got %q", helpArg, out)
			}
			if strings.Contains(out, "secret-pass") {
				t.Fatalf("help output leaked environment secrets: %q", out)
			}
		})
	}

	if _, err := parseConfig([]string{"-h"}, secretEnv); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("parseConfig(-h) = %v, want flag.ErrHelp", err)
	}

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runMain([]string{"--no-such-flag"}, secretEnv, &stdout, &stderr, noopRun)
	if code != 2 {
		t.Fatalf("runMain(--no-such-flag) = %d, want 2", code)
	}
	if stdout.Len() != 0 || !strings.Contains(stderr.String(), "no-such-flag") {
		t.Fatalf("unexpected invalid flag output: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}

func TestParseConfigVolumeBlockDirectIO(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }

	cfgDefault, err := parseConfig(nil, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig default: %v", err)
	}
	if cfgDefault.Volume.BlockDirectIO {
		t.Fatalf("expected default volume.block_direct_io=false")
	}

	cfgEnv, err := parseConfig(nil, func(k string) (string, bool) {
		if k == "BOWL_VOLUME_BLOCK_DIRECT_IO" {
			return "true", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("parseConfig env: %v", err)
	}
	if !cfgEnv.Volume.BlockDirectIO {
		t.Fatalf("expected BOWL_VOLUME_BLOCK_DIRECT_IO=true to enable BlockDirectIO")
	}

	cfgFlagFalse, err := parseConfig([]string{"--volume-block-direct-io=false"}, func(k string) (string, bool) {
		if k == "BOWL_VOLUME_BLOCK_DIRECT_IO" {
			return "true", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("parseConfig flag=false: %v", err)
	}
	if cfgFlagFalse.Volume.BlockDirectIO {
		t.Fatalf("expected --volume-block-direct-io=false to override env")
	}

	cfgFlagTrue, err := parseConfig([]string{"--volume-block-direct-io"}, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig flag=true: %v", err)
	}
	if !cfgFlagTrue.Volume.BlockDirectIO {
		t.Fatalf("expected --volume-block-direct-io to enable BlockDirectIO")
	}
}

func TestParseConfigVolumePendingDeleteGrace(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }

	cfgDefault, err := parseConfig(nil, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig default: %v", err)
	}
	if cfgDefault.Volume.PendingDeleteGrace != config.DefaultVolumePendingDeleteGrace {
		t.Fatalf("unexpected volume grace default: %+v", cfgDefault.Volume)
	}

	env := map[string]string{
		"BOWL_VOLUME_PENDING_DELETE_GRACE": "45s",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
	cfgEnv, err := parseConfig(nil, lookup)
	if err != nil {
		t.Fatalf("parseConfig env: %v", err)
	}
	if cfgEnv.Volume.PendingDeleteGrace != 45*time.Second {
		t.Fatalf("unexpected volume grace env config: %+v", cfgEnv.Volume)
	}

	cfgFlag, err := parseConfig([]string{
		"--volume-pending-delete-grace", "0s",
	}, lookup)
	if err != nil {
		t.Fatalf("parseConfig flags: %v", err)
	}
	if cfgFlag.Volume.PendingDeleteGrace != 0 {
		t.Fatalf("unexpected volume grace flag config: %+v", cfgFlag.Volume)
	}
}

func TestVolumeMetricsExported(t *testing.T) {
	tw := obs.NewTextWriter()
	writeVolumeMetrics(tw, &volume.Store{})
	volMetrics := string(tw.Bytes())
	for _, want := range []string{
		`bowl_volume_replay_total{mode="incremental"} 0`,
		`bowl_volume_replay_total{mode="full_fallback"} 0`,
		`bowl_volume_replay_total{mode="no_changes"} 0`,
	} {
		if !strings.Contains(volMetrics, want) {
			t.Fatalf("expected %q in volume metrics output:\n%s", want, volMetrics)
		}
	}
}

func TestParseConfigLoggingAndObservabilityValidation(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }

	cfg, err := parseConfig([]string{
		"--log-level", "debug",
		"--log-format", "text",
		"--observability-admin-addr", "127.0.0.1:9090",
		"--observability-slow-block-threshold", "50ms",
		"--observability-flight-recorder-enabled",
		"--observability-flight-recorder-min-age", "15s",
		"--observability-flight-recorder-max-bytes", "8388608",
	}, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig observability flags: %v", err)
	}
	if cfg.Logging.Level != "debug" ||
		cfg.Logging.Format != "text" ||
		cfg.Observability.AdminAddr != "127.0.0.1:9090" ||
		cfg.Observability.SlowBlockThreshold != 50*time.Millisecond ||
		!cfg.Observability.FlightRecorderEnabled ||
		cfg.Observability.FlightRecorderMinAge != 15*time.Second ||
		cfg.Observability.FlightRecorderMaxBytes != 8388608 {
		t.Fatalf("unexpected observability config: log=%+v obs=%+v", cfg.Logging, cfg.Observability)
	}

	invalidCases := [][]string{
		{"--log-level", "verbose"},
		{"--log-format", "xml"},
		{"--observability-slow-block-threshold", "-1ms"},
		{"--observability-flight-recorder-min-age", "-1s"},
		{"--observability-flight-recorder-max-bytes", "-1"},
	}
	for _, args := range invalidCases {
		if _, err := parseConfig(args, emptyEnv); err == nil {
			t.Fatalf("expected validation error for args %v", args)
		}
	}
}

func TestAdminServerTCPEndpointsAndIsolation(t *testing.T) {
	ctx := context.Background()
	logger := obs.DiscardLogger()

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}

	svc, err := control.New(control.Options{
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	fr := obs.NewFlightRecorder(obs.FlightRecorderOptions{
		MinAge:   time.Second,
		MaxBytes: 1 << 20,
		Cooldown: -1,
	})
	if err := fr.Start(); err != nil {
		t.Fatalf("FlightRecorder.Start: %v", err)
	}
	t.Cleanup(fr.Stop)

	reg := buildObsRegistry(metricsSources{
		service:  svc,
		objStore: objStore,
	})
	adminHandler := newAdminHandler(reg, fr)

	cfg := Config{
		ListenAddr: "127.0.0.1:0",
		Observability: config.ObservabilityConfig{
			AdminAddr: "127.0.0.1:0",
		},
	}
	sg, err := startServers(cfg, control.NewHTTPHandler(svc), adminHandler, logger)
	if err != nil {
		t.Fatalf("startServers: %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sg.Shutdown(shutdownCtx)
	})

	if sg.AdminAddr() == "" {
		t.Fatalf("expected non-empty AdminAddr")
	}

	httpCli := &http.Client{Timeout: 5 * time.Second}

	resp, err := httpCli.Get("http://" + sg.TCPAddr() + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/health status = %d, want 200", resp.StatusCode)
	}

	metricsResp, err := httpCli.Get("http://" + sg.AdminAddr() + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", metricsResp.StatusCode)
	}
	if ct := metricsResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Fatalf("unexpected /metrics Content-Type: %q", ct)
	}
	bodyStr := string(metricsBody)
	for _, want := range []string{
		"bowl_go_goroutines",
		"bowl_http_requests_total",
		"bowl_http_request_duration_seconds",
		"bowl_objectstore_ops_total",
	} {
		if !strings.Contains(bodyStr, want) {
			t.Fatalf("expected %q in /metrics output:\n%s", want, bodyStr)
		}
	}

	pprofResp, err := httpCli.Get("http://" + sg.AdminAddr() + "/debug/pprof/")
	if err != nil {
		t.Fatalf("GET /debug/pprof/: %v", err)
	}
	pprofBody, _ := io.ReadAll(pprofResp.Body)
	_ = pprofResp.Body.Close()
	if pprofResp.StatusCode != http.StatusOK || !strings.Contains(string(pprofBody), "goroutine") {
		t.Fatalf("unexpected /debug/pprof/ response: status=%d body=%q", pprofResp.StatusCode, string(pprofBody))
	}

	frGetResp, err := httpCli.Get("http://" + sg.AdminAddr() + "/debug/flight-recorder")
	if err != nil {
		t.Fatalf("GET /debug/flight-recorder: %v", err)
	}
	_ = frGetResp.Body.Close()
	if frGetResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /debug/flight-recorder status = %d, want 405", frGetResp.StatusCode)
	}

	frResp, err := httpCli.Post("http://"+sg.AdminAddr()+"/debug/flight-recorder", "", nil)
	if err != nil {
		t.Fatalf("POST /debug/flight-recorder: %v", err)
	}
	frBytes, _ := io.ReadAll(frResp.Body)
	_ = frResp.Body.Close()
	if frResp.StatusCode != http.StatusOK || len(frBytes) == 0 {
		t.Fatalf("POST /debug/flight-recorder status=%d bytes=%d", frResp.StatusCode, len(frBytes))
	}

	for _, endpoint := range []string{"/metrics", "/debug/pprof/", "/debug/flight-recorder"} {
		ctrlResp, err := httpCli.Get("http://" + sg.TCPAddr() + endpoint)
		if err != nil {
			t.Fatalf("control GET %s: %v", endpoint, err)
		}
		_ = ctrlResp.Body.Close()
		if ctrlResp.StatusCode == http.StatusOK {
			t.Fatalf("control server must not expose %s (got 200)", endpoint)
		}
	}

	disabledAdmin := newAdminHandler(reg, nil)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/debug/flight-recorder", nil)
	disabledAdmin.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("disabled flight-recorder status = %d, want 503", rec.Code)
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := sg.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestAdminServerUnixSocketAndCleanup(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "bowld-admin-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	adminSock := filepath.Join(tmpDir, "admin.sock")
	reg := buildObsRegistry(metricsSources{})
	adminHandler := newAdminHandler(reg, nil)

	cfg := Config{
		ListenAddr: "127.0.0.1:0",
		Observability: config.ObservabilityConfig{
			AdminAddr: "unix://" + adminSock,
		},
	}
	sg, err := startServers(cfg, http.NewServeMux(), adminHandler, obs.DiscardLogger())
	if err != nil {
		t.Fatalf("startServers unix admin: %v", err)
	}

	if sg.AdminAddr() != adminSock {
		t.Fatalf("AdminAddr() = %q, want %q", sg.AdminAddr(), adminSock)
	}
	fi, err := os.Lstat(adminSock)
	if err != nil {
		t.Fatalf("Lstat admin unix socket: %v", err)
	}
	if fi.Mode()&os.ModeSocket == 0 || fi.Mode().Perm() != 0o600 {
		t.Fatalf("unexpected admin socket mode: %v", fi.Mode())
	}

	unixClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", adminSock)
			},
		},
	}

	resp, err := unixClient.Get("http://admin/metrics")
	if err != nil {
		t.Fatalf("GET unix /metrics: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "bowl_go_goroutines") {
		t.Fatalf("unexpected unix /metrics: status=%d body=%q", resp.StatusCode, string(body))
	}

	pprofResp, err := unixClient.Get("http://admin/debug/pprof/")
	if err != nil {
		t.Fatalf("GET unix /debug/pprof/: %v", err)
	}
	_ = pprofResp.Body.Close()
	if pprofResp.StatusCode != http.StatusOK {
		t.Fatalf("GET unix /debug/pprof/ status = %d, want 200", pprofResp.StatusCode)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sg.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if _, err := os.Lstat(adminSock); !os.IsNotExist(err) {
		t.Fatalf("expected admin unix socket removed on shutdown, err=%v", err)
	}
}

func TestRunMainVersionFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	called := false
	code := runMain([]string{"--version"}, func(string) (string, bool) { return "", false }, &stdout, &stderr, func(context.Context, Config) error {
		called = true
		return nil
	})
	if code != 0 {
		t.Fatalf("expected exit 0 for --version, got %d (stderr=%q)", code, stderr.String())
	}
	if called {
		t.Fatalf("expected runFn not to be called for --version")
	}
	if !strings.HasPrefix(stdout.String(), "bowld ") {
		t.Fatalf("unexpected --version stdout: %q", stdout.String())
	}
}
