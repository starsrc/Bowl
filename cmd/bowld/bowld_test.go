package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/pkg/obs"
)

func TestRunMainConfigPrecedence(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "bowl.yaml")
	if err := os.WriteFile(yamlPath, []byte(`
data_dir: "/yaml/data"
unix_socket: "/yaml/bowld.sock"
database:
  url: "postgres://yaml/db"
server:
  idle_timeout: "45s"
`), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	env := map[string]string{
		"BOWL_SERVER_IDLE_TIMEOUT": "75s",
		"BOWL_LISTEN_ADDR":         "127.0.0.1:9090",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	var gotCfg config.Config
	var stdout, stderr bytes.Buffer
	code := runMain([]string{"--database-url", "postgres://flag/db"}, lookup, []string{dir}, &stdout, &stderr, func(_ context.Context, cfg config.Config) error {
		gotCfg = cfg
		return nil
	})
	if code != 0 {
		t.Fatalf("runMain = %d, stderr=%q", code, stderr.String())
	}
	if gotCfg.DataDir != "/yaml/data" ||
		gotCfg.UnixSocket != "/yaml/bowld.sock" ||
		gotCfg.ListenAddr != "127.0.0.1:9090" ||
		gotCfg.Server.IdleTimeout != 75*time.Second ||
		gotCfg.Database.URL != "postgres://flag/db" ||
		gotCfg.ObjectStore.DataDir != filepath.Join("/yaml/data", "objects") ||
		gotCfg.Layer.CacheDir != filepath.Join("/yaml/data", "layers") ||
		gotCfg.Sandbox.StateDir != filepath.Join("/yaml/data", "sandboxes") {
		t.Fatalf("unexpected config: %+v", gotCfg)
	}

	var disabledCfg config.Config
	code = runMain([]string{"--config", "", "--database-url", "postgres://flag/db"}, lookup, []string{dir}, &stdout, &stderr, func(_ context.Context, cfg config.Config) error {
		disabledCfg = cfg
		return nil
	})
	if code != 0 || disabledCfg.DataDir != config.DefaultDataDir {
		t.Fatalf("disable file: code=%d cfg=%+v stderr=%q", code, disabledCfg, stderr.String())
	}

	var sbCfg config.Config
	code = runMain([]string{
		"--config", "",
		"--database-url", "postgres://flag/db",
		"--sandbox-firecracker-bin", "/usr/bin/fc",
		"--sandbox-kernel-image-path", "/boot/vmlinux",
		"--sandbox-default-vcpu", "4",
		"--sandbox-default-memory-mb", "1024",
		"--sandbox-default-idle-timeout", "10m",
		"--sandbox-max-ttl", "2h",
		"--sandbox-build-timeout", "15m",
		"--sandbox-ssh-listen-addr", "127.0.0.1:2222",
	}, lookup, nil, &stdout, &stderr, func(_ context.Context, cfg config.Config) error {
		sbCfg = cfg
		return nil
	})
	if code != 0 ||
		sbCfg.Sandbox.FirecrackerBin != "/usr/bin/fc" ||
		sbCfg.Sandbox.KernelImagePath != "/boot/vmlinux" ||
		sbCfg.Sandbox.DefaultVCPU != 4 ||
		sbCfg.Sandbox.DefaultMemoryMB != 1024 ||
		sbCfg.Sandbox.DefaultIdleTimeout != 10*time.Minute ||
		sbCfg.Sandbox.MaxTTL != 2*time.Hour ||
		sbCfg.Sandbox.BuildTimeout != 15*time.Minute ||
		sbCfg.Sandbox.SSH.ListenAddr != "127.0.0.1:2222" ||
		sbCfg.Sandbox.SSH.HostKeyPath != filepath.Join(config.DefaultDataDir, "ssh_host_ed25519_key") {
		t.Fatalf("sandbox flags: code=%d cfg=%+v stderr=%q", code, sbCfg.Sandbox, stderr.String())
	}
}

func TestRunMainDirOverrides(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "bowl.yaml")
	if err := os.WriteFile(yamlPath, []byte(`
data_dir: "/yaml/data"
database:
  url: "postgres://yaml/db"
objectstore:
  data_dir: "/yaml/objects"
layer:
  cache_dir: "/yaml/layers"
sandbox:
  state_dir: "/yaml/sandboxes"
`), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	env := map[string]string{"BOWL_OBJECTSTORE_DATA_DIR": "/env/objects"}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }

	var got config.Config
	var stdout, stderr bytes.Buffer
	code := runMain([]string{"--sandbox-state-dir", "/flag/sandboxes"}, lookup, []string{dir}, &stdout, &stderr, func(_ context.Context, cfg config.Config) error {
		got = cfg
		return nil
	})
	if code != 0 ||
		got.ObjectStore.DataDir != "/env/objects" ||
		got.Layer.CacheDir != "/yaml/layers" ||
		got.Sandbox.StateDir != "/flag/sandboxes" {
		t.Fatalf("override precedence: code=%d cfg=%+v stderr=%q", code, got, stderr.String())
	}

	code = runMain([]string{
		"--config", "",
		"--data-dir", "",
		"--database-url", "postgres://flag/db",
		"--objectstore-data-dir", "/flag/objects",
		"--layer-cache-dir", "/flag/layers",
		"--sandbox-state-dir", "/flag/sandboxes",
	}, lookup, nil, &stdout, &stderr, func(_ context.Context, cfg config.Config) error {
		got = cfg
		return nil
	})
	if code != 0 ||
		got.DataDir != "" ||
		got.ObjectStore.DataDir != "/flag/objects" ||
		got.Layer.CacheDir != "/flag/layers" ||
		got.Sandbox.StateDir != "/flag/sandboxes" {
		t.Fatalf("empty data-dir with all 3 dirs: code=%d cfg=%+v stderr=%q", code, got, stderr.String())
	}
}

func TestRunMainHelpAndVersion(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }
	noopRun := func(context.Context, config.Config) error {
		t.Fatalf("runFn should not be called")
		return nil
	}

	var stdout, stderr bytes.Buffer
	if code := runMain([]string{"--help"}, emptyEnv, nil, &stdout, &stderr, noopRun); code != 0 || stderr.Len() != 0 || !strings.Contains(stdout.String(), "Usage of bowld:") {
		t.Fatalf("--help: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := runMain([]string{"--version"}, emptyEnv, nil, &stdout, &stderr, noopRun); code != 0 || stderr.Len() != 0 || !strings.HasPrefix(stdout.String(), "bowld ") {
		t.Fatalf("--version: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
}

func TestRunMainConfigFailFast(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }
	noopRun := func(context.Context, config.Config) error {
		t.Fatalf("runFn should not be called")
		return nil
	}

	for _, args := range [][]string{
		nil,
		{"--database-url", "postgres://x", "--data-dir", ""},
		{"--database-url", "postgres://x", "--unix-socket", ""},
		{"--database-url", "postgres://x", "--server-shutdown-timeout", "0s"},
		{"--database-url", "postgres://x", "--sandbox-build-timeout", "0s"},
		{"--database-url", "postgres://x", "--sandbox-default-idle-timeout", "-1s"},
		{"--database-url", "postgres://x", "--observability-flight-recorder-enabled", "--observability-flight-recorder-max-bytes", "-1"},
	} {
		var stdout, stderr bytes.Buffer
		if code := runMain(args, emptyEnv, nil, &stdout, &stderr, noopRun); code != 2 || stderr.Len() == 0 {
			t.Fatalf("runMain(%v) = %d, stderr=%q, want 2", args, code, stderr.String())
		}
	}
}

func TestStartServersControlUDSAndTCP(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "bowld-srv-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	sockPath := filepath.Join(tmpDir, "bowld.sock")
	healthMux := http.NewServeMux()
	healthMux.HandleFunc("GET /v1/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	cfg := config.Default()
	cfg.UnixSocket = sockPath
	cfg.ListenAddr = "127.0.0.1:0"

	sg, err := startServers(cfg, healthMux, nil, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("startServers: %v", err)
	}

	fi, err := os.Lstat(sockPath)
	if err != nil || fi.Mode()&os.ModeSocket == 0 || fi.Mode().Perm() != 0o600 {
		t.Fatalf("unix socket stat: err=%v mode=%v", err, fi.Mode())
	}

	udsCli, err := client.New(client.Options{SocketPath: sockPath})
	if err != nil {
		t.Fatalf("client.New UDS: %v", err)
	}
	tcpCli, err := client.New(client.Options{BaseURL: "http://" + sg.tcpAddr})
	if err != nil {
		t.Fatalf("client.New TCP: %v", err)
	}

	ctx := context.Background()
	if h, err := udsCli.Health(ctx); err != nil || h.Status != "ok" {
		t.Fatalf("UDS Health: %+v err=%v", h, err)
	}
	if h, err := tcpCli.Health(ctx); err != nil || h.Status != "ok" {
		t.Fatalf("TCP Health: %+v err=%v", h, err)
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := sg.shutdown(shutdownCtx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if _, err := os.Lstat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("expected unix socket removed, err=%v", err)
	}
}

func TestStartServersAdminEndpoints(t *testing.T) {
	fr, err := obs.NewFlightRecorder(obs.FlightRecorderOptions{
		MinAge:   time.Second,
		MaxBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("NewFlightRecorder: %v", err)
	}
	if err := fr.Start(); err != nil {
		t.Fatalf("FlightRecorder.Start: %v", err)
	}
	t.Cleanup(fr.Stop)

	reg := obs.NewRegistry()
	reg.RegisterGoRuntimeMetrics()

	cfg := config.Default()
	cfg.UnixSocket = ""
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.Observability.AdminAddr = "127.0.0.1:0"

	sg, err := startServers(cfg, http.NewServeMux(), newAdminHandler(reg, fr), nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("startServers: %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sg.shutdown(shutdownCtx)
	})

	httpCli := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(httpCli.CloseIdleConnections)

	metricsResp, err := httpCli.Get("http://" + sg.adminAddr + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK || !strings.Contains(string(metricsBody), "bowl_go_goroutines") {
		t.Fatalf("GET /metrics: status=%d body=%q", metricsResp.StatusCode, string(metricsBody))
	}

	pprofResp, err := httpCli.Get("http://" + sg.adminAddr + "/debug/pprof/")
	if err != nil {
		t.Fatalf("GET /debug/pprof/: %v", err)
	}
	pprofBody, _ := io.ReadAll(pprofResp.Body)
	_ = pprofResp.Body.Close()
	if pprofResp.StatusCode != http.StatusOK || !strings.Contains(string(pprofBody), "goroutine") {
		t.Fatalf("GET /debug/pprof/: status=%d", pprofResp.StatusCode)
	}

	frResp, err := httpCli.Post("http://"+sg.adminAddr+"/debug/flight-recorder", "", nil)
	if err != nil {
		t.Fatalf("POST /debug/flight-recorder: %v", err)
	}
	frBytes, _ := io.ReadAll(frResp.Body)
	_ = frResp.Body.Close()
	if frResp.StatusCode != http.StatusOK || len(frBytes) == 0 {
		t.Fatalf("POST /debug/flight-recorder: status=%d bytes=%d", frResp.StatusCode, len(frBytes))
	}

	ctrlResp, err := httpCli.Get("http://" + sg.tcpAddr + "/metrics")
	if err != nil {
		t.Fatalf("control GET /metrics: %v", err)
	}
	_ = ctrlResp.Body.Close()
	if ctrlResp.StatusCode == http.StatusOK {
		t.Fatalf("control server must not expose /metrics")
	}

	rec := httptest.NewRecorder()
	newAdminHandler(reg, nil).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/debug/flight-recorder", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("disabled flight-recorder status = %d, want 503", rec.Code)
	}
}
