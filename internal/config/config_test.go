package config_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/config"
)

func mapLookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func TestDefaultMatchesExampleYAML(t *testing.T) {
	cfg, err := config.Load(config.LoadOptions{
		ConfigPath: filepath.Join("..", "..", "bowl.example.yaml"),
		LookupEnv:  mapLookup(nil),
	})
	if err != nil {
		t.Fatalf("Load(bowl.example.yaml): %v", err)
	}
	if !reflect.DeepEqual(cfg, config.Default()) {
		t.Fatalf("bowl.example.yaml differs from Default():\ngot:  %+v\nwant: %+v", cfg, config.Default())
	}
}

func TestDefaultSearchPaths(t *testing.T) {
	t.Setenv("HOME", "/tmp/bowl-test-home")
	got := config.DefaultSearchPaths()
	want := []string{".", filepath.Join("/tmp/bowl-test-home", ".config", "bowl"), "/etc/bowl"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DefaultSearchPaths() = %v, want %v", got, want)
	}
}

func TestLoadPrecedence(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, config.DefaultConfigFile)
	body := `
data_dir: "/yaml/data"
unix_socket: "/yaml/bowld.sock"
server:
  idle_timeout: "3s"
env:
  disk_size_bytes: 536870912
logging:
  level: "warn"
observability:
  flight_recorder_enabled: true
client:
  json: true
`
	if err := os.WriteFile(yamlPath, []byte(body), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	cfg, err := config.Load(config.LoadOptions{
		SearchPaths: []string{t.TempDir(), dir},
		LookupEnv: mapLookup(map[string]string{
			"BOWL_UNIX_SOCKET":         "",
			"BOWL_SERVER_IDLE_TIMEOUT": "5s",
			"BOWL_ENV_DISK_SIZE_BYTES": "1073741824",
			"BOWL_JSON":                "false",
			"BOWL_LOG_LEVEL":           "debug",
		}),
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.DataDir != "/yaml/data" ||
		cfg.UnixSocket != "" ||
		cfg.Server.IdleTimeout != 5*time.Second ||
		cfg.Env.DiskSizeBytes != 1073741824 ||
		cfg.Logging.Level != "debug" ||
		!cfg.Observability.FlightRecorderEnabled ||
		cfg.Client.JSON {
		t.Fatalf("unexpected loaded config: %+v", cfg)
	}

	disabled, err := config.Load(config.LoadOptions{
		DisableFile: true,
		SearchPaths: []string{dir},
		LookupEnv:   mapLookup(map[string]string{config.EnvConfigPath: yamlPath}),
	})
	if err != nil {
		t.Fatalf("Load(DisableFile): %v", err)
	}
	if !reflect.DeepEqual(disabled, config.Default()) {
		t.Fatalf("DisableFile loaded YAML: %+v", disabled)
	}
}

func TestLoadFailFast(t *testing.T) {
	dir := t.TempDir()
	unknownPath := filepath.Join(dir, "unknown.yaml")
	if err := os.WriteFile(unknownPath, []byte("unknown_field: 1\n"), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	if _, err := config.Load(config.LoadOptions{ConfigPath: unknownPath, LookupEnv: mapLookup(nil)}); err == nil {
		t.Fatalf("expected error for unknown YAML key")
	}
	if _, err := config.Load(config.LoadOptions{ConfigPath: filepath.Join(dir, "missing.yaml"), LookupEnv: mapLookup(nil)}); err == nil {
		t.Fatalf("expected error for missing ConfigPath")
	}
	if _, err := config.Load(config.LoadOptions{LookupEnv: mapLookup(map[string]string{"BOWL_OBJECTSTORE_MAX_OBJECT_SIZE": "nope"})}); err == nil {
		t.Fatalf("expected error for invalid int64 env")
	}
}

func TestSandboxConfigLoad(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, config.DefaultConfigFile)
	body := `
sandbox:
  firecracker_bin: "/usr/bin/firecracker"
  kernel_image_path: "/boot/vmlinux"
  default_vcpu: 4
  default_memory_mb: 1024
  default_idle_timeout: "10m"
  max_ttl: "2h"
  build_timeout: "15m"
  network:
    host_cidr: "10.21.0.0/16"
    vrt_cidr: "10.22.0.0/16"
    global_deny_out:
      - "169.254.0.0/16"
    dns_upstreams:
      - "1.1.1.1:53"
    manage_docker_fwd: true
`
	if err := os.WriteFile(yamlPath, []byte(body), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	cfg, err := config.Load(config.LoadOptions{
		ConfigPath: yamlPath,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_SANDBOX_AGENT_LAYER_REF":           "local://bowl-agent:1.0.0",
			"BOWL_SANDBOX_DEFAULT_VCPU":              "8",
			"BOWL_SANDBOX_DEFAULT_ROOTFS_SIZE_BYTES": "17179869184",
			"BOWL_SANDBOX_DEFAULT_IDLE_TIMEOUT":      "0s",
			"BOWL_SANDBOX_MAX_TTL":                   "4h",
			"BOWL_SANDBOX_BUILD_TIMEOUT":             "20m",
			"BOWL_SANDBOX_NETWORK_HOST_CIDR":         "10.31.0.0/16",
			"BOWL_SANDBOX_NETWORK_MANAGE_DOCKER_FWD": "false",
			"BOWL_SANDBOX_SSH_LISTEN_ADDR":           ":2222",
			"BOWL_SANDBOX_SSH_HOST_KEY_PATH":         "/etc/bowl/ssh_host_key",
		}),
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Sandbox.FirecrackerBin != "/usr/bin/firecracker" ||
		cfg.Sandbox.KernelImagePath != "/boot/vmlinux" ||
		cfg.Sandbox.AgentLayerRef != "local://bowl-agent:1.0.0" ||
		cfg.Sandbox.DefaultVCPU != 8 ||
		cfg.Sandbox.DefaultMemoryMB != 1024 ||
		cfg.Sandbox.DefaultRootfsSizeBytes != 16<<30 ||
		cfg.Sandbox.DefaultIdleTimeout != 0 ||
		cfg.Sandbox.MaxTTL != 4*time.Hour ||
		cfg.Sandbox.BuildTimeout != 20*time.Minute ||
		cfg.Sandbox.Network.HostCIDR != "10.31.0.0/16" ||
		cfg.Sandbox.Network.VrtCIDR != "10.22.0.0/16" ||
		!reflect.DeepEqual(cfg.Sandbox.Network.GlobalDenyOut, []string{"169.254.0.0/16"}) ||
		!reflect.DeepEqual(cfg.Sandbox.Network.DNSUpstreams, []string{"1.1.1.1:53"}) ||
		cfg.Sandbox.Network.ManageDockerFwd ||
		cfg.Sandbox.SSH.ListenAddr != ":2222" ||
		cfg.Sandbox.SSH.HostKeyPath != "/etc/bowl/ssh_host_key" {
		t.Fatalf("unexpected sandbox config: %+v", cfg.Sandbox)
	}
}

func TestModuleDirConfigLoad(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, config.DefaultConfigFile)
	body := "objectstore:\n  data_dir: \"/yaml/objects\"\nsandbox:\n  state_dir: \"/yaml/sandboxes\"\n"
	if err := os.WriteFile(yamlPath, []byte(body), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	cfg, err := config.Load(config.LoadOptions{ConfigPath: yamlPath, LookupEnv: mapLookup(nil)})
	if err != nil {
		t.Fatalf("Load(yaml): %v", err)
	}
	if cfg.ObjectStore.DataDir != "/yaml/objects" || cfg.Sandbox.StateDir != "/yaml/sandboxes" {
		t.Fatalf("yaml dirs: objectstore=%q sandbox=%q", cfg.ObjectStore.DataDir, cfg.Sandbox.StateDir)
	}

	cfg, err = config.Load(config.LoadOptions{
		ConfigPath: yamlPath,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_OBJECTSTORE_DATA_DIR": "/env/objects",
			"BOWL_SANDBOX_STATE_DIR":    "/env/sandboxes",
		}),
	})
	if err != nil {
		t.Fatalf("Load(env): %v", err)
	}
	if cfg.ObjectStore.DataDir != "/env/objects" || cfg.Sandbox.StateDir != "/env/sandboxes" {
		t.Fatalf("env dirs: objectstore=%q sandbox=%q", cfg.ObjectStore.DataDir, cfg.Sandbox.StateDir)
	}
}
