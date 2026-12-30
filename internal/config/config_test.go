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
