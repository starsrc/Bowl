package layer

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateToolPrefix(t *testing.T) {
	valid := []string{
		"/opt/bowl/tools/uv",
		"/opt/custom/bin",
		"/usr/local/bowl/uv",
		"/usr/local/bowl/tools/python3",
	}
	for _, p := range valid {
		if err := ValidateToolPrefix(p); err != nil {
			t.Errorf("ValidateToolPrefix(%q) = %v, want nil", p, err)
		}
	}

	invalid := []string{
		"",
		"/",
		"/opt",
		"/opt/",
		"/opt/bowl/tools/uv/",
		"/opt/bowl/../etc",
		"/usr/local/bowl",
		"/usr/local/bin/uv",
		"/usr/bin",
		"/bin",
		"/sbin",
		"/lib",
		"/lib64",
		"/etc/uv",
		"/var/lib/uv",
		"/proc/self",
		"/sys/fs",
		"/dev/null",
		"/workspace/tools/uv",
		"opt/bowl/tools/uv",
	}
	for _, p := range invalid {
		err := ValidateToolPrefix(p)
		if !errors.Is(err, ErrPolicyViolation) {
			t.Errorf("ValidateToolPrefix(%q) = %v, want ErrPolicyViolation", p, err)
		}
	}
}

func TestValidateDataPrefix(t *testing.T) {
	valid := []string{
		"/workspace/skills",
		"/data/models",
		"/opt/datasets/v1",
		"/usr/local/bowl/shared-data",
		"/home/agent/config",
	}
	for _, p := range valid {
		if err := ValidateDataPrefix(p); err != nil {
			t.Errorf("ValidateDataPrefix(%q) = %v, want nil", p, err)
		}
	}

	invalid := []string{
		"/",
		"/bin",
		"/bin/foo",
		"/sbin/foo",
		"/usr",
		"/usr/bin",
		"/usr/local/bowl",
		"/lib/foo",
		"/lib32/foo",
		"/lib64/foo",
		"/libx32/foo",
		"/etc",
		"/etc/config",
		"/var/log",
		"/proc/1",
		"/sys/class",
		"/dev/shm",
		"/run/app",
		"/boot/grub",
		"/root/.ssh",
		"/tmp/data",
	}
	for _, p := range invalid {
		err := ValidateDataPrefix(p)
		if !errors.Is(err, ErrPolicyViolation) {
			t.Errorf("ValidateDataPrefix(%q) = %v, want ErrPolicyViolation", p, err)
		}
	}
}

func TestParseConfigJSONStrict(t *testing.T) {
	validJSON := `{
		"schema": "bowl.layer/v1",
		"kind": "tool",
		"name": "uv",
		"version": "0.6.12",
		"prefix": "/opt/bowl/tools/uv",
		"compat": {"os": "linux", "arch": "amd64", "abi": "static"},
		"runtime": {
			"path": ["/opt/bowl/tools/uv/bin"],
			"env": {"UV_CACHE_DIR": "/tmp/uv-cache"}
		},
		"created_at": "2026-12-29T07:30:00Z"
	}`
	cfg, err := ParseConfigJSON([]byte(validJSON))
	if err != nil {
		t.Fatalf("ParseConfigJSON() error = %v", err)
	}
	if cfg.Name != "uv" || cfg.Prefix != "/opt/bowl/tools/uv" || cfg.CreatedAt != "2026-12-29T07:30:00Z" {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}

	if _, err := ParseConfigJSON([]byte(`{
		"schema": "bowl.layer/v1",
		"kind": "tool",
		"name": "uv",
		"version": "0.6.12",
		"prefix": "/opt/bowl/tools/uv",
		"compat": {"os": "linux", "arch": "amd64", "abi": "static"},
		"created_at": "not-a-timestamp"
	}`)); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid created_at err = %v, want ErrInvalidInput", err)
	}

	if _, err := ParseConfigJSON([]byte(`{"schema":"bowl.layer/v1","unknown_field":1}`)); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("unknown field err = %v, want ErrInvalidInput", err)
	}
	if _, err := ParseConfigJSON([]byte(validJSON + `{}`)); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("trailing json err = %v, want ErrInvalidInput", err)
	}
	if _, err := ParseConfigJSON([]byte(strings.Repeat(" ", MaxConfigSize+1))); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("oversize json err = %v, want ErrInvalidInput", err)
	}
}

func TestParseBowlLayerYAMLDefaultsAndValidation(t *testing.T) {
	toolYAML := `
schema: bowl.layer/v1
kind: tool
name: uv
version: 0.6.12
compat:
  os: linux
  arch: amd64
  abi: static
runtime:
  path:
    - /opt/bowl/tools/uv/bin
  env:
    UV_CACHE_DIR: /tmp/uv-cache
`
	spec, err := ParseBowlLayerYAML([]byte(toolYAML))
	if err != nil {
		t.Fatalf("ParseBowlLayerYAML(tool) error = %v", err)
	}
	if spec.Prefix != "/opt/bowl/tools/uv" {
		t.Fatalf("default tool prefix = %q, want /opt/bowl/tools/uv", spec.Prefix)
	}
	if spec.Root != "." || spec.Compression != "zstd" {
		t.Fatalf("unexpected defaults: root=%q compression=%q", spec.Root, spec.Compression)
	}

	dataYAML := `
schema: bowl.layer/v1
kind: data
name: company-skills
version: 1.2.0
prefix: /workspace/skills
root: ./skills
`
	dataSpec, err := ParseBowlLayerYAML([]byte(dataYAML))
	if err != nil {
		t.Fatalf("ParseBowlLayerYAML(data) error = %v", err)
	}
	if dataSpec.Compat.OS != "any" || dataSpec.Compat.Arch != "any" || dataSpec.Compat.ABI != ABIAny {
		t.Fatalf("unexpected data compat defaults: %+v", dataSpec.Compat)
	}

	badToolEnv := `
schema: bowl.layer/v1
kind: tool
name: uv
version: 0.6.12
compat:
  os: linux
  arch: amd64
  abi: static
runtime:
  env:
    PATH: /opt/bowl/tools/uv/bin
`
	if _, err := ParseBowlLayerYAML([]byte(badToolEnv)); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("tool PATH in env err = %v, want ErrPolicyViolation", err)
	}

	badToolPath := `
schema: bowl.layer/v1
kind: tool
name: uv
version: 0.6.12
compat:
  os: linux
  arch: amd64
  abi: static
runtime:
  path:
    - /usr/local/bin
`
	if _, err := ParseBowlLayerYAML([]byte(badToolPath)); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("tool path outside prefix err = %v, want ErrPolicyViolation", err)
	}

	badDataRuntime := `
schema: bowl.layer/v1
kind: data
name: skills
version: 1.0.0
prefix: /workspace/skills
runtime:
  env:
    FOO: bar
`
	if _, err := ParseBowlLayerYAML([]byte(badDataRuntime)); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("data runtime err = %v, want ErrPolicyViolation", err)
	}

	badYAMLUnknown := `
schema: bowl.layer/v1
kind: data
name: skills
version: 1.0.0
prefix: /workspace/skills
bogus: true
`
	if _, err := ParseBowlLayerYAML([]byte(badYAMLUnknown)); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("unknown yaml field err = %v, want ErrInvalidInput", err)
	}
}
