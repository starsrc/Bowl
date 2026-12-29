package layer

import (
	"errors"
	"slices"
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
		"provenance": {
			"source": "pack",
			"created_at": "2026-12-29T07:30:00Z"
		}
	}`
	cfg, err := ParseConfigJSON([]byte(validJSON))
	if err != nil {
		t.Fatalf("ParseConfigJSON() error = %v", err)
	}
	if cfg.Name != "uv" || cfg.Prefix != "/opt/bowl/tools/uv" {
		t.Fatalf("unexpected parsed config: %+v", cfg)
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

func TestValidateStackContracts(t *testing.T) {
	ubuntuBase := StackEntry{
		Ref:         "oci://ubuntu:24.04",
		DetectedABI: ABIGlibc,
		Config: Config{
			Schema:  SchemaVersion,
			Kind:    KindRootfs,
			Name:    "ubuntu",
			Version: "24.04",
			Prefix:  "/",
			Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIAny},
			Runtime: &RuntimeConfig{
				Path:    []string{"/usr/local/bin", "/usr/bin", "/bin"},
				Env:     map[string]string{"LANG": "C.UTF-8"},
				Workdir: "/workspace",
				User:    "1000:1000",
			},
		},
	}
	rootfsDelta := StackEntry{
		Ref: "local://ubuntu-delta:1",
		Config: Config{
			Schema:  SchemaVersion,
			Kind:    KindRootfs,
			Name:    "ubuntu-delta",
			Version: "1",
			Prefix:  "/",
			Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIAny},
			Runtime: &RuntimeConfig{
				Env: map[string]string{"DELTA": "1"},
			},
		},
	}
	uvTool := StackEntry{
		Ref: "local://uv:0.6.12",
		Config: Config{
			Schema:  SchemaVersion,
			Kind:    KindTool,
			Name:    "uv",
			Version: "0.6.12",
			Prefix:  "/opt/bowl/tools/uv",
			Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIStatic},
			Runtime: &RuntimeConfig{
				Path: []string{"/opt/bowl/tools/uv/bin"},
				Env:  map[string]string{"UV_CACHE_DIR": "/tmp/uv", "SHARED": "same"},
			},
		},
	}
	pyTool := StackEntry{
		Ref: "local://python:3.12",
		Config: Config{
			Schema:  SchemaVersion,
			Kind:    KindTool,
			Name:    "python",
			Version: "3.12",
			Prefix:  "/opt/bowl/tools/python",
			Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIGlibc},
			Runtime: &RuntimeConfig{
				Path: []string{"/opt/bowl/tools/python/bin", "/opt/bowl/tools/python/bin"},
				Env:  map[string]string{"PYTHONUNBUFFERED": "1", "SHARED": "same"},
			},
		},
	}
	dataLayer := StackEntry{
		Ref:       "local://skills:1.0",
		MountPath: "/workspace/custom-skills",
		Strategy:  StrategyOverwrite,
		Config: Config{
			Schema:  SchemaVersion,
			Kind:    KindData,
			Name:    "skills",
			Version: "1.0",
			Prefix:  "/workspace/skills",
			Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
		},
	}

	res, err := ValidateStack([]StackEntry{ubuntuBase, rootfsDelta, uvTool, pyTool, dataLayer}, Platform{}, nil)
	if err != nil {
		t.Fatalf("ValidateStack() error = %v", err)
	}
	if res.RootfsEndIdx != 1 {
		t.Fatalf("RootfsEndIdx = %d, want 1", res.RootfsEndIdx)
	}
	if res.NeedsABICheck {
		t.Fatalf("NeedsABICheck = true, want false")
	}
	wantPath := []string{"/opt/bowl/tools/uv/bin", "/opt/bowl/tools/python/bin", "/usr/local/bin", "/usr/bin", "/bin"}
	if !slices.Equal(res.Runtime.Path, wantPath) {
		t.Fatalf("PATH = %v, want %v", res.Runtime.Path, wantPath)
	}
	if res.Runtime.Env["PATH"] != strings.Join(wantPath, ":") {
		t.Fatalf("ENV[PATH] = %q, want %q", res.Runtime.Env["PATH"], strings.Join(wantPath, ":"))
	}
	if res.Runtime.Workdir != "/workspace" || res.Runtime.User != "1000:1000" {
		t.Fatalf("unexpected workdir/user: %+v", res.Runtime)
	}
	if res.Runtime.Env["DELTA"] != "1" || res.Runtime.Env["SHARED"] != "same" {
		t.Fatalf("unexpected merged env: %+v", res.Runtime.Env)
	}

	if _, err := ValidateStack([]StackEntry{ubuntuBase, uvTool, rootfsDelta}, Platform{}, nil); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("rootfs after tool err = %v, want ErrPolicyViolation", err)
	}

	if _, err := ValidateStack([]StackEntry{uvTool}, Platform{}, nil); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("tool without rootfs err = %v, want ErrPolicyViolation", err)
	}

	if _, err := ValidateStack([]StackEntry{dataLayer}, Platform{}, nil); err != nil {
		t.Fatalf("standalone data stack err = %v, want nil", err)
	}

	conflictTool := pyTool
	conflictTool.Config.Runtime = &RuntimeConfig{
		Path: []string{"/opt/bowl/tools/python/bin"},
		Env:  map[string]string{"SHARED": "different"},
	}
	if _, err := ValidateStack([]StackEntry{ubuntuBase, uvTool, conflictTool}, Platform{}, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("env conflict err = %v, want ErrConflict", err)
	}
	resolved, err := ValidateStack([]StackEntry{ubuntuBase, uvTool, conflictTool}, Platform{}, map[string]string{"SHARED": "override"})
	if err != nil {
		t.Fatalf("env override resolution error = %v", err)
	}
	if resolved.Runtime.Env["SHARED"] != "override" {
		t.Fatalf("SHARED = %q, want override", resolved.Runtime.Env["SHARED"])
	}

	muslRootfs := ubuntuBase
	muslRootfs.DetectedABI = ABIMusl
	if _, err := ValidateStack([]StackEntry{muslRootfs, pyTool}, Platform{}, nil); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("glibc tool on musl rootfs err = %v, want ErrIncompatible", err)
	}
	if _, err := ValidateStack([]StackEntry{muslRootfs, uvTool}, Platform{}, nil); err != nil {
		t.Fatalf("static tool on musl rootfs err = %v, want nil", err)
	}

	coldRootfs := ubuntuBase
	coldRootfs.DetectedABI = ""
	coldRes, err := ValidateStack([]StackEntry{coldRootfs, pyTool}, Platform{}, nil)
	if err != nil {
		t.Fatalf("cold rootfs stack err = %v", err)
	}
	if !coldRes.NeedsABICheck {
		t.Fatalf("cold rootfs NeedsABICheck = false, want true")
	}

	armTool := uvTool
	armTool.Config.Compat.Arch = "arm64"
	if _, err := ValidateStack([]StackEntry{ubuntuBase, armTool}, Platform{}, nil); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("arch mismatch err = %v, want ErrIncompatible", err)
	}

	badDataMount := dataLayer
	badDataMount.MountPath = "/etc/skills"
	if _, err := ValidateStack([]StackEntry{ubuntuBase, badDataMount}, Platform{}, nil); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("forbidden data mount_path err = %v, want ErrPolicyViolation", err)
	}
}
