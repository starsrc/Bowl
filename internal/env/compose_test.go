package env

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/layer"
)

func TestValidateStackContracts(t *testing.T) {
	ubuntuBase := StackEntry{
		Ref:         "oci://ubuntu:24.04",
		DetectedABI: layer.ABIGlibc,
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindRootfs,
			Name:    "ubuntu",
			Version: "24.04",
			Prefix:  "/",
			Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIAny},
			Runtime: &layer.RuntimeConfig{
				Path:    []string{"/usr/local/bin", "/usr/bin", "/bin"},
				Env:     map[string]string{"LANG": "C.UTF-8"},
				Workdir: "/workspace",
				User:    "1000:1000",
			},
		},
	}
	rootfsDelta := StackEntry{
		Ref: "local://ubuntu-delta:1",
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindRootfs,
			Name:    "ubuntu-delta",
			Version: "1",
			Prefix:  "/",
			Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIAny},
			Runtime: &layer.RuntimeConfig{
				Env: map[string]string{"DELTA": "1"},
			},
		},
	}
	uvTool := StackEntry{
		Ref: "local://uv:0.6.12",
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindTool,
			Name:    "uv",
			Version: "0.6.12",
			Prefix:  "/opt/bowl/tools/uv",
			Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
			Runtime: &layer.RuntimeConfig{
				Path: []string{"/opt/bowl/tools/uv/bin"},
				Env:  map[string]string{"UV_CACHE_DIR": "/tmp/uv", "SHARED": "same"},
			},
		},
	}
	pyTool := StackEntry{
		Ref: "local://python:3.12",
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindTool,
			Name:    "python",
			Version: "3.12",
			Prefix:  "/opt/bowl/tools/python",
			Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
			Runtime: &layer.RuntimeConfig{
				Path: []string{"/opt/bowl/tools/python/bin", "/opt/bowl/tools/python/bin"},
				Env:  map[string]string{"PYTHONUNBUFFERED": "1", "SHARED": "same"},
			},
		},
	}
	dataLayer := StackEntry{
		Ref:       "local://skills:1.0",
		MountPath: "/workspace/custom-skills",
		Strategy:  StrategyOverwrite,
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindData,
			Name:    "skills",
			Version: "1.0",
			Prefix:  "/workspace/skills",
			Compat:  layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
		},
	}

	res, err := ValidateStack([]StackEntry{ubuntuBase, rootfsDelta, uvTool, pyTool, dataLayer}, layer.Platform{}, nil)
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

	if _, err := ValidateStack([]StackEntry{ubuntuBase, uvTool, rootfsDelta}, layer.Platform{}, nil); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("rootfs after tool err = %v, want ErrPolicyViolation", err)
	}

	if _, err := ValidateStack([]StackEntry{uvTool}, layer.Platform{}, nil); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("tool without rootfs err = %v, want ErrPolicyViolation", err)
	}

	if _, err := ValidateStack([]StackEntry{dataLayer}, layer.Platform{}, nil); err != nil {
		t.Fatalf("standalone data stack err = %v, want nil", err)
	}

	conflictTool := pyTool
	conflictTool.Config.Runtime = &layer.RuntimeConfig{
		Path: []string{"/opt/bowl/tools/python/bin"},
		Env:  map[string]string{"SHARED": "different"},
	}
	if _, err := ValidateStack([]StackEntry{ubuntuBase, uvTool, conflictTool}, layer.Platform{}, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("env conflict err = %v, want ErrConflict", err)
	}
	resolved, err := ValidateStack([]StackEntry{ubuntuBase, uvTool, conflictTool}, layer.Platform{}, map[string]string{"SHARED": "override"})
	if err != nil {
		t.Fatalf("env override resolution error = %v", err)
	}
	if resolved.Runtime.Env["SHARED"] != "override" {
		t.Fatalf("SHARED = %q, want override", resolved.Runtime.Env["SHARED"])
	}

	muslRootfs := ubuntuBase
	muslRootfs.DetectedABI = layer.ABIMusl
	if _, err := ValidateStack([]StackEntry{muslRootfs, pyTool}, layer.Platform{}, nil); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("glibc tool on musl rootfs err = %v, want ErrIncompatible", err)
	}
	if _, err := ValidateStack([]StackEntry{muslRootfs, uvTool}, layer.Platform{}, nil); err != nil {
		t.Fatalf("static tool on musl rootfs err = %v, want nil", err)
	}

	coldRootfs := ubuntuBase
	coldRootfs.DetectedABI = ""
	coldRes, err := ValidateStack([]StackEntry{coldRootfs, pyTool}, layer.Platform{}, nil)
	if err != nil {
		t.Fatalf("cold rootfs stack err = %v", err)
	}
	if !coldRes.NeedsABICheck {
		t.Fatalf("cold rootfs NeedsABICheck = false, want true")
	}

	armTool := uvTool
	armTool.Config.Compat.Arch = "arm64"
	if _, err := ValidateStack([]StackEntry{ubuntuBase, armTool}, layer.Platform{}, nil); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("arch mismatch err = %v, want ErrIncompatible", err)
	}

	badDataMount := dataLayer
	badDataMount.MountPath = "/etc/skills"
	if _, err := ValidateStack([]StackEntry{ubuntuBase, badDataMount}, layer.Platform{}, nil); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("forbidden data mount_path err = %v, want ErrPolicyViolation", err)
	}

	if _, err := ValidateStack([]StackEntry{ubuntuBase}, layer.Platform{OS: "darwin"}, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid target os err = %v, want ErrInvalidInput", err)
	}
	if _, err := ValidateStack([]StackEntry{ubuntuBase}, layer.Platform{}, map[string]string{"BAD-KEY": "1"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid env override key err = %v, want ErrInvalidInput", err)
	}
}
