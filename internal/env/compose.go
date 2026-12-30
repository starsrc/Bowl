package env

import (
	"fmt"
	"slices"
	"strings"

	"github.com/starsrc/bowl/internal/layer"
)

type ConflictStrategy string

const (
	StrategyStrict    ConflictStrategy = "strict"
	StrategyOverwrite ConflictStrategy = "overwrite"
	StrategyPatch     ConflictStrategy = "patch"
)

type LayerMount struct {
	Ref       string           `json:"ref"`
	MountPath string           `json:"mount_path,omitempty"`
	Strategy  ConflictStrategy `json:"strategy,omitempty"`
}

type ComposeSpec struct {
	Rootfs       string            `json:"rootfs,omitempty"`
	Layers       []LayerMount      `json:"layers,omitempty"`
	Platform     layer.Platform    `json:"platform,omitempty"`
	EnvOverrides map[string]string `json:"env_overrides,omitempty"`
}

type StackEntry struct {
	Ref         string
	Config      layer.Config
	DetectedABI layer.ABI
	MountPath   string
	Strategy    ConflictStrategy
}

type ValidatedStack struct {
	Entries       []StackEntry
	RootfsEndIdx  int
	RootfsABI     layer.ABI
	NeedsABICheck bool
	Runtime       layer.RuntimeConfig
}

func ValidateStack(entries []StackEntry, platform layer.Platform, envOverrides map[string]string) (ValidatedStack, error) {
	if len(entries) == 0 {
		return ValidatedStack{}, fmt.Errorf("%w: layer stack must not be empty", ErrInvalidInput)
	}
	for k, v := range envOverrides {
		if err := layer.ValidateEnvVar(k, v); err != nil {
			return ValidatedStack{}, fmt.Errorf("env override: %w", mapLayerErr(err))
		}
	}

	targetOS := strings.TrimSpace(platform.OS)
	targetArch := strings.TrimSpace(platform.Arch)
	if targetOS != "" && targetOS != "any" && !layer.IsValidCompatOS(targetOS) {
		return ValidatedStack{}, fmt.Errorf("%w: invalid target platform os %q", ErrInvalidInput, targetOS)
	}
	if targetArch != "" && targetArch != "any" && !layer.IsValidCompatArch(targetArch) {
		return ValidatedStack{}, fmt.Errorf("%w: invalid target platform arch %q", ErrInvalidInput, targetArch)
	}

	validated := make([]StackEntry, len(entries))
	rootfsEndIdx := -1
	seenNonRootfs := false
	hasTool := false
	var rootfsABI layer.ABI

	for i, e := range entries {
		cfg := e.Config
		if err := layer.ValidateConfig(&cfg); err != nil {
			return ValidatedStack{}, fmt.Errorf("layer %d (%s): %w", i, e.Ref, mapLayerErr(err))
		}
		mountPath := e.MountPath
		strategy := e.Strategy

		switch cfg.Kind {
		case layer.KindRootfs:
			if seenNonRootfs {
				return ValidatedStack{}, fmt.Errorf("%w: rootfs layer %q cannot appear after tool or data layers", ErrPolicyViolation, e.Ref)
			}
			if mountPath != "" && mountPath != "/" {
				return ValidatedStack{}, fmt.Errorf("%w: rootfs layer %q mount_path must be /, got %q", ErrPolicyViolation, e.Ref, mountPath)
			}
			if strategy != "" {
				return ValidatedStack{}, fmt.Errorf("%w: rootfs layer %q must not specify conflict strategy %q", ErrPolicyViolation, e.Ref, strategy)
			}
			mountPath = "/"
			rootfsEndIdx = i
			if isExplicitRootfsABI(cfg.Compat.ABI) {
				rootfsABI = cfg.Compat.ABI
			} else if isKnownDetectedABI(e.DetectedABI) {
				rootfsABI = e.DetectedABI
			}
		case layer.KindTool:
			seenNonRootfs = true
			hasTool = true
			if mountPath != "" && mountPath != cfg.Prefix {
				return ValidatedStack{}, fmt.Errorf("%w: tool layer %q mount_path override %q is forbidden (fixed prefix %q)", ErrPolicyViolation, e.Ref, mountPath, cfg.Prefix)
			}
			mountPath = cfg.Prefix
			if strategy == "" {
				strategy = StrategyStrict
			}
			if strategy != StrategyStrict {
				return ValidatedStack{}, fmt.Errorf("%w: tool layer %q does not allow conflict strategy %q", ErrPolicyViolation, e.Ref, strategy)
			}
		case layer.KindData:
			seenNonRootfs = true
			if mountPath == "" {
				mountPath = cfg.Prefix
			} else if err := layer.ValidateDataPrefix(mountPath); err != nil {
				return ValidatedStack{}, fmt.Errorf("data layer %q mount_path: %w", e.Ref, mapLayerErr(err))
			}
			if strategy == "" {
				strategy = StrategyStrict
			}
			switch strategy {
			case StrategyStrict, StrategyOverwrite, StrategyPatch:
			default:
				return ValidatedStack{}, fmt.Errorf("%w: data layer %q has invalid strategy %q", ErrInvalidInput, e.Ref, strategy)
			}
		}

		if cfg.Compat.OS != "" && cfg.Compat.OS != "any" {
			if targetOS == "" || targetOS == "any" {
				targetOS = cfg.Compat.OS
			} else if cfg.Compat.OS != targetOS {
				return ValidatedStack{}, fmt.Errorf("%w: layer %q os %q does not match target os %q", ErrIncompatible, e.Ref, cfg.Compat.OS, targetOS)
			}
		}
		if cfg.Compat.Arch != "" && cfg.Compat.Arch != "any" {
			if targetArch == "" || targetArch == "any" {
				targetArch = cfg.Compat.Arch
			} else if cfg.Compat.Arch != targetArch {
				return ValidatedStack{}, fmt.Errorf("%w: layer %q arch %q does not match target arch %q", ErrIncompatible, e.Ref, cfg.Compat.Arch, targetArch)
			}
		}

		validated[i] = StackEntry{
			Ref:         e.Ref,
			Config:      cfg,
			DetectedABI: e.DetectedABI,
			MountPath:   mountPath,
			Strategy:    strategy,
		}
	}

	if hasTool && rootfsEndIdx < 0 {
		return ValidatedStack{}, fmt.Errorf("%w: tool layers require a base rootfs layer", ErrPolicyViolation)
	}

	needsABICheck := false
	if rootfsEndIdx >= 0 && hasTool {
		if rootfsABI == "" || rootfsABI == layer.ABIAny {
			needsABICheck = true
		} else {
			for _, e := range validated[rootfsEndIdx+1:] {
				if e.Config.Kind != layer.KindTool {
					continue
				}
				if err := layer.CheckABICompatibility(rootfsABI, e.Config.Compat.ABI); err != nil {
					return ValidatedStack{}, fmt.Errorf("layer %q: %w", e.Ref, mapLayerErr(err))
				}
			}
		}
	}

	mergedRT, err := mergeRuntime(validated, rootfsEndIdx, envOverrides)
	if err != nil {
		return ValidatedStack{}, err
	}

	return ValidatedStack{
		Entries:       validated,
		RootfsEndIdx:  rootfsEndIdx,
		RootfsABI:     rootfsABI,
		NeedsABICheck: needsABICheck,
		Runtime:       mergedRT,
	}, nil
}

func mergeRuntime(entries []StackEntry, rootfsEndIdx int, envOverrides map[string]string) (layer.RuntimeConfig, error) {
	var out layer.RuntimeConfig
	env := make(map[string]string)
	var basePaths []string
	var toolPaths []string

	if rootfsEndIdx >= 0 {
		for _, e := range entries[:rootfsEndIdx+1] {
			rt := e.Config.Runtime
			if rt == nil {
				continue
			}
			if rt.Workdir != "" {
				out.Workdir = rt.Workdir
			}
			if rt.User != "" {
				out.User = rt.User
			}
			if len(rt.Path) > 0 {
				basePaths = slices.Clone(rt.Path)
			}
			for k, v := range rt.Env {
				if k == "PATH" {
					basePaths = splitPathEnv(v)
					continue
				}
				env[k] = v
			}
		}
		if len(basePaths) == 0 {
			basePaths = splitPathEnv(layer.DefaultRootfsPath)
		}
	}

	for _, e := range entries[rootfsEndIdx+1:] {
		if e.Config.Kind != layer.KindTool || e.Config.Runtime == nil {
			continue
		}
		rt := e.Config.Runtime
		toolPaths = append(toolPaths, rt.Path...)
		keys := make([]string, 0, len(rt.Env))
		for k := range rt.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			v := rt.Env[k]
			if _, overridden := envOverrides[k]; overridden {
				continue
			}
			if existing, exists := env[k]; exists && existing != v {
				return layer.RuntimeConfig{}, fmt.Errorf("%w: env variable %q conflict (%q vs %q from layer %q)", ErrConflict, k, existing, v, e.Ref)
			}
			env[k] = v
		}
	}

	effectivePaths := dedupStrings(append(toolPaths, basePaths...))
	for k, v := range envOverrides {
		if k == "PATH" {
			effectivePaths = dedupStrings(splitPathEnv(v))
			continue
		}
		env[k] = v
	}

	if len(effectivePaths) > 0 {
		out.Path = effectivePaths
		env["PATH"] = strings.Join(effectivePaths, ":")
	} else if overridePath, ok := envOverrides["PATH"]; ok {
		env["PATH"] = overridePath
	}
	if len(env) > 0 {
		out.Env = env
	}
	return out, nil
}

func splitPathEnv(raw string) []string {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ":")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func dedupStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func isExplicitRootfsABI(a layer.ABI) bool {
	return a == layer.ABIGlibc || a == layer.ABIMusl || a == layer.ABIStatic
}
