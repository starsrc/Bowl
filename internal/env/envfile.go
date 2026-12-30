package env

import (
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/starsrc/bowl/internal/layer"
)

const defaultRootfsPath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

type ConflictStrategy string

const (
	StrategyStrict    ConflictStrategy = "strict"
	StrategyOverwrite ConflictStrategy = "overwrite"
	StrategyPatch     ConflictStrategy = "patch"
)

type LayerMount struct {
	Ref       string
	MountPath string
	Strategy  ConflictStrategy
}

type Spec struct {
	From     string
	Platform layer.Platform
	Layers   []LayerMount
	Env      map[string]string
	Workdir  string
	User     string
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

func ParseEnvfile(raw string) (Spec, error) {
	var spec Spec
	for i, rawLine := range strings.Split(raw, "\n") {
		lineNo := i + 1
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		idx := strings.IndexAny(line, " \t")
		if idx < 0 {
			return Spec{}, fmt.Errorf("%w: line %d: missing arguments for %q", ErrInvalidInput, lineNo, line)
		}
		cmd := strings.ToUpper(line[:idx])
		rest := strings.TrimSpace(line[idx:])

		switch cmd {
		case "FROM":
			args := strings.Fields(rest)
			if len(args) != 1 || spec.From != "" {
				return Spec{}, fmt.Errorf("%w: line %d: invalid FROM directive", ErrInvalidInput, lineNo)
			}
			spec.From = args[0]

		case "PLATFORM":
			args := strings.Fields(rest)
			if len(args) != 1 || spec.Platform != (layer.Platform{}) {
				return Spec{}, fmt.Errorf("%w: line %d: invalid PLATFORM directive", ErrInvalidInput, lineNo)
			}
			osName, arch, ok := strings.Cut(args[0], "/")
			if !ok || (osName != "linux" && osName != "any") || (arch != "amd64" && arch != "arm64" && arch != "any") {
				return Spec{}, fmt.Errorf("%w: line %d: invalid platform %q", ErrInvalidInput, lineNo, args[0])
			}
			spec.Platform = layer.Platform{OS: osName, Arch: arch}

		case "LAYER":
			args := strings.Fields(rest)
			if len(args) < 1 || len(args) > 3 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid LAYER directive", ErrInvalidInput, lineNo)
			}
			m := LayerMount{Ref: args[0]}
			if len(args) >= 2 {
				m.MountPath = args[1]
			}
			if len(args) == 3 {
				strat := ConflictStrategy(args[2])
				if strat != StrategyStrict && strat != StrategyOverwrite && strat != StrategyPatch {
					return Spec{}, fmt.Errorf("%w: line %d: invalid strategy %q", ErrInvalidInput, lineNo, args[2])
				}
				m.Strategy = strat
			}
			spec.Layers = append(spec.Layers, m)

		case "ENV":
			k, v, ok := strings.Cut(rest, "=")
			if !ok {
				return Spec{}, fmt.Errorf("%w: line %d: ENV requires KEY=VALUE", ErrInvalidInput, lineNo)
			}
			if err := layer.ValidateEnvVar(k, v); err != nil {
				return Spec{}, fmt.Errorf("line %d: %w", lineNo, mapLayerErr(err))
			}
			if spec.Env == nil {
				spec.Env = make(map[string]string)
			}
			spec.Env[k] = v

		case "WORKDIR":
			args := strings.Fields(rest)
			if len(args) != 1 || !isCanonicalAbsPath(args[0]) {
				return Spec{}, fmt.Errorf("%w: line %d: invalid WORKDIR %q", ErrInvalidInput, lineNo, rest)
			}
			spec.Workdir = args[0]

		case "USER":
			args := strings.Fields(rest)
			if len(args) != 1 || strings.IndexByte(args[0], 0) >= 0 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid USER %q", ErrInvalidInput, lineNo, rest)
			}
			spec.User = args[0]

		default:
			return Spec{}, fmt.Errorf("%w: line %d: unknown directive %q", ErrInvalidInput, lineNo, cmd)
		}
	}

	if spec.From == "" && len(spec.Layers) == 0 {
		return Spec{}, fmt.Errorf("%w: envfile requires FROM or at least one LAYER", ErrInvalidInput)
	}
	return spec, nil
}

func ValidateStack(entries []StackEntry, spec Spec) (ValidatedStack, error) {
	if len(entries) == 0 {
		return ValidatedStack{}, fmt.Errorf("%w: layer stack must not be empty", ErrInvalidInput)
	}
	for k, v := range spec.Env {
		if err := layer.ValidateEnvVar(k, v); err != nil {
			return ValidatedStack{}, fmt.Errorf("env override: %w", mapLayerErr(err))
		}
	}
	if spec.Workdir != "" && !isCanonicalAbsPath(spec.Workdir) {
		return ValidatedStack{}, fmt.Errorf("%w: invalid workdir %q", ErrInvalidInput, spec.Workdir)
	}

	targetOS := spec.Platform.OS
	targetArch := spec.Platform.Arch
	if targetOS != "" && targetOS != "any" && targetOS != "linux" {
		return ValidatedStack{}, fmt.Errorf("%w: invalid target platform os %q", ErrInvalidInput, targetOS)
	}
	if targetArch != "" && targetArch != "any" && targetArch != "amd64" && targetArch != "arm64" {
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
			if cfg.Compat.ABI == layer.ABIGlibc || cfg.Compat.ABI == layer.ABIMusl || cfg.Compat.ABI == layer.ABIStatic {
				rootfsABI = cfg.Compat.ABI
			} else if e.DetectedABI == layer.ABIGlibc || e.DetectedABI == layer.ABIMusl {
				rootfsABI = e.DetectedABI
			} else if e.DetectedABI == layer.ABIUnknown && rootfsABI == "" {
				rootfsABI = layer.ABIUnknown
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
			if strategy != StrategyStrict && strategy != StrategyOverwrite && strategy != StrategyPatch {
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
				if e.Config.Kind == layer.KindTool {
					if err := layer.CheckABICompatibility(rootfsABI, e.Config.Compat.ABI); err != nil {
						return ValidatedStack{}, fmt.Errorf("layer %q: %w", e.Ref, mapLayerErr(err))
					}
				}
			}
		}
	}

	var rt layer.RuntimeConfig
	envMap := make(map[string]string)
	var basePaths, toolPaths []string

	if rootfsEndIdx >= 0 {
		for _, e := range validated[:rootfsEndIdx+1] {
			if e.Config.Runtime == nil {
				continue
			}
			if e.Config.Runtime.Workdir != "" {
				rt.Workdir = e.Config.Runtime.Workdir
			}
			if e.Config.Runtime.User != "" {
				rt.User = e.Config.Runtime.User
			}
			if len(e.Config.Runtime.Path) > 0 {
				basePaths = slices.Clone(e.Config.Runtime.Path)
			}
			for k, v := range e.Config.Runtime.Env {
				if k == "PATH" {
					basePaths = splitPathEnv(v)
				} else {
					envMap[k] = v
				}
			}
		}
		if len(basePaths) == 0 {
			basePaths = splitPathEnv(defaultRootfsPath)
		}
	}

	for _, e := range validated[rootfsEndIdx+1:] {
		if e.Config.Kind != layer.KindTool || e.Config.Runtime == nil {
			continue
		}
		toolPaths = append(toolPaths, e.Config.Runtime.Path...)
		keys := make([]string, 0, len(e.Config.Runtime.Env))
		for k := range e.Config.Runtime.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			v := e.Config.Runtime.Env[k]
			if _, overridden := spec.Env[k]; overridden {
				continue
			}
			if existing, exists := envMap[k]; exists && existing != v {
				return ValidatedStack{}, fmt.Errorf("%w: env variable %q conflict (%q vs %q from layer %q)", ErrConflict, k, existing, v, e.Ref)
			}
			envMap[k] = v
		}
	}

	rawPaths := append(toolPaths, basePaths...)
	for k, v := range spec.Env {
		if k == "PATH" {
			rawPaths = splitPathEnv(v)
		} else {
			envMap[k] = v
		}
	}
	if len(rawPaths) > 0 {
		seen := make(map[string]struct{}, len(rawPaths))
		effectivePaths := make([]string, 0, len(rawPaths))
		for _, p := range rawPaths {
			if _, ok := seen[p]; !ok {
				seen[p] = struct{}{}
				effectivePaths = append(effectivePaths, p)
			}
		}
		rt.Path = effectivePaths
		envMap["PATH"] = strings.Join(effectivePaths, ":")
	} else if overridePath, ok := spec.Env["PATH"]; ok {
		envMap["PATH"] = overridePath
	}
	if len(envMap) > 0 {
		rt.Env = envMap
	}
	if spec.Workdir != "" {
		rt.Workdir = spec.Workdir
	}
	if spec.User != "" {
		rt.User = spec.User
	}

	return ValidatedStack{
		Entries:       validated,
		RootfsEndIdx:  rootfsEndIdx,
		RootfsABI:     rootfsABI,
		NeedsABICheck: needsABICheck,
		Runtime:       rt,
	}, nil
}

func splitPathEnv(raw string) []string {
	var out []string
	for p := range strings.SplitSeq(raw, ":") {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func isCanonicalAbsPath(p string) bool {
	return p == "/" || (len(p) > 0 && p[0] == '/' && !strings.HasSuffix(p, "/") && path.Clean(p) == p)
}
