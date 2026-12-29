package layer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"go.yaml.in/yaml/v3"
)

const (
	SchemaVersion         = "bowl.layer/v1"
	MaxConfigSize         = 1 << 20
	MaxVersionLength      = 128
	DefaultRootfsPath     = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	DefaultToolPrefixBase = "/opt/bowl/tools"

	MediaTypeOCIImageManifest     = ocispec.MediaTypeImageManifest
	MediaTypeOCIImageIndex        = ocispec.MediaTypeImageIndex
	MediaTypeOCIImageConfig       = ocispec.MediaTypeImageConfig
	MediaTypeBowlLayerArtifact    = "application/vnd.bowl.layer.v1"
	MediaTypeBowlLayerConfig      = "application/vnd.bowl.layer.config.v1+json"
	MediaTypeLayerTarZstd         = ocispec.MediaTypeImageLayerZstd
	MediaTypeLayerTarGzip         = ocispec.MediaTypeImageLayerGzip
	MediaTypeLayerTar             = ocispec.MediaTypeImageLayer
	MediaTypeDockerManifestV2     = "application/vnd.docker.distribution.manifest.v2+json"
	MediaTypeDockerManifestListV2 = "application/vnd.docker.distribution.manifest.list.v2+json"
	MediaTypeDockerImageConfig    = "application/vnd.docker.container.image.v1+json"
	MediaTypeDockerLayerTarGzip   = "application/vnd.docker.image.rootfs.diff.tar.gzip"
)

type Kind string

const (
	KindRootfs Kind = "rootfs"
	KindTool   Kind = "tool"
	KindData   Kind = "data"
)

type ABI string

const (
	ABIStatic  ABI = "static"
	ABIGlibc   ABI = "glibc"
	ABIMusl    ABI = "musl"
	ABIAny     ABI = "any"
	ABIUnknown ABI = "unknown"
)

type ConflictStrategy string

const (
	StrategyStrict    ConflictStrategy = "strict"
	StrategyOverwrite ConflictStrategy = "overwrite"
	StrategyPatch     ConflictStrategy = "patch"
)

type ExtractMode string

const (
	ExtractModeWhole   ExtractMode = "whole"
	ExtractModeSubpath ExtractMode = "subpath"
	ExtractModeDiff    ExtractMode = "diff"
)

type ProvenanceSource string

const (
	ProvenanceSourcePack    ProvenanceSource = "pack"
	ProvenanceSourceExtract ProvenanceSource = "extract"
	ProvenanceSourceImport  ProvenanceSource = "import"
)

type Compat struct {
	OS   string `json:"os" yaml:"os"`
	Arch string `json:"arch" yaml:"arch"`
	ABI  ABI    `json:"abi,omitempty" yaml:"abi,omitempty"`
}

type RuntimeConfig struct {
	Path    []string          `json:"path,omitempty" yaml:"path,omitempty"`
	Env     map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	Workdir string            `json:"workdir,omitempty" yaml:"workdir,omitempty"`
	User    string            `json:"user,omitempty" yaml:"user,omitempty"`
}

type Provenance struct {
	Source         ProvenanceSource `json:"source,omitempty" yaml:"source,omitempty"`
	FromVolume     string           `json:"from_volume,omitempty" yaml:"from_volume,omitempty"`
	FromCommit     string           `json:"from_commit,omitempty" yaml:"from_commit,omitempty"`
	FromBaseCommit string           `json:"from_base_commit,omitempty" yaml:"from_base_commit,omitempty"`
	ExtractMode    ExtractMode      `json:"extract_mode,omitempty" yaml:"extract_mode,omitempty"`
	Subpath        string           `json:"subpath,omitempty" yaml:"subpath,omitempty"`
	CreatedAt      string           `json:"created_at,omitempty" yaml:"created_at,omitempty"`
}

type Config struct {
	Schema     string         `json:"schema"`
	Kind       Kind           `json:"kind"`
	Name       string         `json:"name"`
	Version    string         `json:"version"`
	Prefix     string         `json:"prefix"`
	Compat     Compat         `json:"compat"`
	Runtime    *RuntimeConfig `json:"runtime,omitempty"`
	Provenance *Provenance    `json:"provenance,omitempty"`
}

type BowlLayerYAML struct {
	Schema      string            `yaml:"schema"`
	Kind        Kind              `yaml:"kind"`
	Name        string            `yaml:"name"`
	Version     string            `yaml:"version"`
	Prefix      string            `yaml:"prefix,omitempty"`
	Root        string            `yaml:"root,omitempty"`
	Compression string            `yaml:"compression,omitempty"`
	Compat      Compat            `yaml:"compat,omitempty"`
	Runtime     *RuntimeConfig    `yaml:"runtime,omitempty"`
	Annotations map[string]string `yaml:"annotations,omitempty"`
}

type Platform struct {
	OS      string `json:"os,omitempty"`
	Arch    string `json:"arch,omitempty"`
	Variant string `json:"variant,omitempty"`
}

type LayerMount struct {
	Ref       string           `json:"ref"`
	MountPath string           `json:"mount_path,omitempty"`
	Strategy  ConflictStrategy `json:"strategy,omitempty"`
}

type ComposeSpec struct {
	Rootfs       string            `json:"rootfs,omitempty"`
	Layers       []LayerMount      `json:"layers,omitempty"`
	Platform     Platform          `json:"platform,omitempty"`
	EnvOverrides map[string]string `json:"env_overrides,omitempty"`
}

type StackEntry struct {
	Ref         string
	Config      Config
	DetectedABI ABI
	MountPath   string
	Strategy    ConflictStrategy
}

type ValidatedStackEntry struct {
	Ref         string
	Config      Config
	DetectedABI ABI
	MountPath   string
	Strategy    ConflictStrategy
}

type ValidatedStack struct {
	Entries       []ValidatedStackEntry
	RootfsEndIdx  int
	RootfsABI     ABI
	NeedsABICheck bool
	Runtime       RuntimeConfig
}

var (
	layerNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	envKeyPattern    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

	forbiddenSystemRoots = []string{
		"/bin",
		"/sbin",
		"/usr",
		"/lib",
		"/lib32",
		"/lib64",
		"/libx32",
		"/etc",
		"/var",
		"/proc",
		"/sys",
		"/dev",
		"/run",
		"/boot",
		"/root",
		"/tmp",
	}
)

func DefaultToolPrefix(name string) string {
	return DefaultToolPrefixBase + "/" + name
}

func ParseConfigJSON(raw []byte) (Config, error) {
	if len(raw) == 0 {
		return Config{}, fmt.Errorf("%w: empty config json", ErrInvalidInput)
	}
	if len(raw) > MaxConfigSize {
		return Config{}, fmt.Errorf("%w: config json exceeds %d bytes", ErrInvalidInput, MaxConfigSize)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("%w: decode config json: %w", ErrInvalidInput, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Config{}, fmt.Errorf("%w: trailing content in config json", ErrInvalidInput)
	}
	if err := ValidateConfig(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func ParseBowlLayerYAML(raw []byte) (BowlLayerYAML, error) {
	if len(raw) == 0 {
		return BowlLayerYAML{}, fmt.Errorf("%w: empty bowl-layer.yaml", ErrInvalidInput)
	}
	if len(raw) > MaxConfigSize {
		return BowlLayerYAML{}, fmt.Errorf("%w: bowl-layer.yaml exceeds %d bytes", ErrInvalidInput, MaxConfigSize)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var spec BowlLayerYAML
	if err := dec.Decode(&spec); err != nil {
		return BowlLayerYAML{}, fmt.Errorf("%w: decode bowl-layer.yaml: %w", ErrInvalidInput, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return BowlLayerYAML{}, fmt.Errorf("%w: multiple YAML documents are not supported", ErrInvalidInput)
	}
	if spec.Root == "" {
		spec.Root = "."
	}
	if spec.Compression == "" {
		spec.Compression = "zstd"
	}
	if spec.Compression != "zstd" && spec.Compression != "gzip" {
		return BowlLayerYAML{}, fmt.Errorf("%w: unsupported compression %q", ErrInvalidInput, spec.Compression)
	}
	if spec.Prefix == "" {
		switch spec.Kind {
		case KindTool:
			if spec.Name != "" {
				spec.Prefix = DefaultToolPrefix(spec.Name)
			}
		case KindRootfs:
			spec.Prefix = "/"
		}
	}
	if spec.Kind == KindData {
		if spec.Compat.OS == "" {
			spec.Compat.OS = "any"
		}
		if spec.Compat.Arch == "" {
			spec.Compat.Arch = "any"
		}
		if spec.Compat.ABI == "" {
			spec.Compat.ABI = ABIAny
		}
	}
	cfg := spec.ToConfig()
	if err := ValidateConfig(&cfg); err != nil {
		return BowlLayerYAML{}, err
	}
	spec.Prefix = cfg.Prefix
	spec.Compat = cfg.Compat
	return spec, nil
}

func (y BowlLayerYAML) ToConfig() Config {
	var rt *RuntimeConfig
	if y.Runtime != nil {
		cloned := cloneRuntimeConfig(*y.Runtime)
		if !isRuntimeEmpty(cloned) {
			rt = &cloned
		}
	}
	return Config{
		Schema:  y.Schema,
		Kind:    y.Kind,
		Name:    y.Name,
		Version: y.Version,
		Prefix:  y.Prefix,
		Compat:  y.Compat,
		Runtime: rt,
	}
}

func ValidateConfig(cfg *Config) error {
	if cfg == nil {
		return fmt.Errorf("%w: config must not be nil", ErrInvalidInput)
	}
	if cfg.Schema != SchemaVersion {
		return fmt.Errorf("%w: unsupported schema %q", ErrInvalidInput, cfg.Schema)
	}
	if !isValidKind(cfg.Kind) {
		return fmt.Errorf("%w: invalid kind %q", ErrInvalidInput, cfg.Kind)
	}
	if err := ValidateLayerName(cfg.Name); err != nil {
		return err
	}
	if err := validateVersion(cfg.Version); err != nil {
		return err
	}
	switch cfg.Kind {
	case KindRootfs:
		if cfg.Prefix != "/" {
			return fmt.Errorf("%w: rootfs prefix must be /, got %q", ErrPolicyViolation, cfg.Prefix)
		}
	case KindTool:
		if err := ValidateToolPrefix(cfg.Prefix); err != nil {
			return err
		}
	case KindData:
		if err := ValidateDataPrefix(cfg.Prefix); err != nil {
			return err
		}
	}
	if err := validateCompat(cfg.Kind, &cfg.Compat); err != nil {
		return err
	}
	if err := validateRuntime(cfg.Kind, cfg.Prefix, cfg.Runtime); err != nil {
		return err
	}
	if err := validateProvenance(cfg.Provenance); err != nil {
		return err
	}
	return nil
}

func ValidateLayerName(name string) error {
	if !layerNamePattern.MatchString(name) || strings.Contains(name, "..") {
		return fmt.Errorf("%w: invalid layer name %q", ErrInvalidInput, name)
	}
	return nil
}

func validateVersion(version string) error {
	if len(version) == 0 || len(version) > MaxVersionLength {
		return fmt.Errorf("%w: invalid version length", ErrInvalidInput)
	}
	if strings.TrimSpace(version) != version {
		return fmt.Errorf("%w: version must not have leading or trailing whitespace", ErrInvalidInput)
	}
	for i := 0; i < len(version); i++ {
		b := version[i]
		if b < 0x20 || b > 0x7e {
			return fmt.Errorf("%w: version must be printable ASCII", ErrInvalidInput)
		}
	}
	return nil
}

func ValidateToolPrefix(prefix string) error {
	if !isCanonicalAbsPOSIXPath(prefix) {
		return fmt.Errorf("%w: tool prefix %q must be a canonical absolute POSIX path", ErrPolicyViolation, prefix)
	}
	if isStrictSubpath(prefix, "/opt") || isStrictSubpath(prefix, "/usr/local/bowl") {
		return nil
	}
	return fmt.Errorf("%w: tool prefix %q must be strictly beneath /opt or /usr/local/bowl", ErrPolicyViolation, prefix)
}

func ValidateDataPrefix(prefix string) error {
	if !isCanonicalAbsPOSIXPath(prefix) {
		return fmt.Errorf("%w: data prefix %q must be a canonical absolute POSIX path", ErrPolicyViolation, prefix)
	}
	if prefix == "/" {
		return fmt.Errorf("%w: data prefix must not be /", ErrPolicyViolation)
	}
	if isStrictSubpath(prefix, "/usr/local/bowl") {
		return nil
	}
	for _, root := range forbiddenSystemRoots {
		if hasPathPrefix(prefix, root) {
			return fmt.Errorf("%w: data prefix %q targets forbidden system directory %s", ErrPolicyViolation, prefix, root)
		}
	}
	return nil
}

func validateCompat(kind Kind, compat *Compat) error {
	if kind == KindData {
		if compat.OS == "" {
			compat.OS = "any"
		}
		if compat.Arch == "" {
			compat.Arch = "any"
		}
		if compat.ABI == "" {
			compat.ABI = ABIAny
		}
	}
	if !isValidCompatOS(compat.OS) {
		return fmt.Errorf("%w: invalid compat.os %q", ErrInvalidInput, compat.OS)
	}
	if !isValidCompatArch(compat.Arch) {
		return fmt.Errorf("%w: invalid compat.arch %q", ErrInvalidInput, compat.Arch)
	}
	switch kind {
	case KindTool:
		switch compat.ABI {
		case ABIStatic, ABIGlibc, ABIMusl, ABIAny:
		default:
			return fmt.Errorf("%w: tool compat.abi must be static, glibc, musl, or any, got %q", ErrInvalidInput, compat.ABI)
		}
	case KindData:
		if compat.ABI != ABIAny {
			return fmt.Errorf("%w: data compat.abi must be any, got %q", ErrPolicyViolation, compat.ABI)
		}
	case KindRootfs:
		switch compat.ABI {
		case "", ABIAny, ABIStatic, ABIGlibc, ABIMusl, ABIUnknown:
		default:
			return fmt.Errorf("%w: invalid rootfs compat.abi %q", ErrInvalidInput, compat.ABI)
		}
	}
	return nil
}

func validateRuntime(kind Kind, prefix string, rt *RuntimeConfig) error {
	if rt == nil {
		return nil
	}
	if kind == KindData {
		if !isRuntimeEmpty(*rt) {
			return fmt.Errorf("%w: data layer must not declare runtime config", ErrPolicyViolation)
		}
		return nil
	}
	if kind == KindTool {
		if rt.Workdir != "" {
			return fmt.Errorf("%w: tool layer must not set runtime.workdir", ErrPolicyViolation)
		}
		if rt.User != "" {
			return fmt.Errorf("%w: tool layer must not set runtime.user", ErrPolicyViolation)
		}
	}
	for _, p := range rt.Path {
		if !isCanonicalAbsPOSIXPath(p) {
			return fmt.Errorf("%w: runtime.path entry %q must be a canonical absolute POSIX path", ErrPolicyViolation, p)
		}
		if kind == KindTool && !hasPathPrefix(p, prefix) {
			return fmt.Errorf("%w: tool runtime.path entry %q must reside beneath prefix %q", ErrPolicyViolation, p, prefix)
		}
	}
	for k, v := range rt.Env {
		if !envKeyPattern.MatchString(k) {
			return fmt.Errorf("%w: invalid runtime.env key %q", ErrInvalidInput, k)
		}
		if strings.IndexByte(v, 0) >= 0 || !utf8.ValidString(v) {
			return fmt.Errorf("%w: invalid runtime.env value for %q", ErrInvalidInput, k)
		}
		if kind == KindTool && k == "PATH" {
			return fmt.Errorf("%w: tool layer must not set PATH in runtime.env; use runtime.path", ErrPolicyViolation)
		}
	}
	if rt.Workdir != "" && !isCanonicalAbsPOSIXPath(rt.Workdir) {
		return fmt.Errorf("%w: runtime.workdir %q must be a canonical absolute POSIX path", ErrInvalidInput, rt.Workdir)
	}
	if rt.User != "" && (strings.IndexByte(rt.User, 0) >= 0 || !utf8.ValidString(rt.User)) {
		return fmt.Errorf("%w: invalid runtime.user", ErrInvalidInput)
	}
	return nil
}

func validateProvenance(prov *Provenance) error {
	if prov == nil {
		return nil
	}
	switch prov.Source {
	case "", ProvenanceSourcePack, ProvenanceSourceExtract, ProvenanceSourceImport:
	default:
		return fmt.Errorf("%w: invalid provenance.source %q", ErrInvalidInput, prov.Source)
	}
	switch prov.ExtractMode {
	case "", ExtractModeWhole, ExtractModeSubpath, ExtractModeDiff:
	default:
		return fmt.Errorf("%w: invalid provenance.extract_mode %q", ErrInvalidInput, prov.ExtractMode)
	}
	if prov.CreatedAt != "" {
		if _, err := time.Parse(time.RFC3339, prov.CreatedAt); err != nil {
			return fmt.Errorf("%w: invalid provenance.created_at %q: %w", ErrInvalidInput, prov.CreatedAt, err)
		}
	}
	return nil
}

func CheckABICompatibility(rootfsABI, toolABI ABI) error {
	switch toolABI {
	case ABIStatic, ABIAny:
		return nil
	case ABIGlibc:
		if rootfsABI == ABIGlibc {
			return nil
		}
		return fmt.Errorf("%w: glibc tool is incompatible with rootfs ABI %q", ErrIncompatible, rootfsABI)
	case ABIMusl:
		if rootfsABI == ABIMusl {
			return nil
		}
		return fmt.Errorf("%w: musl tool is incompatible with rootfs ABI %q", ErrIncompatible, rootfsABI)
	default:
		return fmt.Errorf("%w: unsupported tool ABI %q", ErrIncompatible, toolABI)
	}
}

func ValidateStack(entries []StackEntry, platform Platform, envOverrides map[string]string) (ValidatedStack, error) {
	if len(entries) == 0 {
		return ValidatedStack{}, fmt.Errorf("%w: layer stack must not be empty", ErrInvalidInput)
	}
	for k, v := range envOverrides {
		if !envKeyPattern.MatchString(k) {
			return ValidatedStack{}, fmt.Errorf("%w: invalid env override key %q", ErrInvalidInput, k)
		}
		if strings.IndexByte(v, 0) >= 0 || !utf8.ValidString(v) {
			return ValidatedStack{}, fmt.Errorf("%w: invalid env override value for %q", ErrInvalidInput, k)
		}
	}

	targetOS := strings.TrimSpace(platform.OS)
	targetArch := strings.TrimSpace(platform.Arch)
	if targetOS != "" && targetOS != "any" && !isValidCompatOS(targetOS) {
		return ValidatedStack{}, fmt.Errorf("%w: invalid target platform os %q", ErrInvalidInput, targetOS)
	}
	if targetArch != "" && targetArch != "any" && !isValidCompatArch(targetArch) {
		return ValidatedStack{}, fmt.Errorf("%w: invalid target platform arch %q", ErrInvalidInput, targetArch)
	}

	validated := make([]ValidatedStackEntry, len(entries))
	rootfsEndIdx := -1
	seenNonRootfs := false
	hasTool := false
	var rootfsABI ABI

	for i, e := range entries {
		cfg := e.Config
		if err := ValidateConfig(&cfg); err != nil {
			return ValidatedStack{}, fmt.Errorf("layer %d (%s): %w", i, e.Ref, err)
		}
		mountPath := e.MountPath
		strategy := e.Strategy

		switch cfg.Kind {
		case KindRootfs:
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
		case KindTool:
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
		case KindData:
			seenNonRootfs = true
			if mountPath == "" {
				mountPath = cfg.Prefix
			} else if err := ValidateDataPrefix(mountPath); err != nil {
				return ValidatedStack{}, fmt.Errorf("data layer %q mount_path: %w", e.Ref, err)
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

		validated[i] = ValidatedStackEntry{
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
		if rootfsABI == "" || rootfsABI == ABIAny {
			needsABICheck = true
		} else {
			for _, e := range validated[rootfsEndIdx+1:] {
				if e.Config.Kind != KindTool {
					continue
				}
				if err := CheckABICompatibility(rootfsABI, e.Config.Compat.ABI); err != nil {
					return ValidatedStack{}, fmt.Errorf("layer %q: %w", e.Ref, err)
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

func mergeRuntime(entries []ValidatedStackEntry, rootfsEndIdx int, envOverrides map[string]string) (RuntimeConfig, error) {
	var out RuntimeConfig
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
			basePaths = splitPathEnv(DefaultRootfsPath)
		}
	}

	for _, e := range entries[rootfsEndIdx+1:] {
		if e.Config.Kind != KindTool || e.Config.Runtime == nil {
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
				return RuntimeConfig{}, fmt.Errorf("%w: env variable %q conflict (%q vs %q from layer %q)", ErrConflict, k, existing, v, e.Ref)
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

func isValidKind(k Kind) bool {
	return k == KindRootfs || k == KindTool || k == KindData
}

func isValidCompatOS(osName string) bool {
	return osName == "linux" || osName == "any"
}

func isValidCompatArch(arch string) bool {
	return arch == "amd64" || arch == "arm64" || arch == "any"
}

func isExplicitRootfsABI(a ABI) bool {
	return a == ABIGlibc || a == ABIMusl || a == ABIStatic
}

func isKnownDetectedABI(a ABI) bool {
	return a == ABIGlibc || a == ABIMusl || a == ABIUnknown
}

func isCanonicalAbsPOSIXPath(p string) bool {
	if len(p) == 0 || !utf8.ValidString(p) || strings.IndexByte(p, 0) >= 0 {
		return false
	}
	if p[0] != '/' {
		return false
	}
	if p == "/" {
		return true
	}
	if strings.HasSuffix(p, "/") {
		return false
	}
	return path.Clean(p) == p
}

func hasPathPrefix(p, prefix string) bool {
	if prefix == "/" {
		return strings.HasPrefix(p, "/")
	}
	return p == prefix || strings.HasPrefix(p, prefix+"/")
}

func isStrictSubpath(p, base string) bool {
	return strings.HasPrefix(p, base+"/") && len(p) > len(base)+1
}

func isRuntimeEmpty(rt RuntimeConfig) bool {
	return len(rt.Path) == 0 && len(rt.Env) == 0 && rt.Workdir == "" && rt.User == ""
}

func cloneRuntimeConfig(rt RuntimeConfig) RuntimeConfig {
	out := RuntimeConfig{
		Workdir: rt.Workdir,
		User:    rt.User,
	}
	if len(rt.Path) > 0 {
		out.Path = slices.Clone(rt.Path)
	}
	if len(rt.Env) > 0 {
		out.Env = maps.Clone(rt.Env)
	}
	return out
}
