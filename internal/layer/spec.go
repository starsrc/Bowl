package layer

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"runtime"
	"strings"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	SchemaVersion  = "bowl.layer/v1"
	CacheRefPrefix = "cache://"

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

var (
	ErrInvalidInput      = errors.New("layer: invalid input")
	ErrNotFound          = errors.New("layer: not found")
	ErrIntegrityMismatch = errors.New("layer: integrity mismatch")
	ErrPolicyViolation   = errors.New("layer: policy violation")
	ErrIncompatible      = errors.New("layer: incompatible")
	ErrConflict          = errors.New("layer: conflict")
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

type Compat struct {
	OS   string `json:"os"`
	Arch string `json:"arch"`
	ABI  ABI    `json:"abi,omitempty"`
}

type RuntimeConfig struct {
	Path    []string          `json:"path,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Workdir string            `json:"workdir,omitempty"`
	User    string            `json:"user,omitempty"`
}

type Config struct {
	Schema    string         `json:"schema"`
	Kind      Kind           `json:"kind"`
	Name      string         `json:"name"`
	Version   string         `json:"version"`
	Prefix    string         `json:"prefix"`
	Compat    Compat         `json:"compat"`
	Runtime   *RuntimeConfig `json:"runtime,omitempty"`
	CreatedAt string         `json:"created_at,omitempty"`
}

type Platform struct {
	OS   string `json:"os,omitempty"`
	Arch string `json:"arch,omitempty"`
}

var (
	layerNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	envKeyPattern    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

	forbiddenSystemRoots = []string{
		"/bin", "/sbin", "/usr", "/lib", "/lib32", "/lib64", "/libx32",
		"/etc", "/var", "/proc", "/sys", "/dev", "/run", "/boot", "/root", "/tmp",
	}
)

func DefaultPlatform() Platform {
	return Platform{OS: "linux", Arch: runtime.GOARCH}
}

func ValidateUserRef(ref string) error {
	if ref == "" || strings.TrimSpace(ref) != ref || strings.ContainsAny(ref, " \t\r\n\x00") {
		return fmt.Errorf("%w: invalid ref %q", ErrInvalidInput, ref)
	}
	if strings.HasPrefix(ref, "sha256:") {
		return fmt.Errorf("%w: ref %q must not start with sha256:", ErrInvalidInput, ref)
	}
	if strings.HasPrefix(ref, CacheRefPrefix) {
		return fmt.Errorf("%w: ref %q must not use reserved prefix %s", ErrInvalidInput, ref, CacheRefPrefix)
	}
	return nil
}

func ParseConfigJSON(raw []byte) (Config, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("%w: decode config json: %w", ErrInvalidInput, err)
	}
	if err := ValidateConfig(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func ValidateConfig(cfg *Config) error {
	if cfg.Schema != SchemaVersion {
		return fmt.Errorf("%w: unsupported schema %q", ErrInvalidInput, cfg.Schema)
	}
	if !layerNamePattern.MatchString(cfg.Name) || strings.Contains(cfg.Name, "..") {
		return fmt.Errorf("%w: invalid layer name %q", ErrInvalidInput, cfg.Name)
	}
	if cfg.Version == "" || strings.TrimSpace(cfg.Version) != cfg.Version {
		return fmt.Errorf("%w: invalid version %q", ErrInvalidInput, cfg.Version)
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
	default:
		return fmt.Errorf("%w: invalid kind %q", ErrInvalidInput, cfg.Kind)
	}

	if cfg.Compat.OS != "linux" && cfg.Compat.OS != "any" {
		return fmt.Errorf("%w: invalid compat.os %q", ErrInvalidInput, cfg.Compat.OS)
	}
	if cfg.Compat.Arch != "amd64" && cfg.Compat.Arch != "arm64" && cfg.Compat.Arch != "any" {
		return fmt.Errorf("%w: invalid compat.arch %q", ErrInvalidInput, cfg.Compat.Arch)
	}
	switch cfg.Kind {
	case KindTool:
		switch cfg.Compat.ABI {
		case ABIStatic, ABIGlibc, ABIMusl, ABIAny:
		default:
			return fmt.Errorf("%w: invalid tool compat.abi %q", ErrInvalidInput, cfg.Compat.ABI)
		}
	case KindData:
		if cfg.Compat.ABI != ABIAny {
			return fmt.Errorf("%w: data compat.abi must be any, got %q", ErrPolicyViolation, cfg.Compat.ABI)
		}
	case KindRootfs:
		switch cfg.Compat.ABI {
		case "", ABIAny, ABIStatic, ABIGlibc, ABIMusl, ABIUnknown:
		default:
			return fmt.Errorf("%w: invalid rootfs compat.abi %q", ErrInvalidInput, cfg.Compat.ABI)
		}
	}

	if rt := cfg.Runtime; rt != nil {
		if cfg.Kind == KindData {
			return fmt.Errorf("%w: data layer must not declare runtime config", ErrPolicyViolation)
		}
		if cfg.Kind == KindTool && (rt.Workdir != "" || rt.User != "") {
			return fmt.Errorf("%w: tool layer must not set runtime.workdir or runtime.user", ErrPolicyViolation)
		}
		for _, p := range rt.Path {
			if !isCanonicalAbsPOSIXPath(p) {
				return fmt.Errorf("%w: invalid runtime.path %q", ErrPolicyViolation, p)
			}
			if cfg.Kind == KindTool && !hasPathPrefix(p, cfg.Prefix) {
				return fmt.Errorf("%w: tool runtime.path %q escapes prefix %q", ErrPolicyViolation, p, cfg.Prefix)
			}
		}
		for k, v := range rt.Env {
			if err := ValidateEnvVar(k, v); err != nil {
				return err
			}
			if cfg.Kind == KindTool && k == "PATH" {
				return fmt.Errorf("%w: tool layer must not set PATH in runtime.env", ErrPolicyViolation)
			}
		}
		if rt.Workdir != "" && !isCanonicalAbsPOSIXPath(rt.Workdir) {
			return fmt.Errorf("%w: invalid runtime.workdir %q", ErrInvalidInput, rt.Workdir)
		}
	}
	return nil
}

func ValidateToolPrefix(prefix string) error {
	if !isCanonicalAbsPOSIXPath(prefix) ||
		(!strings.HasPrefix(prefix, "/opt/") && !strings.HasPrefix(prefix, "/usr/local/bowl/")) {
		return fmt.Errorf("%w: invalid tool prefix %q", ErrPolicyViolation, prefix)
	}
	return nil
}

func ValidateDataPrefix(prefix string) error {
	if !isCanonicalAbsPOSIXPath(prefix) || prefix == "/" {
		return fmt.Errorf("%w: invalid data prefix %q", ErrPolicyViolation, prefix)
	}
	if strings.HasPrefix(prefix, "/usr/local/bowl/") {
		return nil
	}
	for _, root := range forbiddenSystemRoots {
		if hasPathPrefix(prefix, root) {
			return fmt.Errorf("%w: data prefix %q targets forbidden system root %s", ErrPolicyViolation, prefix, root)
		}
	}
	return nil
}

func ValidateEnvVar(key, value string) error {
	if !envKeyPattern.MatchString(key) {
		return fmt.Errorf("%w: invalid env key %q", ErrInvalidInput, key)
	}
	if strings.IndexByte(value, 0) >= 0 {
		return fmt.Errorf("%w: invalid env value for %q", ErrInvalidInput, key)
	}
	return nil
}

func CheckABICompatibility(rootfsABI, toolABI ABI) error {
	switch toolABI {
	case ABIStatic, ABIAny:
		return nil
	case ABIGlibc, ABIMusl:
		if rootfsABI == toolABI {
			return nil
		}
	}
	return fmt.Errorf("%w: tool ABI %q is incompatible with rootfs ABI %q", ErrIncompatible, toolABI, rootfsABI)
}

func isCanonicalAbsPOSIXPath(p string) bool {
	return p == "/" || (len(p) > 0 && p[0] == '/' && !strings.HasSuffix(p, "/") && path.Clean(p) == p)
}

func hasPathPrefix(p, prefix string) bool {
	return (prefix == "/" && strings.HasPrefix(p, "/")) || p == prefix || strings.HasPrefix(p, prefix+"/")
}
