package layer

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const DefaultManifestFilename = "bowl-layer.yaml"

type PackOptions struct {
	Dir          string
	ManifestPath string
	Ref          string
	CreatedAt    time.Time
}

func (s *Store) Pack(ctx context.Context, opts PackOptions) (ArtifactRecord, error) {
	if ctx == nil {
		return ArtifactRecord{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return ArtifactRecord{}, err
	}

	manifestPath := strings.TrimSpace(opts.ManifestPath)
	dir := strings.TrimSpace(opts.Dir)
	if manifestPath == "" {
		if dir == "" {
			return ArtifactRecord{}, fmt.Errorf("%w: Dir or ManifestPath must be set", ErrInvalidInput)
		}
		manifestPath = filepath.Join(dir, DefaultManifestFilename)
	}
	absManifest, err := filepath.Abs(manifestPath)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("layer: resolve manifest path: %w", err)
	}
	rawYAML, err := os.ReadFile(absManifest)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("layer: read %s: %w", absManifest, err)
	}
	spec, err := ParseBowlLayerYAML(rawYAML)
	if err != nil {
		return ArtifactRecord{}, err
	}

	manifestDir := filepath.Dir(absManifest)
	rootDir := spec.Root
	if !filepath.IsAbs(rootDir) {
		rootDir = filepath.Join(manifestDir, rootDir)
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("layer: resolve root dir: %w", err)
	}
	info, err := os.Stat(absRoot)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: stat root dir %s: %w", ErrInvalidInput, absRoot, err)
	}
	if !info.IsDir() {
		return ArtifactRecord{}, fmt.Errorf("%w: root %s is not a directory", ErrInvalidInput, absRoot)
	}

	createdAt := opts.CreatedAt.UTC()
	if createdAt.IsZero() {
		createdAt = s.now().UTC()
	}

	cfg := spec.ToConfig()
	cfg.Provenance = &Provenance{
		Source:    ProvenanceSourcePack,
		CreatedAt: createdAt.Format(time.RFC3339),
	}

	sanitizeOpts := SanitizeOptionsForLayer(cfg.Kind, cfg.Prefix, cfg.Prefix, StrategyStrict)
	entries, detectedABI, err := collectLocalPackEntries(absRoot, absManifest, cfg.Prefix, sanitizeOpts)
	if err != nil {
		return ArtifactRecord{}, err
	}

	blobDigest, blobSize, mediaType, diffID, err := s.writeBlobTar(ctx, spec.Compression, entries)
	if err != nil {
		return ArtifactRecord{}, err
	}

	layerDesc := ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    blobDigest,
		Size:      blobSize,
	}
	packed, err := PackArtifactManifest(ctx, s.blobs, cfg, []ocispec.Descriptor{layerDesc}, spec.Annotations)
	if err != nil {
		return ArtifactRecord{}, err
	}

	parsed := ParsedArtifact{
		ManifestDigest:  packed.ManifestDesc.Digest,
		ManifestSize:    packed.ManifestDesc.Size,
		MediaType:       MediaTypeOCIImageManifest,
		ArtifactType:    MediaTypeBowlLayerArtifact,
		ConfigDigest:    packed.ConfigDesc.Digest,
		ConfigMediaType: MediaTypeBowlLayerConfig,
		Config:          packed.Config,
		Layers:          packed.Layers,
		Annotations:     packed.Manifest.Annotations,
	}

	ref := strings.TrimSpace(opts.Ref)
	if ref == "" {
		ref = fmt.Sprintf("local://%s:%s", cfg.Name, cfg.Version)
	}
	var finalABI ABI
	if cfg.Kind == KindRootfs && (cfg.Compat.ABI == "" || cfg.Compat.ABI == ABIAny) {
		finalABI = detectedABI
	}
	return s.RecordArtifact(ctx, parsed, ref, finalABI, map[digest.Digest]digest.Digest{
		blobDigest: diffID,
	})
}

func collectLocalPackEntries(
	absRoot string,
	absManifest string,
	prefix string,
	opts SanitizeOptions,
) ([]PackEntry, ABI, error) {
	var entries []PackEntry
	var detectedABI ABI
	if opts.Kind == KindRootfs {
		detectedABI = ABIUnknown
	}

	if prefix != "/" {
		rootInfo, err := os.Lstat(absRoot)
		if err != nil {
			return nil, "", err
		}
		entries = append(entries, PackEntry{
			Path:    prefix,
			Kind:    TarEntryDir,
			Mode:    uint32(rootInfo.Mode().Perm()),
			ModTime: rootInfo.ModTime().UTC(),
		})
	}

	err := walkDirNoFollow(absRoot, "", func(relSlash string, fullPath string, info fs.FileInfo) error {
		if fullPath == absManifest {
			return nil
		}
		var targetPath string
		if prefix == "/" {
			targetPath = "/" + relSlash
		} else {
			targetPath = path.Join(prefix, relSlash)
		}
		cleaned, err := cleanTarPath(targetPath)
		if err != nil {
			return err
		}
		base := path.Base(cleaned)
		if strings.HasPrefix(base, whiteoutPrefix) {
			if !opts.AllowWhiteouts {
				return fmt.Errorf("%w: whiteout file %q is forbidden for %s layer", ErrPolicyViolation, cleaned, opts.Kind)
			}
			if base == whiteoutOpaque {
				entries = append(entries, PackEntry{
					Path:    path.Dir(cleaned),
					Kind:    TarEntryOpaqueDir,
					Mode:    0o644,
					ModTime: info.ModTime().UTC(),
				})
				return nil
			}
			if strings.HasPrefix(base, whiteoutMetaPref) || base == whiteoutPrefix {
				return fmt.Errorf("%w: invalid whiteout marker %q", ErrPolicyViolation, cleaned)
			}
			entries = append(entries, PackEntry{
				Path:    path.Join(path.Dir(cleaned), strings.TrimPrefix(base, whiteoutPrefix)),
				Kind:    TarEntryWhiteout,
				Mode:    0o644,
				ModTime: info.ModTime().UTC(),
			})
			return nil
		}

		if !hasPathPrefix(cleaned, opts.SourcePrefix) {
			return fmt.Errorf("%w: entry %q escapes prefix %q", ErrPolicyViolation, cleaned, opts.SourcePrefix)
		}

		mode := fileModeToPOSIX(info.Mode())
		if opts.RejectSetID && (mode&(0o4000|0o2000)) != 0 {
			return fmt.Errorf("%w: entry %q has forbidden setuid/setgid mode %04o", ErrPolicyViolation, cleaned, mode)
		}

		fm := info.Mode()
		switch {
		case fm.IsDir():
			entries = append(entries, PackEntry{
				Path:    cleaned,
				Kind:    TarEntryDir,
				Mode:    mode,
				ModTime: info.ModTime().UTC(),
			})
		case fm.IsRegular():
			fp := fullPath
			entries = append(entries, PackEntry{
				Path:    cleaned,
				Kind:    TarEntryRegular,
				Mode:    mode,
				Size:    info.Size(),
				ModTime: info.ModTime().UTC(),
				Open: func() (io.ReadCloser, error) {
					return os.Open(fp)
				},
			})
			if opts.Kind == KindRootfs {
				if abi := DetectDynamicLinkerABI(cleaned); abi != "" {
					detectedABI = abi
				}
			}
		case fm&fs.ModeSymlink != 0:
			linkTarget, err := os.Readlink(fullPath)
			if err != nil {
				return err
			}
			entries = append(entries, PackEntry{
				Path:       cleaned,
				Kind:       TarEntrySymlink,
				Mode:       mode,
				LinkTarget: linkTarget,
				ModTime:    info.ModTime().UTC(),
			})
			if opts.Kind == KindRootfs {
				if abi := DetectDynamicLinkerABI(cleaned); abi != "" {
					detectedABI = abi
				}
			}
		case fm&fs.ModeNamedPipe != 0:
			entries = append(entries, PackEntry{
				Path:    cleaned,
				Kind:    TarEntryFIFO,
				Mode:    mode,
				ModTime: info.ModTime().UTC(),
			})
		case fm&fs.ModeDevice != 0:
			if opts.RejectDeviceNodes {
				return fmt.Errorf("%w: device node %q is forbidden for %s layer", ErrPolicyViolation, cleaned, opts.Kind)
			}
			kind := TarEntryBlock
			if fm&fs.ModeCharDevice != 0 {
				kind = TarEntryChar
			}
			entries = append(entries, PackEntry{
				Path:    cleaned,
				Kind:    kind,
				Mode:    mode,
				ModTime: info.ModTime().UTC(),
			})
		default:
			return fmt.Errorf("%w: unsupported file type on %q", ErrInvalidInput, cleaned)
		}
		return nil
	})
	if err != nil {
		return nil, "", err
	}
	return entries, detectedABI, nil
}

func walkDirNoFollow(rootDir, relDir string, fn func(relSlash, fullPath string, info fs.FileInfo) error) error {
	curDir := rootDir
	if relDir != "" {
		curDir = filepath.Join(rootDir, filepath.FromSlash(relDir))
	}
	dirEntries, err := os.ReadDir(curDir)
	if err != nil {
		return err
	}
	for _, de := range dirEntries {
		name := de.Name()
		full := filepath.Join(curDir, name)
		info, err := os.Lstat(full)
		if err != nil {
			return err
		}
		rel := name
		if relDir != "" {
			rel = relDir + "/" + name
		}
		if err := fn(rel, full, info); err != nil {
			return err
		}
		if info.Mode().IsDir() {
			if err := walkDirNoFollow(rootDir, rel, fn); err != nil {
				return err
			}
		}
	}
	return nil
}

func fileModeToPOSIX(m fs.FileMode) uint32 {
	out := uint32(m.Perm())
	if m&fs.ModeSetuid != 0 {
		out |= 0o4000
	}
	if m&fs.ModeSetgid != 0 {
		out |= 0o2000
	}
	if m&fs.ModeSticky != 0 {
		out |= 0o1000
	}
	return out
}
