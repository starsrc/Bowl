package layer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

type PackOptions struct {
	Dir          string
	ManifestPath string
	Ref          string
	CreatedAt    time.Time
}

func (s *Store) Pack(ctx context.Context, opts PackOptions) (ArtifactRecord, error) {
	manifestPath := strings.TrimSpace(opts.ManifestPath)
	if manifestPath == "" {
		manifestPath = filepath.Join(opts.Dir, "bowl-layer.yaml")
	}
	absManifest, err := filepath.Abs(manifestPath)
	if err != nil {
		return ArtifactRecord{}, err
	}
	rawYAML, err := os.ReadFile(absManifest)
	if err != nil {
		return ArtifactRecord{}, err
	}
	spec, err := ParseBowlLayerYAML(rawYAML)
	if err != nil {
		return ArtifactRecord{}, err
	}

	rootDir := spec.Root
	if !filepath.IsAbs(rootDir) {
		rootDir = filepath.Join(filepath.Dir(absManifest), rootDir)
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return ArtifactRecord{}, err
	}
	rootInfo, err := os.Stat(absRoot)
	if err != nil {
		return ArtifactRecord{}, err
	}

	createdAt := opts.CreatedAt.UTC()
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	cfg := spec.toConfig()
	cfg.CreatedAt = createdAt.Format(time.RFC3339)

	var entries []TarEntry
	var detectedABI ABI
	if cfg.Kind == KindRootfs {
		detectedABI = ABIUnknown
	}
	if cfg.Prefix != "/" {
		entries = append(entries, TarEntry{
			Path:    cfg.Prefix,
			Kind:    TarEntryDir,
			Mode:    uint32(rootInfo.Mode().Perm()),
			ModTime: rootInfo.ModTime().UTC(),
		})
	}

	if err := filepath.WalkDir(absRoot, func(fullPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if fullPath == absRoot || fullPath == absManifest {
			return nil
		}
		rel, err := filepath.Rel(absRoot, fullPath)
		if err != nil {
			return err
		}
		cleaned := path.Join(cfg.Prefix, filepath.ToSlash(rel))
		info, err := d.Info()
		if err != nil {
			return err
		}

		whKind, whTarget, isWhiteout, err := parseWhiteoutPath(cleaned)
		if err != nil {
			return err
		}
		var entry TarEntry
		if isWhiteout {
			entry = TarEntry{Path: whTarget, Kind: whKind, Mode: 0o644, ModTime: info.ModTime().UTC()}
		} else {
			fm := info.Mode()
			mode := uint32(fm.Perm())
			if fm&fs.ModeSetuid != 0 {
				mode |= 0o4000
			}
			if fm&fs.ModeSetgid != 0 {
				mode |= 0o2000
			}
			if fm&fs.ModeSticky != 0 {
				mode |= 0o1000
			}
			switch {
			case fm.IsDir():
				entry = TarEntry{Path: cleaned, Kind: TarEntryDir, Mode: mode, ModTime: info.ModTime().UTC()}
			case fm.IsRegular():
				fp := fullPath
				entry = TarEntry{
					Path:    cleaned,
					Kind:    TarEntryRegular,
					Mode:    mode,
					Size:    info.Size(),
					ModTime: info.ModTime().UTC(),
					Open:    func() (io.ReadCloser, error) { return os.Open(fp) },
				}
			case fm&fs.ModeSymlink != 0:
				linkTarget, err := os.Readlink(fullPath)
				if err != nil {
					return err
				}
				entry = TarEntry{Path: cleaned, Kind: TarEntrySymlink, Mode: mode, LinkTarget: linkTarget, ModTime: info.ModTime().UTC()}
			default:
				return fmt.Errorf("%w: unsupported file type on %q", ErrInvalidInput, cleaned)
			}
		}

		if _, _, _, err := EnforceEntryPolicy(cfg.Kind, cfg.Prefix, cfg.Prefix, false, entry); err != nil {
			return err
		}
		if cfg.Kind == KindRootfs && (entry.Kind == TarEntryRegular || entry.Kind == TarEntrySymlink) {
			if abi := DetectDynamicLinkerABI(cleaned); abi != "" {
				detectedABI = abi
			}
		}
		entries = append(entries, entry)
		return nil
	}); err != nil {
		return ArtifactRecord{}, err
	}

	mediaType := MediaTypeLayerTarZstd
	if spec.Compression == "gzip" {
		mediaType = MediaTypeLayerTarGzip
	}

	tmp, err := os.CreateTemp(s.ingestDir, "tar_*")
	if err != nil {
		return ArtifactRecord{}, err
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}()

	digester := digest.SHA256.Digester()
	diffID, err := WriteDeterministicTar(ctx, io.MultiWriter(tmp, digester.Hash()), spec.Compression, entries)
	if err != nil {
		return ArtifactRecord{}, err
	}
	size, err := tmp.Seek(0, io.SeekCurrent)
	if err != nil {
		return ArtifactRecord{}, err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return ArtifactRecord{}, err
	}

	layerDesc := ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    digester.Digest(),
		Size:      size,
	}
	if err := s.putBlobVerified(ctx, layerDesc, tmp); err != nil {
		return ArtifactRecord{}, err
	}

	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		return ArtifactRecord{}, err
	}
	cfgDesc := ocispec.Descriptor{
		MediaType: MediaTypeBowlLayerConfig,
		Digest:    digest.FromBytes(cfgBytes),
		Size:      int64(len(cfgBytes)),
	}
	if err := s.putBlobVerified(ctx, cfgDesc, bytes.NewReader(cfgBytes)); err != nil {
		return ArtifactRecord{}, err
	}

	ann := make(map[string]string, len(spec.Annotations)+3)
	maps.Copy(ann, spec.Annotations)
	if ann[ocispec.AnnotationTitle] == "" {
		ann[ocispec.AnnotationTitle] = cfg.Name
	}
	if ann[ocispec.AnnotationVersion] == "" {
		ann[ocispec.AnnotationVersion] = cfg.Version
	}
	if ann[ocispec.AnnotationCreated] == "" {
		ann[ocispec.AnnotationCreated] = cfg.CreatedAt
	}

	layers := []ocispec.Descriptor{layerDesc}
	manifestBytes, err := json.Marshal(ocispec.Manifest{
		Versioned:    specs.Versioned{SchemaVersion: 2},
		MediaType:    MediaTypeOCIImageManifest,
		ArtifactType: MediaTypeBowlLayerArtifact,
		Config:       cfgDesc,
		Layers:       layers,
		Annotations:  ann,
	})
	if err != nil {
		return ArtifactRecord{}, err
	}
	manifestDesc := ocispec.Descriptor{
		MediaType: MediaTypeOCIImageManifest,
		Digest:    digest.FromBytes(manifestBytes),
		Size:      int64(len(manifestBytes)),
	}
	if err := s.putBlobVerified(ctx, manifestDesc, bytes.NewReader(manifestBytes)); err != nil {
		return ArtifactRecord{}, err
	}

	parsed := parsedArtifact{
		manifestDigest:  manifestDesc.Digest,
		manifestSize:    manifestDesc.Size,
		mediaType:       MediaTypeOCIImageManifest,
		artifactType:    MediaTypeBowlLayerArtifact,
		configDigest:    cfgDesc.Digest,
		configMediaType: MediaTypeBowlLayerConfig,
		configSize:      cfgDesc.Size,
		config:          cfg,
		layers:          layers,
	}

	ref := strings.TrimSpace(opts.Ref)
	if ref == "" {
		ref = fmt.Sprintf("local://%s:%s", cfg.Name, cfg.Version)
	}
	var finalABI ABI
	if cfg.Kind == KindRootfs && (cfg.Compat.ABI == "" || cfg.Compat.ABI == ABIAny) {
		finalABI = detectedABI
	}
	return s.recordArtifact(ctx, parsed, ref, finalABI, map[digest.Digest]digest.Digest{layerDesc.Digest: diffID})
}
