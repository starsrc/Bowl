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
	"slices"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

type PackDirOptions struct {
	Dir         string
	Config      Config
	BaseLayers  []ocispec.Descriptor
	BaseDiffIDs []digest.Digest
	Compression string
	Annotations map[string]string
	Ref         string
	CreatedAt   time.Time
}

type fileMeta struct {
	uid      uint32
	gid      uint32
	dev      uint64
	ino      uint64
	nlink    uint64
	devMajor int64
	devMinor int64
	xattrs   map[string][]byte
}

func (s *Store) PackDir(ctx context.Context, opts PackDirOptions) (ArtifactRecord, error) {
	cfg := opts.Config
	if !opts.CreatedAt.IsZero() {
		cfg.CreatedAt = opts.CreatedAt.UTC().Format(time.RFC3339)
	} else if cfg.CreatedAt == "" {
		cfg.CreatedAt = time.Now().UTC().Format(time.RFC3339)
	}
	if err := ValidateConfig(&cfg); err != nil {
		return ArtifactRecord{}, err
	}

	compression := opts.Compression
	if compression == "" {
		compression = "zstd"
	}
	if compression != "zstd" && compression != "gzip" {
		return ArtifactRecord{}, fmt.Errorf("%w: unsupported compression %q", ErrInvalidInput, compression)
	}
	if len(opts.BaseLayers) > 0 && cfg.Kind != KindRootfs {
		return ArtifactRecord{}, fmt.Errorf("%w: BaseLayers is only supported for rootfs layers", ErrInvalidInput)
	}
	if len(opts.BaseDiffIDs) > 0 && len(opts.BaseDiffIDs) != len(opts.BaseLayers) {
		return ArtifactRecord{}, fmt.Errorf("%w: BaseDiffIDs length %d != BaseLayers length %d", ErrInvalidInput, len(opts.BaseDiffIDs), len(opts.BaseLayers))
	}
	if opts.Ref != "" {
		if strings.HasPrefix(opts.Ref, CacheRefPrefix) {
			if len(opts.Ref) == len(CacheRefPrefix) || strings.TrimSpace(opts.Ref) != opts.Ref || strings.ContainsAny(opts.Ref, " \t\r\n\x00") {
				return ArtifactRecord{}, fmt.Errorf("%w: invalid cache ref %q", ErrInvalidInput, opts.Ref)
			}
		} else if err := ValidateUserRef(opts.Ref); err != nil {
			return ArtifactRecord{}, err
		}
	}

	var entries []TarEntry
	var detectedABI ABI
	if opts.Dir != "" {
		absRoot, err := filepath.Abs(opts.Dir)
		if err != nil {
			return ArtifactRecord{}, err
		}
		rootInfo, err := os.Stat(absRoot)
		if err != nil {
			return ArtifactRecord{}, err
		}
		if !rootInfo.IsDir() {
			return ArtifactRecord{}, fmt.Errorf("%w: %q is not a directory", ErrInvalidInput, opts.Dir)
		}

		type devIno struct{ dev, ino uint64 }
		hardlinks := make(map[devIno]string)

		if err := filepath.WalkDir(absRoot, func(fullPath string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if fullPath == absRoot {
				return nil
			}
			rel, err := filepath.Rel(absRoot, fullPath)
			if err != nil {
				return err
			}
			cleaned := path.Join("/", filepath.ToSlash(rel))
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
				meta, err := inspectFileMeta(fullPath)
				if err != nil {
					return err
				}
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
				entry = TarEntry{
					Path:    cleaned,
					Mode:    mode,
					ModTime: info.ModTime().UTC(),
					Xattrs:  meta.xattrs,
				}
				if cfg.Kind == KindRootfs {
					entry.UID = meta.uid
					entry.GID = meta.gid
				}
				switch {
				case fm.IsDir():
					entry.Kind = TarEntryDir
				case fm.IsRegular():
					if cfg.Kind == KindRootfs && meta.nlink > 1 {
						key := devIno{dev: meta.dev, ino: meta.ino}
						if first, ok := hardlinks[key]; ok {
							entry.Kind = TarEntryHardlink
							entry.LinkTarget = first
							break
						}
						hardlinks[key] = cleaned
					}
					entry.Kind = TarEntryRegular
					entry.Size = info.Size()
					entry.Open = func() (io.ReadCloser, error) { return os.Open(fullPath) }
				case fm&fs.ModeSymlink != 0:
					linkTarget, err := os.Readlink(fullPath)
					if err != nil {
						return err
					}
					entry.Kind = TarEntrySymlink
					entry.LinkTarget = linkTarget
				case fm&fs.ModeNamedPipe != 0:
					entry.Kind = TarEntryFIFO
				case fm&fs.ModeDevice != 0 && fm&fs.ModeCharDevice != 0:
					entry.Kind = TarEntryChar
					entry.DevMajor = meta.devMajor
					entry.DevMinor = meta.devMinor
				case fm&fs.ModeDevice != 0:
					entry.Kind = TarEntryBlock
					entry.DevMajor = meta.devMajor
					entry.DevMinor = meta.devMinor
				default:
					return fmt.Errorf("%w: unsupported file type on %q", ErrInvalidInput, cleaned)
				}
			}

			_, _, skip, err := EnforceEntryPolicy(cfg.Kind, cfg.Prefix, cfg.Prefix, cfg.Kind == KindData, entry)
			if err != nil {
				return err
			}
			if skip {
				return nil
			}
			if cfg.Kind == KindRootfs && (entry.Kind == TarEntryRegular || entry.Kind == TarEntrySymlink || entry.Kind == TarEntryHardlink) {
				if abi := DetectDynamicLinkerABI(cleaned); abi != "" {
					detectedABI = abi
				}
			}
			entries = append(entries, entry)
			return nil
		}); err != nil {
			return ArtifactRecord{}, err
		}
	}

	mediaType := MediaTypeLayerTarZstd
	if compression == "gzip" {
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
	diffID, err := WriteDeterministicTar(ctx, io.MultiWriter(tmp, digester.Hash()), compression, entries)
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

	ann := make(map[string]string, len(opts.Annotations)+3)
	maps.Copy(ann, opts.Annotations)
	if ann[ocispec.AnnotationTitle] == "" {
		ann[ocispec.AnnotationTitle] = cfg.Name
	}
	if ann[ocispec.AnnotationVersion] == "" {
		ann[ocispec.AnnotationVersion] = cfg.Version
	}
	if ann[ocispec.AnnotationCreated] == "" {
		ann[ocispec.AnnotationCreated] = cfg.CreatedAt
	}

	layers := append(slices.Clone(opts.BaseLayers), layerDesc)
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
		diffIDs:         opts.BaseDiffIDs,
	}

	var finalABI ABI
	if cfg.Kind == KindRootfs && (cfg.Compat.ABI == "" || cfg.Compat.ABI == ABIAny) {
		if detectedABI != "" {
			finalABI = detectedABI
		} else if len(opts.BaseLayers) == 0 {
			finalABI = ABIUnknown
		}
	}
	return s.recordArtifact(ctx, parsed, opts.Ref, finalABI, map[digest.Digest]digest.Digest{layerDesc.Digest: diffID})
}
