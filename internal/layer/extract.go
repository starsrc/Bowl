package layer

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/volume"
)

type ExtractOptions struct {
	VolumeID    volume.VolumeID
	Ref         string
	BaseRef     string
	Mode        ExtractMode
	Subpath     string
	Kind        Kind
	Name        string
	Version     string
	Prefix      string
	Compat      Compat
	Runtime     *RuntimeConfig
	Annotations map[string]string
	Compression string
	TargetRef   string
	CreatedAt   time.Time
}

func (s *Store) Extract(ctx context.Context, opts ExtractOptions) (ArtifactRecord, error) {
	if ctx == nil {
		return ArtifactRecord{}, ErrNilContext
	}
	if s.volumes == nil {
		return ArtifactRecord{}, fmt.Errorf("%w: volume backend is not configured", ErrInvalidInput)
	}
	if err := volume.ValidateVolumeID(opts.VolumeID); err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if strings.TrimSpace(opts.Ref) == "" {
		return ArtifactRecord{}, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}

	mode := opts.Mode
	if mode == "" {
		mode = ExtractModeWhole
	}
	switch mode {
	case ExtractModeWhole:
	case ExtractModeSubpath:
		if !isCanonicalAbsPOSIXPath(opts.Subpath) || opts.Subpath == "/" {
			return ArtifactRecord{}, fmt.Errorf("%w: subpath must be a canonical non-root absolute path", ErrInvalidInput)
		}
	case ExtractModeDiff:
		if strings.TrimSpace(opts.BaseRef) == "" {
			return ArtifactRecord{}, fmt.Errorf("%w: diff extract requires BaseRef", ErrInvalidInput)
		}
		if opts.Subpath != "" && !isCanonicalAbsPOSIXPath(opts.Subpath) {
			return ArtifactRecord{}, fmt.Errorf("%w: invalid subpath %q", ErrInvalidInput, opts.Subpath)
		}
	default:
		return ArtifactRecord{}, fmt.Errorf("%w: invalid extract mode %q", ErrInvalidInput, mode)
	}

	kind := opts.Kind
	prefix := opts.Prefix
	switch mode {
	case ExtractModeWhole:
		if kind == "" {
			kind = KindRootfs
		}
		if prefix == "" && kind == KindRootfs {
			prefix = "/"
		}
	case ExtractModeSubpath:
		if prefix == "" {
			prefix = opts.Subpath
		}
		if kind == "" {
			if ValidateToolPrefix(prefix) == nil {
				kind = KindTool
			} else {
				kind = KindData
			}
		}
	case ExtractModeDiff:
		if kind == "" {
			if opts.Subpath != "" && opts.Subpath != "/" {
				kind = KindData
			} else {
				kind = KindRootfs
			}
		}
		if prefix == "" {
			if kind == KindRootfs {
				prefix = "/"
			} else {
				prefix = opts.Subpath
			}
		}
	}

	compat := opts.Compat
	if kind == KindRootfs {
		if compat.OS == "" {
			compat.OS = "linux"
		}
		if compat.Arch == "" {
			compat.Arch = "amd64"
		}
		if compat.ABI == "" {
			compat.ABI = ABIAny
		}
	}

	createdAt := opts.CreatedAt.UTC()
	if createdAt.IsZero() {
		createdAt = s.now().UTC()
	}

	cfg := Config{
		Schema:  SchemaVersion,
		Kind:    kind,
		Name:    opts.Name,
		Version: opts.Version,
		Prefix:  prefix,
		Compat:  compat,
		Runtime: opts.Runtime,
	}
	if err := ValidateConfig(&cfg); err != nil {
		return ArtifactRecord{}, err
	}

	compression := opts.Compression
	if compression == "" {
		compression = "zstd"
	}
	if _, err := compressionToMediaType(compression); err != nil {
		return ArtifactRecord{}, err
	}

	strategy := StrategyStrict
	if mode == ExtractModeDiff && cfg.Kind == KindData {
		strategy = StrategyPatch
	}
	sanitizeOpts := SanitizeOptionsForLayer(cfg.Kind, cfg.Prefix, cfg.Prefix, strategy)

	var entries []PackEntry
	var detectedABI ABI
	if cfg.Kind == KindRootfs {
		detectedABI = ABIUnknown
	}

	exportRes, err := s.volumes.ExportTree(ctx, ExportTreeRequest{
		VolumeID: opts.VolumeID,
		Ref:      opts.Ref,
		BaseRef:  opts.BaseRef,
		Mode:     mode,
		Subpath:  opts.Subpath,
	}, func(ee ExportedEntry) error {
		cleaned, err := cleanTarPath(ee.Path)
		if err != nil {
			return err
		}
		if ee.OpaqueDir {
			if !sanitizeOpts.AllowWhiteouts {
				return fmt.Errorf("%w: opaque whiteout on %q is forbidden for %s layer", ErrPolicyViolation, cleaned, cfg.Kind)
			}
			if !hasPathPrefix(cleaned, sanitizeOpts.SourcePrefix) {
				return fmt.Errorf("%w: opaque whiteout %q escapes prefix %q", ErrPolicyViolation, cleaned, sanitizeOpts.SourcePrefix)
			}
			entries = append(entries, PackEntry{
				Path:    cleaned,
				Kind:    TarEntryOpaqueDir,
				Mode:    0o644,
				ModTime: ee.Attr.Mtime.UTC(),
			})
			return nil
		}
		if ee.Whiteout {
			if !sanitizeOpts.AllowWhiteouts {
				return fmt.Errorf("%w: whiteout on %q is forbidden for %s layer", ErrPolicyViolation, cleaned, cfg.Kind)
			}
			if !hasPathPrefix(cleaned, sanitizeOpts.SourcePrefix) {
				return fmt.Errorf("%w: whiteout %q escapes prefix %q", ErrPolicyViolation, cleaned, sanitizeOpts.SourcePrefix)
			}
			entries = append(entries, PackEntry{
				Path:    cleaned,
				Kind:    TarEntryWhiteout,
				Mode:    0o644,
				ModTime: ee.Attr.Mtime.UTC(),
			})
			return nil
		}

		if sanitizeOpts.SourcePrefix != "/" && isStrictAncestor(cleaned, sanitizeOpts.SourcePrefix) {
			if ee.Attr.Kind != volume.EntryKindDir {
				return fmt.Errorf("%w: non-directory entry %q outside prefix %q", ErrPolicyViolation, cleaned, sanitizeOpts.SourcePrefix)
			}
			return nil
		}
		if !hasPathPrefix(cleaned, sanitizeOpts.SourcePrefix) {
			return fmt.Errorf("%w: exported entry %q escapes prefix %q", ErrPolicyViolation, cleaned, sanitizeOpts.SourcePrefix)
		}

		modeBits := ee.Attr.Mode & 0o7777
		if sanitizeOpts.RejectSetID && (modeBits&(0o4000|0o2000)) != 0 {
			return fmt.Errorf("%w: entry %q has forbidden setuid/setgid mode %04o", ErrPolicyViolation, cleaned, modeBits)
		}

		pe := PackEntry{
			Path:    cleaned,
			Mode:    modeBits,
			UID:     ee.Attr.UID,
			GID:     ee.Attr.GID,
			Size:    ee.Attr.Size,
			ModTime: ee.Attr.Mtime.UTC(),
			Xattrs:  ee.Xattrs,
		}

		if ee.HardlinkPath != "" {
			linkClean, err := cleanTarPath(ee.HardlinkPath)
			if err != nil {
				return err
			}
			if !hasPathPrefix(linkClean, sanitizeOpts.SourcePrefix) {
				return fmt.Errorf("%w: hardlink target %q escapes prefix %q", ErrPolicyViolation, linkClean, sanitizeOpts.SourcePrefix)
			}
			pe.Kind = TarEntryHardlink
			pe.LinkTarget = linkClean
			pe.Size = 0
		} else {
			switch ee.Attr.Kind {
			case volume.EntryKindRegular:
				pe.Kind = TarEntryRegular
				pe.Open = ee.Open
			case volume.EntryKindDir:
				pe.Kind = TarEntryDir
				pe.Size = 0
			case volume.EntryKindSymlink:
				pe.Kind = TarEntrySymlink
				pe.LinkTarget = ee.SymlinkTarget
				pe.Size = 0
			case volume.EntryKindFIFO:
				pe.Kind = TarEntryFIFO
				pe.Size = 0
			case volume.EntryKindChar:
				if sanitizeOpts.RejectDeviceNodes {
					return fmt.Errorf("%w: char device %q is forbidden for %s layer", ErrPolicyViolation, cleaned, cfg.Kind)
				}
				pe.Kind = TarEntryChar
				pe.DevMajor, pe.DevMinor = splitLinuxRdev(ee.Attr.Rdev)
				pe.Size = 0
			case volume.EntryKindBlock:
				if sanitizeOpts.RejectDeviceNodes {
					return fmt.Errorf("%w: block device %q is forbidden for %s layer", ErrPolicyViolation, cleaned, cfg.Kind)
				}
				pe.Kind = TarEntryBlock
				pe.DevMajor, pe.DevMinor = splitLinuxRdev(ee.Attr.Rdev)
				pe.Size = 0
			default:
				return fmt.Errorf("%w: unsupported exported entry kind %v on %q", ErrInvalidInput, ee.Attr.Kind, cleaned)
			}
		}

		if cfg.Kind == KindRootfs && (pe.Kind == TarEntryRegular || pe.Kind == TarEntrySymlink || pe.Kind == TarEntryHardlink) {
			if abi := DetectDynamicLinkerABI(cleaned); abi != "" {
				detectedABI = abi
			}
		}
		entries = append(entries, pe)
		return nil
	})
	if err != nil {
		return ArtifactRecord{}, err
	}

	blobDigest, blobSize, mediaType, diffID, err := s.writeBlobTar(ctx, compression, entries)
	if err != nil {
		return ArtifactRecord{}, err
	}

	prov := &Provenance{
		Source:         ProvenanceSourceExtract,
		FromVolume:     string(opts.VolumeID),
		FromCommit:     exportRes.CommitID,
		FromBaseCommit: exportRes.BaseCommitID,
		ExtractMode:    mode,
		Subpath:        opts.Subpath,
		CreatedAt:      createdAt.Format(time.RFC3339),
	}
	if prov.FromCommit == "" {
		prov.FromCommit = opts.Ref
	}
	if mode == ExtractModeDiff && prov.FromBaseCommit == "" {
		prov.FromBaseCommit = opts.BaseRef
	}
	cfg.Provenance = prov

	layerDesc := ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    blobDigest,
		Size:      blobSize,
	}
	packed, err := PackArtifactManifest(ctx, s.blobs, cfg, []ocispec.Descriptor{layerDesc}, opts.Annotations)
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

	targetRef := strings.TrimSpace(opts.TargetRef)
	if targetRef == "" {
		targetRef = fmt.Sprintf("local://%s:%s", cfg.Name, cfg.Version)
	}
	var finalABI ABI
	if cfg.Kind == KindRootfs && (cfg.Compat.ABI == "" || cfg.Compat.ABI == ABIAny) {
		finalABI = detectedABI
	}
	return s.RecordArtifact(ctx, parsed, targetRef, finalABI, map[digest.Digest]digest.Digest{
		blobDigest: diffID,
	})
}

func splitLinuxRdev(rdev uint64) (major int64, minor int64) {
	major = int64(((rdev >> 8) & 0xfff) | ((rdev >> 32) &^ uint64(0xfff)))
	minor = int64((rdev & 0xff) | ((rdev >> 12) &^ uint64(0xff)))
	return major, minor
}

func makeLinuxRdev(major, minor int64) uint64 {
	maj := uint64(major)
	min := uint64(minor)
	return ((maj & 0xfff) << 8) | ((maj &^ uint64(0xfff)) << 32) | (min & 0xff) | ((min &^ uint64(0xff)) << 12)
}
