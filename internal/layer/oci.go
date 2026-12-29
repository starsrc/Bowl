package layer

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/oci"
)

const (
	maxManifestBytes = 4 << 20
	maxIndexBytes    = 4 << 20
)

type PackedArtifact struct {
	ManifestDesc ocispec.Descriptor
	ConfigDesc   ocispec.Descriptor
	Manifest     ocispec.Manifest
	Config       Config
	Layers       []ocispec.Descriptor
}

type ParsedArtifact struct {
	ManifestDigest  digest.Digest
	ManifestSize    int64
	MediaType       string
	ArtifactType    string
	ConfigDigest    digest.Digest
	ConfigMediaType string
	Config          Config
	Layers          []ocispec.Descriptor
	Annotations     map[string]string
	DiffIDs         []digest.Digest
}

type ImportedLayout struct {
	Artifact   ParsedArtifact
	RefName    string
	RootDigest digest.Digest
}

func PackArtifactManifest(
	ctx context.Context,
	blobs *BlobStore,
	cfg Config,
	layers []ocispec.Descriptor,
	annotations map[string]string,
) (PackedArtifact, error) {
	if ctx == nil {
		return PackedArtifact{}, ErrNilContext
	}
	if blobs == nil {
		return PackedArtifact{}, fmt.Errorf("%w: blob store must not be nil", ErrInvalidInput)
	}
	if err := ValidateConfig(&cfg); err != nil {
		return PackedArtifact{}, err
	}
	if len(layers) == 0 {
		return PackedArtifact{}, fmt.Errorf("%w: artifact manifest requires at least one layer", ErrInvalidInput)
	}
	for i, l := range layers {
		if err := validateSHA256Digest(l.Digest); err != nil {
			return PackedArtifact{}, fmt.Errorf("layer %d: %w", i, err)
		}
		if l.Size < 0 {
			return PackedArtifact{}, fmt.Errorf("%w: layer %d has negative size", ErrInvalidInput, i)
		}
		if l.MediaType != MediaTypeLayerTarZstd && l.MediaType != MediaTypeLayerTarGzip {
			return PackedArtifact{}, fmt.Errorf("%w: unsupported packed layer mediaType %q", ErrInvalidInput, l.MediaType)
		}
	}

	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		return PackedArtifact{}, fmt.Errorf("layer: marshal config: %w", err)
	}
	cfgDesc, err := blobs.PutBytes(ctx, MediaTypeBowlLayerConfig, cfgBytes)
	if err != nil {
		return PackedArtifact{}, err
	}

	ann := make(map[string]string, len(annotations)+3)
	maps.Copy(ann, annotations)
	if ann[ocispec.AnnotationTitle] == "" {
		ann[ocispec.AnnotationTitle] = cfg.Name
	}
	if ann[ocispec.AnnotationVersion] == "" {
		ann[ocispec.AnnotationVersion] = cfg.Version
	}
	if ann[ocispec.AnnotationCreated] == "" {
		if cfg.Provenance != nil && cfg.Provenance.CreatedAt != "" {
			ann[ocispec.AnnotationCreated] = cfg.Provenance.CreatedAt
		} else {
			ann[ocispec.AnnotationCreated] = time.Now().UTC().Format(time.RFC3339)
		}
	}

	manifestDesc, err := oras.PackManifest(
		ctx,
		idempotentBlobPusher{blobs: blobs},
		oras.PackManifestVersion1_1,
		MediaTypeBowlLayerArtifact,
		oras.PackManifestOptions{
			ConfigDescriptor:    &cfgDesc,
			Layers:              layers,
			ManifestAnnotations: ann,
		},
	)
	if err != nil {
		return PackedArtifact{}, fmt.Errorf("layer: pack oci manifest: %w", err)
	}

	rawManifest, err := blobs.ReadAll(ctx, manifestDesc.Digest, maxManifestBytes)
	if err != nil {
		return PackedArtifact{}, err
	}
	var manifest ocispec.Manifest
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		return PackedArtifact{}, fmt.Errorf("layer: decode packed manifest: %w", err)
	}

	return PackedArtifact{
		ManifestDesc: manifestDesc,
		ConfigDesc:   cfgDesc,
		Manifest:     manifest,
		Config:       cfg,
		Layers:       slices.Clone(layers),
	}, nil
}

func ParseManifestFromBlobs(
	ctx context.Context,
	blobs *BlobStore,
	manifestDesc ocispec.Descriptor,
	fallbackName string,
	fallbackVersion string,
) (ParsedArtifact, error) {
	if ctx == nil {
		return ParsedArtifact{}, ErrNilContext
	}
	if blobs == nil {
		return ParsedArtifact{}, fmt.Errorf("%w: blob store must not be nil", ErrInvalidInput)
	}
	if err := validateSHA256Digest(manifestDesc.Digest); err != nil {
		return ParsedArtifact{}, err
	}

	raw, err := blobs.ReadAll(ctx, manifestDesc.Digest, maxManifestBytes)
	if err != nil {
		return ParsedArtifact{}, err
	}
	if manifestDesc.Size > 0 && int64(len(raw)) != manifestDesc.Size {
		return ParsedArtifact{}, fmt.Errorf("%w: manifest %s size %d != %d", ErrIntegrityMismatch, manifestDesc.Digest, len(raw), manifestDesc.Size)
	}

	var manifest ocispec.Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return ParsedArtifact{}, fmt.Errorf("%w: unmarshal manifest: %w", ErrInvalidInput, err)
	}
	if manifest.SchemaVersion != 2 {
		return ParsedArtifact{}, fmt.Errorf("%w: unsupported manifest schemaVersion %d", ErrInvalidInput, manifest.SchemaVersion)
	}
	mediaType := manifest.MediaType
	if mediaType == "" {
		mediaType = manifestDesc.MediaType
	}
	if len(manifest.Layers) == 0 {
		return ParsedArtifact{}, fmt.Errorf("%w: manifest has no layers", ErrInvalidInput)
	}

	isBowl := manifest.ArtifactType == MediaTypeBowlLayerArtifact || manifest.Config.MediaType == MediaTypeBowlLayerConfig
	if isBowl {
		return parseBowlArtifactManifest(ctx, blobs, manifestDesc.Digest, int64(len(raw)), mediaType, manifest)
	}
	return parseStandardImageManifest(ctx, blobs, manifestDesc.Digest, int64(len(raw)), mediaType, manifest, fallbackName, fallbackVersion)
}

func parseBowlArtifactManifest(
	ctx context.Context,
	blobs *BlobStore,
	manifestDigest digest.Digest,
	manifestSize int64,
	mediaType string,
	manifest ocispec.Manifest,
) (ParsedArtifact, error) {
	if mediaType != "" && mediaType != MediaTypeOCIImageManifest {
		return ParsedArtifact{}, fmt.Errorf("%w: bowl artifact manifest mediaType must be %s, got %q", ErrPolicyViolation, MediaTypeOCIImageManifest, mediaType)
	}
	if manifest.ArtifactType != MediaTypeBowlLayerArtifact {
		return ParsedArtifact{}, fmt.Errorf("%w: bowl artifactType must be %s, got %q", ErrPolicyViolation, MediaTypeBowlLayerArtifact, manifest.ArtifactType)
	}
	if manifest.Config.MediaType != MediaTypeBowlLayerConfig {
		return ParsedArtifact{}, fmt.Errorf("%w: bowl config mediaType must be %s, got %q", ErrPolicyViolation, MediaTypeBowlLayerConfig, manifest.Config.MediaType)
	}
	for i, l := range manifest.Layers {
		if err := validateSHA256Digest(l.Digest); err != nil {
			return ParsedArtifact{}, fmt.Errorf("layer %d: %w", i, err)
		}
		if !isSupportedBowlLayerMediaType(l.MediaType) {
			return ParsedArtifact{}, fmt.Errorf("%w: unsupported bowl layer mediaType %q", ErrPolicyViolation, l.MediaType)
		}
	}
	cfgRaw, err := blobs.ReadAll(ctx, manifest.Config.Digest, MaxConfigSize)
	if err != nil {
		return ParsedArtifact{}, err
	}
	if manifest.Config.Size > 0 && int64(len(cfgRaw)) != manifest.Config.Size {
		return ParsedArtifact{}, fmt.Errorf("%w: config blob size %d != %d", ErrIntegrityMismatch, len(cfgRaw), manifest.Config.Size)
	}
	cfg, err := ParseConfigJSON(cfgRaw)
	if err != nil {
		return ParsedArtifact{}, err
	}
	return ParsedArtifact{
		ManifestDigest:  manifestDigest,
		ManifestSize:    manifestSize,
		MediaType:       MediaTypeOCIImageManifest,
		ArtifactType:    MediaTypeBowlLayerArtifact,
		ConfigDigest:    manifest.Config.Digest,
		ConfigMediaType: manifest.Config.MediaType,
		Config:          cfg,
		Layers:          slices.Clone(manifest.Layers),
		Annotations:     maps.Clone(manifest.Annotations),
	}, nil
}

func parseStandardImageManifest(
	ctx context.Context,
	blobs *BlobStore,
	manifestDigest digest.Digest,
	manifestSize int64,
	mediaType string,
	manifest ocispec.Manifest,
	fallbackName string,
	fallbackVersion string,
) (ParsedArtifact, error) {
	if manifest.ArtifactType != "" {
		return ParsedArtifact{}, fmt.Errorf("%w: unsupported artifactType %q", ErrInvalidInput, manifest.ArtifactType)
	}
	if mediaType != "" && mediaType != MediaTypeOCIImageManifest && mediaType != MediaTypeDockerManifestV2 {
		return ParsedArtifact{}, fmt.Errorf("%w: unsupported image manifest mediaType %q", ErrInvalidInput, mediaType)
	}
	if manifest.Config.MediaType != MediaTypeOCIImageConfig && manifest.Config.MediaType != MediaTypeDockerImageConfig {
		return ParsedArtifact{}, fmt.Errorf("%w: unsupported image config mediaType %q", ErrInvalidInput, manifest.Config.MediaType)
	}
	for i, l := range manifest.Layers {
		if err := validateSHA256Digest(l.Digest); err != nil {
			return ParsedArtifact{}, fmt.Errorf("layer %d: %w", i, err)
		}
		if !isSupportedImageLayerMediaType(l.MediaType) {
			return ParsedArtifact{}, fmt.Errorf("%w: unsupported image layer mediaType %q", ErrInvalidInput, l.MediaType)
		}
	}

	cfgRaw, err := blobs.ReadAll(ctx, manifest.Config.Digest, MaxConfigSize)
	if err != nil {
		return ParsedArtifact{}, err
	}
	if manifest.Config.Size > 0 && int64(len(cfgRaw)) != manifest.Config.Size {
		return ParsedArtifact{}, fmt.Errorf("%w: config blob size %d != %d", ErrIntegrityMismatch, len(cfgRaw), manifest.Config.Size)
	}
	var img ocispec.Image
	if err := json.Unmarshal(cfgRaw, &img); err != nil {
		return ParsedArtifact{}, fmt.Errorf("%w: unmarshal oci image config: %w", ErrInvalidInput, err)
	}

	cfg, err := NormalizeOCIImageConfig(img, manifestDigest, fallbackName, fallbackVersion)
	if err != nil {
		return ParsedArtifact{}, err
	}
	if mediaType == "" {
		mediaType = MediaTypeOCIImageManifest
	}
	return ParsedArtifact{
		ManifestDigest:  manifestDigest,
		ManifestSize:    manifestSize,
		MediaType:       mediaType,
		ArtifactType:    "",
		ConfigDigest:    manifest.Config.Digest,
		ConfigMediaType: manifest.Config.MediaType,
		Config:          cfg,
		Layers:          slices.Clone(manifest.Layers),
		Annotations:     maps.Clone(manifest.Annotations),
		DiffIDs:         slices.Clone(img.RootFS.DiffIDs),
	}, nil
}

func NormalizeOCIImageConfig(img ocispec.Image, manifestDigest digest.Digest, fallbackName, fallbackVersion string) (Config, error) {
	osName := strings.TrimSpace(img.OS)
	if osName == "" {
		osName = "linux"
	}
	arch := strings.TrimSpace(img.Architecture)
	if arch == "" {
		arch = "amd64"
	}
	name := sanitizeLayerName(fallbackName)
	version := strings.TrimSpace(fallbackVersion)
	if version == "" {
		enc := manifestDigest.Encoded()
		if len(enc) > 12 {
			enc = enc[:12]
		}
		if enc == "" {
			version = "latest"
		} else {
			version = enc
		}
	}

	rt := &RuntimeConfig{
		Workdir: cleanWorkdir(img.Config.WorkingDir),
		User:    strings.TrimSpace(img.Config.User),
	}
	env := make(map[string]string)
	for _, entry := range img.Config.Env {
		k, v, ok := strings.Cut(entry, "=")
		if !ok || !envKeyPattern.MatchString(k) {
			continue
		}
		if k == "PATH" {
			rt.Path = sanitizePathEntries(splitPathEnv(v))
			continue
		}
		env[k] = v
	}
	if len(env) > 0 {
		rt.Env = env
	}
	if isRuntimeEmpty(*rt) {
		rt = nil
	}

	var prov *Provenance
	if img.Created != nil && !img.Created.IsZero() {
		prov = &Provenance{
			Source:    ProvenanceSourceImport,
			CreatedAt: img.Created.UTC().Format(time.RFC3339),
		}
	}

	cfg := Config{
		Schema:  SchemaVersion,
		Kind:    KindRootfs,
		Name:    name,
		Version: version,
		Prefix:  "/",
		Compat: Compat{
			OS:   osName,
			Arch: arch,
			ABI:  ABIAny,
		},
		Runtime:    rt,
		Provenance: prov,
	}
	if err := ValidateConfig(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func SelectIndexManifest(index ocispec.Index, target Platform) (ocispec.Descriptor, error) {
	if len(index.Manifests) == 0 {
		return ocispec.Descriptor{}, fmt.Errorf("%w: image index contains no manifests", ErrNotFound)
	}
	wantOS := strings.TrimSpace(target.OS)
	if wantOS == "" || wantOS == "any" {
		wantOS = "linux"
	}
	wantArch := strings.TrimSpace(target.Arch)
	if wantArch == "" || wantArch == "any" {
		wantArch = runtime.GOARCH
	}
	wantVariant := strings.TrimSpace(target.Variant)

	var fallback *ocispec.Descriptor
	for i := range index.Manifests {
		desc := index.Manifests[i]
		if desc.MediaType != "" && desc.MediaType != MediaTypeOCIImageManifest && desc.MediaType != MediaTypeDockerManifestV2 {
			continue
		}
		if desc.Annotations != nil && desc.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
			continue
		}
		if desc.Platform == nil {
			if fallback == nil {
				d := desc
				fallback = &d
			}
			continue
		}
		if desc.Platform.OS == "unknown" || desc.Platform.Architecture == "unknown" {
			continue
		}
		if desc.Platform.OS != wantOS || desc.Platform.Architecture != wantArch {
			continue
		}
		if wantVariant != "" && desc.Platform.Variant != wantVariant {
			continue
		}
		return desc, nil
	}
	if fallback != nil {
		return *fallback, nil
	}
	return ocispec.Descriptor{}, fmt.Errorf("%w: no manifest in index matching %s/%s", ErrIncompatible, wantOS, wantArch)
}

func ExportOCILayoutTar(
	ctx context.Context,
	blobs *BlobStore,
	manifestDigest digest.Digest,
	refName string,
	destPath string,
) error {
	if ctx == nil {
		return ErrNilContext
	}
	if blobs == nil {
		return fmt.Errorf("%w: blob store must not be nil", ErrInvalidInput)
	}
	if err := validateSHA256Digest(manifestDigest); err != nil {
		return err
	}
	if strings.TrimSpace(destPath) == "" {
		return fmt.Errorf("%w: destination path must not be empty", ErrInvalidInput)
	}

	tmpDir, err := os.MkdirTemp("", "bowl-oci-export-*")
	if err != nil {
		return fmt.Errorf("layer: create temp oci layout dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	layoutStore, err := oci.NewWithContext(ctx, tmpDir)
	if err != nil {
		return fmt.Errorf("layer: init oci layout store: %w", err)
	}

	rootRaw, err := blobs.ReadAll(ctx, manifestDigest, maxManifestBytes)
	if err != nil {
		return err
	}
	rootDesc, err := copyManifestGraphToOCIStore(ctx, blobs, layoutStore, manifestDigest, rootRaw)
	if err != nil {
		return err
	}
	if refName != "" {
		if err := layoutStore.Tag(ctx, rootDesc, refName); err != nil {
			return fmt.Errorf("layer: tag exported oci layout: %w", err)
		}
	}

	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return fmt.Errorf("layer: create export parent dir: %w", err)
	}
	tmpTar, err := os.CreateTemp(filepath.Dir(destPath), ".oci-export-*.tmp")
	if err != nil {
		return fmt.Errorf("layer: create temp export tar: %w", err)
	}
	tmpTarPath := tmpTar.Name()
	keepTar := false
	defer func() {
		if !keepTar {
			_ = os.Remove(tmpTarPath)
		}
	}()

	if err := writeOCILayoutDirToTar(tmpDir, tmpTar); err != nil {
		_ = tmpTar.Close()
		return err
	}
	if err := tmpTar.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpTarPath, destPath); err != nil {
		return err
	}
	keepTar = true
	return nil
}

func copyManifestGraphToOCIStore(
	ctx context.Context,
	blobs *BlobStore,
	dst *oci.Store,
	dgst digest.Digest,
	raw []byte,
) (ocispec.Descriptor, error) {
	var probe struct {
		MediaType string               `json:"mediaType"`
		Manifests []ocispec.Descriptor `json:"manifests"`
		Config    ocispec.Descriptor   `json:"config"`
		Layers    []ocispec.Descriptor `json:"layers"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("%w: decode manifest/index %s: %w", ErrInvalidInput, dgst, err)
	}

	if len(probe.Manifests) > 0 || probe.MediaType == MediaTypeOCIImageIndex || probe.MediaType == MediaTypeDockerManifestListV2 {
		for _, child := range probe.Manifests {
			childRaw, err := blobs.ReadAll(ctx, child.Digest, maxManifestBytes)
			if err != nil {
				return ocispec.Descriptor{}, err
			}
			if _, err := copyManifestGraphToOCIStore(ctx, blobs, dst, child.Digest, childRaw); err != nil {
				return ocispec.Descriptor{}, err
			}
		}
		mt := probe.MediaType
		if mt == "" {
			mt = MediaTypeOCIImageIndex
		}
		desc := ocispec.Descriptor{
			MediaType: mt,
			Digest:    dgst,
			Size:      int64(len(raw)),
		}
		if err := pushVerifiedToOCIStore(ctx, dst, desc, strings.NewReader(string(raw))); err != nil {
			return ocispec.Descriptor{}, err
		}
		return desc, nil
	}

	if err := copyBlobToOCIStore(ctx, blobs, dst, probe.Config); err != nil {
		return ocispec.Descriptor{}, err
	}
	for _, layerDesc := range probe.Layers {
		if err := copyBlobToOCIStore(ctx, blobs, dst, layerDesc); err != nil {
			return ocispec.Descriptor{}, err
		}
	}
	mt := probe.MediaType
	if mt == "" {
		mt = MediaTypeOCIImageManifest
	}
	desc := ocispec.Descriptor{
		MediaType: mt,
		Digest:    dgst,
		Size:      int64(len(raw)),
	}
	if err := pushVerifiedToOCIStore(ctx, dst, desc, strings.NewReader(string(raw))); err != nil {
		return ocispec.Descriptor{}, err
	}
	return desc, nil
}

func copyBlobToOCIStore(ctx context.Context, blobs *BlobStore, dst *oci.Store, desc ocispec.Descriptor) error {
	if err := validateSHA256Digest(desc.Digest); err != nil {
		return err
	}
	exists, err := dst.Exists(ctx, desc)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	rc, err := blobs.Open(ctx, desc.Digest)
	if err != nil {
		return err
	}
	defer rc.Close()
	return pushVerifiedToOCIStore(ctx, dst, desc, rc)
}

func pushVerifiedToOCIStore(ctx context.Context, dst *oci.Store, desc ocispec.Descriptor, r io.Reader) error {
	exists, err := dst.Exists(ctx, desc)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	if err := dst.Push(ctx, desc, r); err != nil {
		if isIntegrityError(err) {
			return fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
		}
		return err
	}
	return nil
}

func writeOCILayoutDirToTar(rootDir string, w io.Writer) error {
	tw := tar.NewWriter(w)
	var files []string
	err := filepath.WalkDir(rootDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == rootDir {
			return nil
		}
		rel, err := filepath.Rel(rootDir, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "ingest" || strings.HasPrefix(rel, "ingest/") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.IsDir() {
			files = append(files, rel)
		}
		return nil
	})
	if err != nil {
		return err
	}
	slices.Sort(files)

	for _, rel := range files {
		full := filepath.Join(rootDir, filepath.FromSlash(rel))
		info, err := os.Stat(full)
		if err != nil {
			return err
		}
		hdr := &tar.Header{
			Typeflag: tar.TypeReg,
			Name:     rel,
			Mode:     0o644,
			Size:     info.Size(),
			Format:   tar.FormatPAX,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		f, err := os.Open(full)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(tw, f)
		closeErr := f.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return tw.Close()
}

func ImportOCILayoutTar(
	ctx context.Context,
	blobs *BlobStore,
	tarPath string,
	target Platform,
	pinnedDigest digest.Digest,
) (ImportedLayout, error) {
	if ctx == nil {
		return ImportedLayout{}, ErrNilContext
	}
	if blobs == nil {
		return ImportedLayout{}, fmt.Errorf("%w: blob store must not be nil", ErrInvalidInput)
	}
	if strings.TrimSpace(tarPath) == "" {
		return ImportedLayout{}, fmt.Errorf("%w: oci tar path must not be empty", ErrInvalidInput)
	}
	if pinnedDigest != "" {
		if err := validateSHA256Digest(pinnedDigest); err != nil {
			return ImportedLayout{}, err
		}
	}

	roStore, err := oci.NewFromTar(ctx, tarPath)
	if err != nil {
		return ImportedLayout{}, fmt.Errorf("%w: open oci layout tar: %w", ErrInvalidInput, err)
	}

	index, err := readOCILayoutIndexFromTar(tarPath)
	if err != nil {
		return ImportedLayout{}, err
	}
	if len(index.Manifests) == 0 {
		return ImportedLayout{}, fmt.Errorf("%w: oci layout index.json has no descriptors", ErrInvalidInput)
	}

	entryDesc, refName, err := selectLayoutEntryDescriptor(index, target, pinnedDigest)
	if err != nil {
		return ImportedLayout{}, err
	}
	rootDigest := entryDesc.Digest
	if pinnedDigest != "" && rootDigest != pinnedDigest {
		return ImportedLayout{}, fmt.Errorf("%w: layout root digest %s != pinned %s", ErrIntegrityMismatch, rootDigest, pinnedDigest)
	}

	manifestDesc := entryDesc
	if isIndexMediaType(entryDesc.MediaType) {
		indexRaw, err := fetchVerifiedFromReadOnlyStore(ctx, roStore, entryDesc, maxIndexBytes)
		if err != nil {
			return ImportedLayout{}, err
		}
		var subIndex ocispec.Index
		if err := json.Unmarshal(indexRaw, &subIndex); err != nil {
			return ImportedLayout{}, fmt.Errorf("%w: decode nested index: %w", ErrInvalidInput, err)
		}
		manifestDesc, err = SelectIndexManifest(subIndex, target)
		if err != nil {
			return ImportedLayout{}, err
		}
	}

	manifestRaw, err := fetchVerifiedFromReadOnlyStore(ctx, roStore, manifestDesc, maxManifestBytes)
	if err != nil {
		return ImportedLayout{}, err
	}
	var manifest ocispec.Manifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return ImportedLayout{}, fmt.Errorf("%w: decode manifest from layout: %w", ErrInvalidInput, err)
	}

	if err := copyVerifiedFromReadOnlyStore(ctx, roStore, blobs, manifest.Config); err != nil {
		return ImportedLayout{}, err
	}
	for _, layerDesc := range manifest.Layers {
		if err := copyVerifiedFromReadOnlyStore(ctx, roStore, blobs, layerDesc); err != nil {
			return ImportedLayout{}, err
		}
	}
	if err := blobs.PutVerified(ctx, manifestDesc, strings.NewReader(string(manifestRaw))); err != nil {
		return ImportedLayout{}, err
	}

	fallbackName, fallbackVersion := splitRefFallback(refName)
	parsed, err := ParseManifestFromBlobs(ctx, blobs, manifestDesc, fallbackName, fallbackVersion)
	if err != nil {
		return ImportedLayout{}, err
	}
	return ImportedLayout{
		Artifact:   parsed,
		RefName:    refName,
		RootDigest: rootDigest,
	}, nil
}

func readOCILayoutIndexFromTar(tarPath string) (ocispec.Index, error) {
	f, err := os.Open(tarPath)
	if err != nil {
		return ocispec.Index{}, err
	}
	defer f.Close()

	tr := tar.NewReader(f)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return ocispec.Index{}, fmt.Errorf("%w: read oci tar: %w", ErrInvalidInput, err)
		}
		cleaned := strings.TrimPrefix(path.Clean("/"+hdr.Name), "/")
		if cleaned != ocispec.ImageIndexFile {
			continue
		}
		raw, err := io.ReadAll(io.LimitReader(tr, maxIndexBytes+1))
		if err != nil {
			return ocispec.Index{}, err
		}
		if int64(len(raw)) > maxIndexBytes {
			return ocispec.Index{}, fmt.Errorf("%w: index.json exceeds limit", ErrInvalidInput)
		}
		var idx ocispec.Index
		if err := json.Unmarshal(raw, &idx); err != nil {
			return ocispec.Index{}, fmt.Errorf("%w: decode index.json: %w", ErrInvalidInput, err)
		}
		return idx, nil
	}
	return ocispec.Index{}, fmt.Errorf("%w: missing index.json in oci layout tar", ErrInvalidInput)
}

func selectLayoutEntryDescriptor(index ocispec.Index, target Platform, pinnedDigest digest.Digest) (ocispec.Descriptor, string, error) {
	if pinnedDigest != "" {
		for _, d := range index.Manifests {
			if d.Digest == pinnedDigest {
				return d, d.Annotations[ocispec.AnnotationRefName], nil
			}
		}
		if len(index.Manifests) == 1 {
			d := index.Manifests[0]
			return d, d.Annotations[ocispec.AnnotationRefName], nil
		}
		return ocispec.Descriptor{}, "", fmt.Errorf("%w: pinned digest %s not found in index.json", ErrIntegrityMismatch, pinnedDigest)
	}
	if len(index.Manifests) == 1 {
		d := index.Manifests[0]
		return d, d.Annotations[ocispec.AnnotationRefName], nil
	}
	if isMultiPlatformManifestList(index.Manifests) {
		d, err := SelectIndexManifest(index, target)
		if err != nil {
			return ocispec.Descriptor{}, "", err
		}
		return d, d.Annotations[ocispec.AnnotationRefName], nil
	}
	for _, d := range index.Manifests {
		if d.Annotations != nil && d.Annotations[ocispec.AnnotationRefName] != "" {
			return d, d.Annotations[ocispec.AnnotationRefName], nil
		}
	}
	d := index.Manifests[0]
	return d, d.Annotations[ocispec.AnnotationRefName], nil
}

func isMultiPlatformManifestList(descs []ocispec.Descriptor) bool {
	for _, d := range descs {
		if d.Platform != nil {
			return true
		}
	}
	return false
}

func fetchVerifiedFromReadOnlyStore(ctx context.Context, roStore *oci.ReadOnlyStore, desc ocispec.Descriptor, maxBytes int64) ([]byte, error) {
	if err := validateSHA256Digest(desc.Digest); err != nil {
		return nil, err
	}
	if desc.Size < 0 || desc.Size > maxBytes {
		return nil, fmt.Errorf("%w: descriptor %s has invalid size %d", ErrIntegrityMismatch, desc.Digest, desc.Size)
	}
	rc, err := roStore.Fetch(ctx, desc)
	if err != nil {
		return nil, fmt.Errorf("%w: fetch %s: %w", ErrIntegrityMismatch, desc.Digest, err)
	}
	defer rc.Close()

	vr := content.NewVerifyReader(rc, desc)
	raw, err := io.ReadAll(io.LimitReader(vr, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %w", ErrIntegrityMismatch, desc.Digest, err)
	}
	if err := vr.Verify(); err != nil {
		return nil, fmt.Errorf("%w: verify %s: %w", ErrIntegrityMismatch, desc.Digest, err)
	}
	return raw, nil
}

func copyVerifiedFromReadOnlyStore(ctx context.Context, roStore *oci.ReadOnlyStore, blobs *BlobStore, desc ocispec.Descriptor) error {
	if err := validateSHA256Digest(desc.Digest); err != nil {
		return err
	}
	if desc.Size < 0 {
		return fmt.Errorf("%w: descriptor %s has negative size %d", ErrIntegrityMismatch, desc.Digest, desc.Size)
	}
	rc, err := roStore.Fetch(ctx, desc)
	if err != nil {
		return fmt.Errorf("%w: fetch %s: %w", ErrIntegrityMismatch, desc.Digest, err)
	}
	defer rc.Close()

	vr := content.NewVerifyReader(rc, desc)
	exists, err := blobs.Exists(ctx, desc.Digest)
	if err != nil {
		return err
	}
	if exists {
		if _, err := io.Copy(io.Discard, vr); err != nil {
			return fmt.Errorf("%w: verify existing blob %s: %w", ErrIntegrityMismatch, desc.Digest, err)
		}
		if err := vr.Verify(); err != nil {
			return fmt.Errorf("%w: verify existing blob %s: %w", ErrIntegrityMismatch, desc.Digest, err)
		}
		size, err := blobs.Size(ctx, desc.Digest)
		if err != nil {
			return err
		}
		if size != desc.Size {
			return fmt.Errorf("%w: cached blob %s size %d != expected %d", ErrIntegrityMismatch, desc.Digest, size, desc.Size)
		}
		return nil
	}
	if err := blobs.PutVerified(ctx, desc, vr); err != nil {
		return err
	}
	return nil
}

func isIndexMediaType(mt string) bool {
	return mt == MediaTypeOCIImageIndex || mt == MediaTypeDockerManifestListV2
}

func isSupportedBowlLayerMediaType(mt string) bool {
	return mt == MediaTypeLayerTarZstd || mt == MediaTypeLayerTarGzip || mt == MediaTypeLayerTar
}

func isSupportedImageLayerMediaType(mt string) bool {
	return mt == MediaTypeLayerTarZstd || mt == MediaTypeLayerTarGzip || mt == MediaTypeLayerTar || mt == MediaTypeDockerLayerTarGzip
}

func sanitizeLayerName(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if idx := strings.LastIndex(s, "/"); idx >= 0 {
		s = s[idx+1:]
	}
	var b strings.Builder
	for i := 0; i < len(s) && b.Len() < 64; i++ {
		c := s[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		isPunct := c == '.' || c == '_' || c == '-'
		if isLower || isDigit || (b.Len() > 0 && isPunct) {
			b.WriteByte(c)
		} else if b.Len() > 0 {
			b.WriteByte('-')
		}
	}
	res := strings.ReplaceAll(b.String(), "..", "-")
	if res == "" || ValidateLayerName(res) != nil {
		return "rootfs"
	}
	return res
}

func cleanWorkdir(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if !strings.HasPrefix(s, "/") {
		s = "/" + s
	}
	return path.Clean(s)
}

func sanitizePathEntries(in []string) []string {
	out := make([]string, 0, len(in))
	for _, p := range in {
		cleaned := cleanWorkdir(p)
		if isCanonicalAbsPOSIXPath(cleaned) {
			out = append(out, cleaned)
		}
	}
	return out
}

func splitRefFallback(ref string) (string, string) {
	s := strings.TrimSpace(ref)
	for _, prefix := range []string{"local://", "oci://", "gh://"} {
		s = strings.TrimPrefix(s, prefix)
	}
	if idx := strings.Index(s, "@"); idx >= 0 {
		s = s[:idx]
	}
	lastSlash := strings.LastIndex(s, "/")
	lastColon := strings.LastIndex(s, ":")
	if lastColon > lastSlash {
		return s[:lastColon], s[lastColon+1:]
	}
	return s, ""
}
