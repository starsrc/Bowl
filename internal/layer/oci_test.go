package layer

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestOCIArtifactManifestPackParseAndLayoutRoundtrip(t *testing.T) {
	ctx := t.Context()
	blobs, err := NewBlobStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewBlobStore() error = %v", err)
	}

	var tarBuf bytes.Buffer
	if _, err := WriteDeterministicTar(ctx, &tarBuf, "zstd", []TarEntry{
		{
			Path: "/opt/bowl/tools/uv/bin/uv",
			Kind: TarEntryRegular,
			Mode: 0o755,
			Size: 4,
			Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte("elf!"))), nil },
		},
	}); err != nil {
		t.Fatalf("WriteDeterministicTar() error = %v", err)
	}
	layerDesc, err := blobs.PutBytes(ctx, MediaTypeLayerTarZstd, tarBuf.Bytes())
	if err != nil {
		t.Fatalf("PutBytes(layer) error = %v", err)
	}

	cfg := Config{
		Schema:  SchemaVersion,
		Kind:    KindTool,
		Name:    "uv",
		Version: "0.6.12",
		Prefix:  "/opt/bowl/tools/uv",
		Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIStatic},
		Runtime: &RuntimeConfig{
			Path: []string{"/opt/bowl/tools/uv/bin"},
		},
		CreatedAt: "2026-12-29T07:30:00Z",
	}

	packed1, err := PackArtifactManifest(ctx, blobs, cfg, []ocispec.Descriptor{layerDesc}, nil)
	if err != nil {
		t.Fatalf("PackArtifactManifest(1) error = %v", err)
	}
	packed2, err := PackArtifactManifest(ctx, blobs, cfg, []ocispec.Descriptor{layerDesc}, nil)
	if err != nil {
		t.Fatalf("PackArtifactManifest(2) error = %v", err)
	}
	if packed1.ManifestDesc.Digest != packed2.ManifestDesc.Digest {
		t.Fatalf("manifest digest not reproducible: %s != %s", packed1.ManifestDesc.Digest, packed2.ManifestDesc.Digest)
	}
	if packed1.Manifest.ArtifactType != MediaTypeBowlLayerArtifact {
		t.Fatalf("artifactType = %q, want %q", packed1.Manifest.ArtifactType, MediaTypeBowlLayerArtifact)
	}
	if packed1.Manifest.Config.MediaType != MediaTypeBowlLayerConfig {
		t.Fatalf("config mediaType = %q, want %q", packed1.Manifest.Config.MediaType, MediaTypeBowlLayerConfig)
	}

	parsed, err := ParseManifestFromBlobs(ctx, blobs, packed1.ManifestDesc, "", "")
	if err != nil {
		t.Fatalf("ParseManifestFromBlobs() error = %v", err)
	}
	if parsed.Config.Name != "uv" || parsed.Config.Prefix != "/opt/bowl/tools/uv" || parsed.Config.CreatedAt != "2026-12-29T07:30:00Z" {
		t.Fatalf("unexpected parsed config: %+v", parsed.Config)
	}

	exportPath := filepath.Join(t.TempDir(), "uv-0.6.12.oci.tar")
	if err := ExportOCILayoutTar(ctx, blobs, packed1.ManifestDesc.Digest, "local://uv:0.6.12", exportPath); err != nil {
		t.Fatalf("ExportOCILayoutTar() error = %v", err)
	}

	blobs2, err := NewBlobStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewBlobStore(2) error = %v", err)
	}
	imported, err := ImportOCILayoutTar(ctx, blobs2, exportPath, Platform{OS: "linux", Arch: "amd64"}, packed1.ManifestDesc.Digest)
	if err != nil {
		t.Fatalf("ImportOCILayoutTar() error = %v", err)
	}
	if imported.Artifact.ManifestDigest != packed1.ManifestDesc.Digest || imported.RefName != "local://uv:0.6.12" {
		t.Fatalf("unexpected imported layout: %+v", imported)
	}

	wrongPin := digest.FromBytes([]byte("wrong"))
	if _, err := ImportOCILayoutTar(ctx, blobs2, exportPath, Platform{}, wrongPin); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("ImportOCILayoutTar(wrong pin) = %v, want ErrIntegrityMismatch", err)
	}

	tamperedPath := filepath.Join(t.TempDir(), "tampered.oci.tar")
	if err := tamperTarBlob(exportPath, tamperedPath, layerDesc.Digest.Encoded()); err != nil {
		t.Fatalf("tamperTarBlob() error = %v", err)
	}
	blobs3, err := NewBlobStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewBlobStore(3) error = %v", err)
	}
	if _, err := ImportOCILayoutTar(ctx, blobs3, tamperedPath, Platform{}, ""); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("ImportOCILayoutTar(tampered cold) = %v, want ErrIntegrityMismatch", err)
	}
	if _, err := ImportOCILayoutTar(ctx, blobs2, tamperedPath, Platform{}, ""); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("ImportOCILayoutTar(tampered warm) = %v, want ErrIntegrityMismatch", err)
	}
}

func TestStandardOCIAndDockerImageNormalizationAndIndexSelection(t *testing.T) {
	ctx := t.Context()
	blobs, err := NewBlobStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewBlobStore() error = %v", err)
	}

	layerDesc, err := blobs.PutBytes(ctx, MediaTypeDockerLayerTarGzip, []byte("fake-gzip-bytes"))
	if err != nil {
		t.Fatalf("PutBytes(layer) error = %v", err)
	}
	createdAt := time.Date(2026, 12, 29, 7, 30, 0, 0, time.UTC)
	imgCfg := ocispec.Image{
		Created:  &createdAt,
		Platform: ocispec.Platform{OS: "linux", Architecture: "arm64"},
		Config: ocispec.ImageConfig{
			Env:        []string{"PATH=/custom/bin:/usr/bin:/bin", "FOO=bar"},
			WorkingDir: "/app",
			User:       "root",
		},
		RootFS: ocispec.RootFS{
			Type:    "layers",
			DiffIDs: []digest.Digest{digest.FromBytes([]byte("diff1"))},
		},
	}
	imgCfgRaw, err := json.Marshal(imgCfg)
	if err != nil {
		t.Fatalf("marshal imgCfg: %v", err)
	}
	cfgDesc, err := blobs.PutBytes(ctx, MediaTypeDockerImageConfig, imgCfgRaw)
	if err != nil {
		t.Fatalf("PutBytes(config) error = %v", err)
	}

	manifest := ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeDockerManifestV2,
		Config:    cfgDesc,
		Layers:    []ocispec.Descriptor{layerDesc},
	}
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	manifestDesc, err := blobs.PutBytes(ctx, MediaTypeDockerManifestV2, manifestRaw)
	if err != nil {
		t.Fatalf("PutBytes(manifest) error = %v", err)
	}

	parsed, err := ParseManifestFromBlobs(ctx, blobs, manifestDesc, "docker.io/library/ubuntu", "24.04")
	if err != nil {
		t.Fatalf("ParseManifestFromBlobs(docker v2) error = %v", err)
	}
	if parsed.Config.Kind != KindRootfs || parsed.Config.Prefix != "/" || parsed.Config.Name != "ubuntu" || parsed.Config.Version != "24.04" || parsed.Config.CreatedAt != "2026-12-29T07:30:00Z" {
		t.Fatalf("unexpected normalized config: %+v", parsed.Config)
	}
	if parsed.Config.Compat.Arch != "arm64" || parsed.Config.Compat.ABI != ABIAny {
		t.Fatalf("unexpected compat: %+v", parsed.Config.Compat)
	}
	wantPath := []string{"/custom/bin", "/usr/bin", "/bin"}
	if parsed.Config.Runtime == nil || !slices.Equal(parsed.Config.Runtime.Path, wantPath) || parsed.Config.Runtime.Env["FOO"] != "bar" || parsed.Config.Runtime.Workdir != "/app" {
		t.Fatalf("unexpected runtime: %+v", parsed.Config.Runtime)
	}

	index := ocispec.Index{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageIndex,
		Manifests: []ocispec.Descriptor{
			{
				MediaType: MediaTypeOCIImageManifest,
				Digest:    digest.FromBytes([]byte("attestation")),
				Size:      10,
				Platform:  &ocispec.Platform{OS: "unknown", Architecture: "unknown"},
				Annotations: map[string]string{
					"vnd.docker.reference.type": "attestation-manifest",
				},
			},
			{
				MediaType: MediaTypeOCIImageManifest,
				Digest:    digest.FromBytes([]byte("amd64-manifest")),
				Size:      20,
				Platform:  &ocispec.Platform{OS: "linux", Architecture: "amd64"},
			},
			{
				MediaType: MediaTypeDockerManifestV2,
				Digest:    manifestDesc.Digest,
				Size:      manifestDesc.Size,
				Platform:  &ocispec.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"},
			},
		},
	}

	sel, err := SelectIndexManifest(index, Platform{OS: "linux", Arch: "arm64", Variant: "v8"})
	if err != nil {
		t.Fatalf("SelectIndexManifest(arm64/v8) error = %v", err)
	}
	if sel.Digest != manifestDesc.Digest {
		t.Fatalf("selected digest = %s, want %s", sel.Digest, manifestDesc.Digest)
	}
	if _, err := SelectIndexManifest(index, Platform{OS: "linux", Arch: "riscv64"}); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("SelectIndexManifest(riscv64) = %v, want ErrIncompatible", err)
	}
}

func tamperTarBlob(srcPath, dstPath, hexDigest string) error {
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.Create(dstPath)
	if err != nil {
		return err
	}
	defer out.Close()

	tr := tar.NewReader(in)
	tw := tar.NewWriter(out)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			return err
		}
		if filepath.Base(hdr.Name) == hexDigest && len(data) > 0 {
			data[0] ^= 0xff
		}
		hdr.Size = int64(len(data))
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if _, err := tw.Write(data); err != nil {
			return err
		}
	}
	return tw.Close()
}
