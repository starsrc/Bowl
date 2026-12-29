package layer

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/pg/pgtest"
)

func regEntry(p string, data string, mode uint32) PackEntry {
	b := []byte(data)
	return PackEntry{
		Path: p,
		Kind: TarEntryRegular,
		Mode: mode,
		Size: int64(len(b)),
		Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil },
	}
}

func addStandardOCIImage(
	t *testing.T,
	store *Store,
	ref string,
	osName string,
	arch string,
	env []string,
	workdir string,
	user string,
	layerEntrySets [][]PackEntry,
) ArtifactRecord {
	t.Helper()
	ctx := t.Context()
	blobs := store.Blobs()

	layerDescs := make([]ocispec.Descriptor, len(layerEntrySets))
	diffIDs := make([]digest.Digest, len(layerEntrySets))
	for i, entries := range layerEntrySets {
		var buf bytes.Buffer
		diffID, err := WriteDeterministicTar(ctx, &buf, "zstd", entries)
		if err != nil {
			t.Fatalf("WriteDeterministicTar(%d): %v", i, err)
		}
		desc, err := blobs.PutBytes(ctx, MediaTypeLayerTarZstd, buf.Bytes())
		if err != nil {
			t.Fatalf("PutBytes(layer %d): %v", i, err)
		}
		layerDescs[i] = desc
		diffIDs[i] = diffID
	}

	img := ocispec.Image{
		Platform: ocispec.Platform{OS: osName, Architecture: arch},
		Config: ocispec.ImageConfig{
			Env:        env,
			WorkingDir: workdir,
			User:       user,
		},
		RootFS: ocispec.RootFS{
			Type:    "layers",
			DiffIDs: diffIDs,
		},
	}
	cfgRaw, err := json.Marshal(img)
	if err != nil {
		t.Fatalf("marshal img config: %v", err)
	}
	cfgDesc, err := blobs.PutBytes(ctx, MediaTypeOCIImageConfig, cfgRaw)
	if err != nil {
		t.Fatalf("PutBytes(img config): %v", err)
	}
	manifest := ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageManifest,
		Config:    cfgDesc,
		Layers:    layerDescs,
	}
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	manifestDesc, err := blobs.PutBytes(ctx, MediaTypeOCIImageManifest, manifestRaw)
	if err != nil {
		t.Fatalf("PutBytes(manifest): %v", err)
	}
	name, ver := splitRefFallback(ref)
	parsed, err := ParseManifestFromBlobs(ctx, blobs, manifestDesc, name, ver)
	if err != nil {
		t.Fatalf("ParseManifestFromBlobs: %v", err)
	}
	rec, err := store.RecordArtifact(ctx, parsed, ref, "", nil)
	if err != nil {
		t.Fatalf("RecordArtifact: %v", err)
	}
	return rec
}

func addBowlArtifact(t *testing.T, store *Store, ref string, cfg Config, entries []PackEntry) ArtifactRecord {
	t.Helper()
	ctx := t.Context()
	var buf bytes.Buffer
	diffID, err := WriteDeterministicTar(ctx, &buf, "zstd", entries)
	if err != nil {
		t.Fatalf("WriteDeterministicTar(%s): %v", ref, err)
	}
	layerDesc, err := store.Blobs().PutBytes(ctx, MediaTypeLayerTarZstd, buf.Bytes())
	if err != nil {
		t.Fatalf("PutBytes(%s): %v", ref, err)
	}
	packed, err := PackArtifactManifest(ctx, store.Blobs(), cfg, []ocispec.Descriptor{layerDesc}, nil)
	if err != nil {
		t.Fatalf("PackArtifactManifest(%s): %v", ref, err)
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
	rec, err := store.RecordArtifact(ctx, parsed, ref, "", map[digest.Digest]digest.Digest{
		layerDesc.Digest: diffID,
	})
	if err != nil {
		t.Fatalf("RecordArtifact(%s): %v", ref, err)
	}
	return rec
}

func TestGetBlobMetaAndRecordDetectedABI(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	ociRec := addStandardOCIImage(
		t,
		store,
		"oci://ubuntu:24.04",
		"linux",
		"amd64",
		[]string{"PATH=/usr/bin:/bin"},
		"/",
		"",
		[][]PackEntry{
			{regEntry("/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2", "glibc-ld", 0o755)},
			{regEntry("/etc/hello", "world", 0o644)},
		},
	)
	if ociRec.DetectedABI != "" {
		t.Fatalf("expected cold OCI artifact DetectedABI empty, got %q", ociRec.DetectedABI)
	}

	emptyMeta, err := store.GetBlobMeta(ctx, nil)
	if err != nil || emptyMeta == nil || len(emptyMeta) != 0 {
		t.Fatalf("GetBlobMeta(nil) = (%+v, %v), want empty non-nil map", emptyMeta, err)
	}

	missingDigest := digest.FromBytes([]byte("does-not-exist"))
	metaMap, err := store.GetBlobMeta(ctx, []digest.Digest{
		ociRec.LayerDigests[0],
		ociRec.LayerDigests[0],
		ociRec.LayerDigests[1],
		missingDigest,
	})
	if err != nil {
		t.Fatalf("GetBlobMeta() error = %v", err)
	}
	if len(metaMap) != 2 {
		t.Fatalf("len(metaMap) = %d, want 2", len(metaMap))
	}
	b0 := metaMap[ociRec.LayerDigests[0]]
	if b0.Digest != ociRec.LayerDigests[0] || b0.MediaType != MediaTypeLayerTarZstd || b0.Size <= 0 || b0.DiffID == "" || b0.DetectedABI != "" || b0.CreatedAt.IsZero() {
		t.Fatalf("unexpected BlobRecord[0]: %+v", b0)
	}
	if _, ok := metaMap[missingDigest]; ok {
		t.Fatalf("missing digest unexpectedly present in metaMap")
	}

	if _, err := store.GetBlobMeta(nil, ociRec.LayerDigests); !errors.Is(err, ErrNilContext) {
		t.Fatalf("GetBlobMeta(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := store.GetBlobMeta(ctx, []digest.Digest{"bad-digest"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("GetBlobMeta(bad digest) = %v, want ErrInvalidInput", err)
	}

	if err := store.RecordDetectedABI(ctx, ociRec.LayerDigests[0], []digest.Digest{ociRec.Digest}, ABIGlibc); err != nil {
		t.Fatalf("RecordDetectedABI() error = %v", err)
	}

	metaAfter, err := store.GetBlobMeta(ctx, []digest.Digest{ociRec.LayerDigests[0]})
	if err != nil {
		t.Fatalf("GetBlobMeta(after) error = %v", err)
	}
	if metaAfter[ociRec.LayerDigests[0]].DetectedABI != ABIGlibc {
		t.Fatalf("blob DetectedABI = %q, want glibc", metaAfter[ociRec.LayerDigests[0]].DetectedABI)
	}
	if metaAfter[ociRec.LayerDigests[0]].DiffID != b0.DiffID {
		t.Fatalf("RecordDetectedABI clobbered DiffID: got %s want %s", metaAfter[ociRec.LayerDigests[0]].DiffID, b0.DiffID)
	}
	artAfter, err := store.Get(ctx, "oci://ubuntu:24.04")
	if err != nil || artAfter.DetectedABI != ABIGlibc {
		t.Fatalf("artifact DetectedABI = (%q, %v), want glibc", artAfter.DetectedABI, err)
	}

	if err := store.RecordDetectedABI(ctx, ociRec.LayerDigests[1], nil, ABIUnknown); err != nil {
		t.Fatalf("RecordDetectedABI(blob only) error = %v", err)
	}
	metaBlob1, err := store.GetBlobMeta(ctx, []digest.Digest{ociRec.LayerDigests[1]})
	if err != nil || metaBlob1[ociRec.LayerDigests[1]].DetectedABI != ABIUnknown {
		t.Fatalf("blob[1] DetectedABI = (%q, %v), want unknown", metaBlob1[ociRec.LayerDigests[1]].DetectedABI, err)
	}

	if err := store.RecordDetectedABI(ctx, "", []digest.Digest{ociRec.Digest}, ABIMusl); err != nil {
		t.Fatalf("RecordDetectedABI(artifact only) error = %v", err)
	}
	artMusl, err := store.Get(ctx, ociRec.Digest.String())
	if err != nil || artMusl.DetectedABI != ABIMusl {
		t.Fatalf("artifact DetectedABI after override = (%q, %v), want musl", artMusl.DetectedABI, err)
	}

	if err := store.RecordDetectedABI(nil, ociRec.LayerDigests[0], nil, ABIGlibc); !errors.Is(err, ErrNilContext) {
		t.Fatalf("RecordDetectedABI(nil ctx) = %v, want ErrNilContext", err)
	}
	if err := store.RecordDetectedABI(ctx, ociRec.LayerDigests[0], nil, ABIAny); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("RecordDetectedABI(ABIAny) = %v, want ErrInvalidInput", err)
	}
	if err := store.RecordDetectedABI(ctx, "bad", nil, ABIGlibc); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("RecordDetectedABI(bad blob digest) = %v, want ErrInvalidInput", err)
	}
	if err := store.RecordDetectedABI(ctx, "", []digest.Digest{"bad"}, ABIGlibc); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("RecordDetectedABI(bad art digest) = %v, want ErrInvalidInput", err)
	}
}

func TestPruneUnreferencedArtifactsAndBlobs(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	keepRec := addBowlArtifact(t, store, "local://keep:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindData,
		Name:    "keep",
		Version: "1.0",
		Prefix:  "/workspace/keep",
		Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
	}, []PackEntry{
		regEntry("/workspace/keep/a.txt", "keep-me", 0o644),
	})

	dropRec := addBowlArtifact(t, store, "local://drop:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindData,
		Name:    "drop",
		Version: "1.0",
		Prefix:  "/workspace/drop",
		Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
	}, []PackEntry{
		regEntry("/workspace/drop/b.txt", "drop-me", 0o644),
	})

	if err := store.Delete(ctx, "local://drop:1.0"); err != nil {
		t.Fatalf("Delete(ref) error = %v", err)
	}

	res, err := store.Prune(ctx, PruneOptions{})
	if err != nil {
		t.Fatalf("Prune() error = %v", err)
	}
	if res.DeletedArtifacts != 1 || res.DeletedBlobs != 3 || res.ReclaimedBytes <= 0 {
		t.Fatalf("unexpected Prune result: %+v", res)
	}

	if _, err := store.Get(ctx, dropRec.Digest.String()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("dropped artifact still found: %v", err)
	}
	if got, err := store.Get(ctx, keepRec.Digest.String()); err != nil || got.Digest != keepRec.Digest {
		t.Fatalf("kept artifact missing after Prune: (%+v, %v)", got, err)
	}
	if exists, err := store.Blobs().Exists(ctx, keepRec.LayerDigests[0]); err != nil || !exists {
		t.Fatalf("kept layer blob missing after Prune: (%v, %v)", exists, err)
	}
	if exists, err := store.Blobs().Exists(ctx, dropRec.LayerDigests[0]); err != nil || exists {
		t.Fatalf("dropped layer blob still present after Prune: (%v, %v)", exists, err)
	}
}
