package layer_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume"
)

func TestNewVolumeBackendNil(t *testing.T) {
	if got := layer.NewVolumeBackend(nil); got != nil {
		t.Fatalf("NewVolumeBackend(nil) = %v, want nil", got)
	}
}

func TestLayerVolumeExt4Integration(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	tmpDir := t.TempDir()

	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: filepath.Join(tmpDir, "objects")})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	volStore, err := volume.New(ctx, volume.Options{
		DB:              pool,
		Objects:         objStore,
		BlockDataDir:    filepath.Join(tmpDir, "blocks"),
		DefaultMaxBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = volStore.Close() })

	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		DataDir: filepath.Join(tmpDir, "layers"),
		Volumes: layer.NewVolumeBackend(volStore),
	})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}

	writeLayerTarBlob := func(entries []layer.PackEntry) (ocispec.Descriptor, digest.Digest) {
		t.Helper()
		var buf bytes.Buffer
		diffID, err := layer.WriteDeterministicTar(ctx, &buf, "zstd", entries)
		if err != nil {
			t.Fatalf("WriteDeterministicTar: %v", err)
		}
		desc, err := layerStore.Blobs().PutBytes(ctx, layer.MediaTypeLayerTarZstd, buf.Bytes())
		if err != nil {
			t.Fatalf("Blobs.PutBytes: %v", err)
		}
		return desc, diffID
	}

	ts := time.Unix(1700000000, 0).UTC()
	regEntry := func(p, body string, mode uint32) layer.PackEntry {
		data := []byte(body)
		return layer.PackEntry{
			Path:    p,
			Kind:    layer.TarEntryRegular,
			Mode:    mode,
			Size:    int64(len(data)),
			ModTime: ts,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}
	}

	baseDesc, baseDiff := writeLayerTarBlob([]layer.PackEntry{
		{Path: "/etc", Kind: layer.TarEntryDir, Mode: 0o755, ModTime: ts},
		regEntry("/etc/os-release", "ID=ubuntu\n", 0o644),
		regEntry("/etc/drop.txt", "drop", 0o644),
		{Path: "/var", Kind: layer.TarEntryDir, Mode: 0o755, ModTime: ts},
		{Path: "/var/cache", Kind: layer.TarEntryDir, Mode: 0o755, ModTime: ts},
		regEntry("/var/cache/old.txt", "old", 0o644),
		{Path: "/lib64", Kind: layer.TarEntryDir, Mode: 0o755, ModTime: ts},
		regEntry("/lib64/ld-linux-x86-64.so.2", "elf", 0o755),
	})
	topDesc, topDiff := writeLayerTarBlob([]layer.PackEntry{
		{Path: "/etc/drop.txt", Kind: layer.TarEntryWhiteout, Mode: 0o644, ModTime: ts},
		{Path: "/var/cache", Kind: layer.TarEntryOpaqueDir, Mode: 0o644, ModTime: ts},
		regEntry("/var/cache/fresh.txt", "fresh", 0o644),
	})

	imgCfg := ocispec.Image{
		Platform: ocispec.Platform{OS: "linux", Architecture: "amd64"},
		Config: ocispec.ImageConfig{
			Env:        []string{"PATH=/usr/local/bin:/usr/bin:/bin", "LANG=C.UTF-8"},
			WorkingDir: "/workspace",
		},
		RootFS: ocispec.RootFS{
			Type:    "layers",
			DiffIDs: []digest.Digest{baseDiff, topDiff},
		},
	}
	imgCfgBytes, err := json.Marshal(imgCfg)
	if err != nil {
		t.Fatalf("marshal oci image config: %v", err)
	}
	cfgDesc, err := layerStore.Blobs().PutBytes(ctx, layer.MediaTypeOCIImageConfig, imgCfgBytes)
	if err != nil {
		t.Fatalf("put oci image config: %v", err)
	}
	manifest := ocispec.Manifest{
		MediaType: layer.MediaTypeOCIImageManifest,
		Config:    cfgDesc,
		Layers:    []ocispec.Descriptor{baseDesc, topDesc},
	}
	manifest.SchemaVersion = 2
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal oci manifest: %v", err)
	}
	manDesc, err := layerStore.Blobs().PutBytes(ctx, layer.MediaTypeOCIImageManifest, manifestBytes)
	if err != nil {
		t.Fatalf("put oci manifest: %v", err)
	}
	parsedRootfs, err := layer.ParseManifestFromBlobs(ctx, layerStore.Blobs(), manDesc, "ubuntu", "24.04")
	if err != nil {
		t.Fatalf("ParseManifestFromBlobs(rootfs): %v", err)
	}
	if _, err := layerStore.RecordArtifact(ctx, parsedRootfs, "oci://ubuntu:24.04", "", map[digest.Digest]digest.Digest{
		baseDesc.Digest: baseDiff,
		topDesc.Digest:  topDiff,
	}); err != nil {
		t.Fatalf("RecordArtifact(rootfs): %v", err)
	}

	packDir := func(manifestYAML string, files map[string]string) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "bowl-layer.yaml"), []byte(manifestYAML), 0o644); err != nil {
			t.Fatalf("write bowl-layer.yaml: %v", err)
		}
		for rel, content := range files {
			full := filepath.Join(dir, rel)
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", full, err)
			}
			if err := os.WriteFile(full, []byte(content), 0o755); err != nil {
				t.Fatalf("write %s: %v", full, err)
			}
		}
		rec, err := layerStore.Pack(ctx, layer.PackOptions{Dir: dir})
		if err != nil {
			t.Fatalf("Pack(%s): %v", dir, err)
		}
		return rec.Refs[0]
	}

	toolUV := packDir(`schema: bowl.layer/v1
kind: tool
name: uv
version: 0.6.12
compat:
  os: linux
  arch: amd64
  abi: static
runtime:
  path:
    - /opt/bowl/tools/uv/bin
  env:
    UV_CACHE_DIR: /tmp/uv-cache
`, map[string]string{"bin/uv": "#!/bin/sh\necho uv\n"})

	toolPy := packDir(`schema: bowl.layer/v1
kind: tool
name: py
version: 3.12.0
compat:
  os: linux
  arch: amd64
  abi: glibc
runtime:
  path:
    - /opt/bowl/tools/py/bin
  env:
    PYTHONUNBUFFERED: "1"
`, map[string]string{"bin/python3": "#!/bin/sh\necho py\n"})

	dataSkills := packDir(`schema: bowl.layer/v1
kind: data
name: skills
version: 1.0.0
prefix: /workspace/skills
`, map[string]string{"README.md": "skills-content"})

	composed1, err := layerStore.Compose(ctx, layer.ComposeSpec{
		Rootfs: "oci://ubuntu:24.04",
		Layers: []layer.LayerMount{
			{Ref: toolUV},
			{Ref: toolPy},
			{Ref: dataSkills},
		},
	})
	if err != nil {
		t.Fatalf("Compose(1): %v", err)
	}
	if composed1.DetectedABI != layer.ABIGlibc {
		t.Fatalf("DetectedABI = %q, want glibc", composed1.DetectedABI)
	}
	if composed1.CacheHit {
		t.Fatalf("expected cold miss on first compose")
	}
	rtBytes, err := json.Marshal(composed1.Runtime)
	if err != nil {
		t.Fatalf("marshal runtime: %v", err)
	}

	vol1, _, err := volStore.CreateVolume(ctx, volume.CreateOptions{
		Name: "composed-sb",
		Kind: volume.KindRootfs,
		Composed: &volume.ComposedSource{
			BaseTreeID:  composed1.TreeID,
			BaseUsage:   composed1.Usage,
			ImageRef:    "oci://ubuntu:24.04",
			LayerRefs:   composed1.LayerRefs,
			RuntimeJSON: rtBytes,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume(composed): %v", err)
	}
	if got, err := volStore.ReadFile(ctx, vol1.ID, "main", "/etc/os-release"); err != nil || string(got) != "ID=ubuntu\n" {
		t.Fatalf("ReadFile(/etc/os-release) = (%q, %v)", got, err)
	}
	if _, err := volStore.StatPath(ctx, vol1.ID, "main", "/etc/drop.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("StatPath(/etc/drop.txt) = %v, want ErrNotFound", err)
	}
	if _, err := volStore.StatPath(ctx, vol1.ID, "main", "/var/cache/old.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("StatPath(/var/cache/old.txt) = %v, want ErrNotFound", err)
	}
	if got, err := volStore.ReadFile(ctx, vol1.ID, "main", "/var/cache/fresh.txt"); err != nil || string(got) != "fresh" {
		t.Fatalf("ReadFile(/var/cache/fresh.txt) = (%q, %v)", got, err)
	}
	if got, err := volStore.ReadFile(ctx, vol1.ID, "main", "/opt/bowl/tools/uv/bin/uv"); err != nil || string(got) != "#!/bin/sh\necho uv\n" {
		t.Fatalf("ReadFile(uv) = (%q, %v)", got, err)
	}
	if got, err := volStore.ReadFile(ctx, vol1.ID, "main", "/workspace/skills/README.md"); err != nil || string(got) != "skills-content" {
		t.Fatalf("ReadFile(skills) = (%q, %v)", got, err)
	}

	bm, err := volStore.OpenBlockMount(ctx, volume.AcquireMountOptions{
		VolumeID: vol1.ID,
		Branch:   "main",
		Mode:     volume.MountModeRO,
		HolderID: "test-holder",
		TTL:      time.Minute,
	})
	if err != nil {
		t.Fatalf("OpenBlockMount(composed): %v", err)
	}
	superblock := make([]byte, 2048)
	if _, err := bm.ReadAt(superblock, 0); err != nil {
		t.Fatalf("BlockMount.ReadAt(superblock): %v", err)
	}
	if superblock[1024+0x38] != 0x53 || superblock[1024+0x39] != 0xef {
		t.Fatalf("ext4 superblock magic = %x %x, want 53 ef", superblock[1024+0x38], superblock[1024+0x39])
	}
	if err := bm.Close(ctx); err != nil {
		t.Fatalf("BlockMount.Close: %v", err)
	}

	composedHit, err := layerStore.Compose(ctx, layer.ComposeSpec{
		Rootfs: "oci://ubuntu:24.04",
		Layers: []layer.LayerMount{
			{Ref: toolUV},
			{Ref: toolPy},
			{Ref: dataSkills},
		},
	})
	if err != nil {
		t.Fatalf("Compose(full hit): %v", err)
	}
	if !composedHit.CacheHit || composedHit.TreeID != composed1.TreeID {
		t.Fatalf("expected full cache hit with same TreeID, got hit=%v tree=%s want %s", composedHit.CacheHit, composedHit.TreeID, composed1.TreeID)
	}

	composedPartial, err := layerStore.Compose(ctx, layer.ComposeSpec{
		Rootfs: "oci://ubuntu:24.04",
		Layers: []layer.LayerMount{{Ref: toolUV}},
	})
	if err != nil {
		t.Fatalf("Compose(partial hit): %v", err)
	}
	if composedPartial.CacheHit || composedPartial.HitPrefixLen != 2 {
		t.Fatalf("expected partial rootfs prefix hit len=2, got hit=%v prefixLen=%d", composedPartial.CacheHit, composedPartial.HitPrefixLen)
	}

	baseCmt, err := volStore.ResolveRef(ctx, vol1.ID, "main")
	if err != nil {
		t.Fatalf("ResolveRef(base): %v", err)
	}
	if _, err := volStore.WriteFile(ctx, vol1.ID, "main", "/opt/bowl/tools/demo/bin/demo", []byte("demo-v1"), volume.WritePathOptions{Mode: 0o755}); err != nil {
		t.Fatalf("WriteFile(demo): %v", err)
	}
	if _, err := volStore.DeletePath(ctx, vol1.ID, "main", "/var/cache/fresh.txt"); err != nil {
		t.Fatalf("DeletePath(fresh.txt): %v", err)
	}
	headCmt, err := volStore.CommitBranch(ctx, vol1.ID, "main", volume.CommitOptions{Message: "install demo"})
	if err != nil {
		t.Fatalf("CommitBranch: %v", err)
	}

	extSub, err := layerStore.Extract(ctx, layer.ExtractOptions{
		VolumeID: vol1.ID,
		Ref:      string(headCmt.ID),
		Mode:     layer.ExtractModeSubpath,
		Subpath:  "/opt/bowl/tools/demo",
		Kind:     layer.KindTool,
		Name:     "demo",
		Version:  "1.0.0",
		Compat:   layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
	})
	if err != nil {
		t.Fatalf("Extract(subpath): %v", err)
	}
	extWhole, err := layerStore.Extract(ctx, layer.ExtractOptions{
		VolumeID: vol1.ID,
		Ref:      string(headCmt.ID),
		Mode:     layer.ExtractModeWhole,
		Name:     "snapshot-whole",
		Version:  "1.0.0",
	})
	if err != nil {
		t.Fatalf("Extract(whole): %v", err)
	}
	extDiff, err := layerStore.Extract(ctx, layer.ExtractOptions{
		VolumeID: vol1.ID,
		Ref:      string(headCmt.ID),
		BaseRef:  string(baseCmt.ID),
		Mode:     layer.ExtractModeDiff,
		Name:     "snapshot-diff",
		Version:  "1.0.0",
	})
	if err != nil {
		t.Fatalf("Extract(diff): %v", err)
	}

	composedReapply, err := layerStore.Compose(ctx, layer.ComposeSpec{
		Rootfs: "oci://ubuntu:24.04",
		Layers: []layer.LayerMount{
			{Ref: extDiff.Refs[0]},
			{Ref: toolUV},
		},
	})
	if err != nil {
		t.Fatalf("Compose(extracted diff + tool): %v", err)
	}
	vol2, _, err := volStore.CreateVolume(ctx, volume.CreateOptions{
		Name: "reapplied",
		Kind: volume.KindRootfs,
		Composed: &volume.ComposedSource{
			BaseTreeID: composedReapply.TreeID,
			BaseUsage:  composedReapply.Usage,
			ImageRef:   "oci://ubuntu:24.04",
			LayerRefs:  composedReapply.LayerRefs,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume(reapplied): %v", err)
	}
	if got, err := volStore.ReadFile(ctx, vol2.ID, "main", "/opt/bowl/tools/demo/bin/demo"); err != nil || string(got) != "demo-v1" {
		t.Fatalf("ReadFile(reapplied demo) = (%q, %v)", got, err)
	}
	if _, err := volStore.StatPath(ctx, vol2.ID, "main", "/var/cache/fresh.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("StatPath(whiteout fresh.txt) = %v, want ErrNotFound", err)
	}

	composedSub, err := layerStore.Compose(ctx, layer.ComposeSpec{
		Rootfs: extWhole.Refs[0],
		Layers: []layer.LayerMount{{Ref: extSub.Refs[0]}},
	})
	if err == nil {
		t.Fatalf("Compose(whole already containing demo + subpath demo) succeeded, want ErrConflict (got %+v)", composedSub)
	}
	if !errors.Is(err, layer.ErrConflict) {
		t.Fatalf("Compose(conflict) error = %v, want ErrConflict", err)
	}
}
