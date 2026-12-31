package env_test

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/pkg/pg/pgtest"
)

type testHarness struct {
	layers  *layer.Store
	objects *objectstore.Store
	store   *env.Store
}

func newTestHarness(t *testing.T, optMutators ...func(*env.Options)) *testHarness {
	t.Helper()
	pool := pgtest.OpenPool(t)
	tmp := t.TempDir()

	layers, err := layer.New(t.Context(), layer.Options{
		DB:      pool,
		DataDir: filepath.Join(tmp, "layers"),
	})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	objects, err := objectstore.New(objectstore.Options{
		DataDir: filepath.Join(tmp, "objects"),
	})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	opts := env.Options{
		DB:      pool,
		Objects: objects,
		Layers:  layers,
	}
	for _, fn := range optMutators {
		fn(&opts)
	}
	store, err := env.New(t.Context(), opts)
	if err != nil {
		t.Fatalf("env.New: %v", err)
	}
	return &testHarness{layers: layers, objects: objects, store: store}
}

func packLayer(t *testing.T, layers *layer.Store, manifestYAML string, files map[string]string) layer.ArtifactRecord {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "bowl-layer.yaml"), []byte(manifestYAML), 0o644); err != nil {
		t.Fatalf("write bowl-layer.yaml: %v", err)
	}
	for rel, body := range files {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	rec, err := layers.Pack(t.Context(), layer.PackOptions{
		Dir:       dir,
		CreatedAt: time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("Pack: %v", err)
	}
	return rec
}

func importPatchDataLayer(t *testing.T, layers *layer.Store, name, version, prefix string, entries []layer.TarEntry) layer.ArtifactRecord {
	t.Helper()
	var blobBuf bytes.Buffer
	diffID, err := layer.WriteDeterministicTar(t.Context(), &blobBuf, "zstd", entries)
	if err != nil {
		t.Fatalf("WriteDeterministicTar: %v", err)
	}
	blobBytes := blobBuf.Bytes()
	blobDigest := digest.FromBytes(blobBytes)

	cfg := layer.Config{
		Schema:  layer.SchemaVersion,
		Kind:    layer.KindData,
		Name:    name,
		Version: version,
		Prefix:  prefix,
		Compat:  layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
	}
	cfgBytes, _ := json.Marshal(cfg)
	cfgDigest := digest.FromBytes(cfgBytes)

	manifest := ocispec.Manifest{
		Versioned:    specs.Versioned{SchemaVersion: 2},
		MediaType:    layer.MediaTypeOCIImageManifest,
		ArtifactType: layer.MediaTypeBowlLayerArtifact,
		Config: ocispec.Descriptor{
			MediaType: layer.MediaTypeBowlLayerConfig,
			Digest:    cfgDigest,
			Size:      int64(len(cfgBytes)),
		},
		Layers: []ocispec.Descriptor{{
			MediaType: layer.MediaTypeLayerTarZstd,
			Digest:    blobDigest,
			Size:      int64(len(blobBytes)),
			Annotations: map[string]string{
				"org.opencontainers.image.diff_id": diffID.String(),
			},
		}},
	}
	manifestBytes, _ := json.Marshal(manifest)
	manifestDigest := digest.FromBytes(manifestBytes)

	index := ocispec.Index{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: ocispec.MediaTypeImageIndex,
		Manifests: []ocispec.Descriptor{{
			MediaType: layer.MediaTypeOCIImageManifest,
			Digest:    manifestDigest,
			Size:      int64(len(manifestBytes)),
		}},
	}
	indexBytes, _ := json.Marshal(index)

	tarPath := filepath.Join(t.TempDir(), name+".oci.tar")
	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatalf("create oci tar: %v", err)
	}
	tw := tar.NewWriter(f)
	writeEntry := func(p string, data []byte) {
		if err := tw.WriteHeader(&tar.Header{Name: p, Mode: 0o644, Size: int64(len(data))}); err != nil {
			t.Fatalf("tar header %s: %v", p, err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatalf("tar write %s: %v", p, err)
		}
	}
	writeEntry(ocispec.ImageLayoutFile, []byte(`{"imageLayoutVersion":"1.0.0"}`))
	writeEntry(ocispec.ImageIndexFile, indexBytes)
	writeEntry("blobs/sha256/"+manifestDigest.Encoded(), manifestBytes)
	writeEntry("blobs/sha256/"+cfgDigest.Encoded(), cfgBytes)
	writeEntry("blobs/sha256/"+blobDigest.Encoded(), blobBytes)
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	_ = f.Close()

	rec, err := layers.ImportOCILayout(t.Context(), tarPath, layer.ImportOptions{
		Platform: layer.Platform{OS: "linux", Arch: "amd64"},
		Ref:      fmt.Sprintf("local://%s:%s", name, version),
	})
	if err != nil {
		t.Fatalf("ImportOCILayout: %v", err)
	}
	return rec
}

func TestParseEnvfile(t *testing.T) {
	raw := `
# bowl v1.1 envfile
FROM oci://debian:bookworm
PLATFORM linux/amd64
LAYER local://go:1.24
LAYER local://go-mod-cache:v1 /go/pkg/mod overwrite
ENV GOPATH=/go
ENV FOO=bar=baz
WORKDIR /workspace
USER 1000:1000
`
	spec, err := env.ParseEnvfile(raw)
	if err != nil {
		t.Fatalf("ParseEnvfile() error = %v", err)
	}
	if spec.From != "oci://debian:bookworm" ||
		spec.Platform != (layer.Platform{OS: "linux", Arch: "amd64"}) ||
		len(spec.Layers) != 2 ||
		spec.Layers[0] != (env.LayerMount{Ref: "local://go:1.24"}) ||
		spec.Layers[1] != (env.LayerMount{Ref: "local://go-mod-cache:v1", MountPath: "/go/pkg/mod", Strategy: env.StrategyOverwrite}) ||
		spec.Env["GOPATH"] != "/go" ||
		spec.Env["FOO"] != "bar=baz" ||
		spec.Workdir != "/workspace" ||
		spec.User != "1000:1000" {
		t.Fatalf("unexpected spec: %+v", spec)
	}
}

func TestApplyAndVersioning(t *testing.T) {
	ctx := t.Context()
	h := newTestHarness(t)

	rootfs := packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: rootfs
name: debian
version: bookworm
compat:
  os: linux
  arch: amd64
runtime:
  workdir: /root
`, map[string]string{
		"etc/os-release":                         "ID=debian\n",
		"lib/x86_64-linux-gnu/ld-linux-x86-64.so.2": "elf-ld",
	})
	goTool := packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: tool
name: go
version: "1.24"
compat:
  os: linux
  arch: amd64
  abi: glibc
runtime:
  path:
    - /opt/bowl/tools/go/bin
  env:
    GOROOT: /opt/bowl/tools/go
`, map[string]string{
		"bin/go": "go-binary",
	})
	modCache := packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: data
name: go-mod-cache
version: v1
prefix: /go/pkg/mod
`, map[string]string{
		"mod.txt": "cached-mod",
	})

	envfileV1 := `
FROM local://debian:bookworm
PLATFORM linux/amd64
LAYER local://go:1.24
ENV GOPATH=/go
WORKDIR /workspace
USER 1000:1000
`
	v1, err := h.store.Apply(ctx, "bowl", "v1", envfileV1)
	if err != nil {
		t.Fatalf("Apply(v1) error = %v", err)
	}
	if v1.EnvName != "bowl" || v1.Version != "v1" || v1.DetectedABI != layer.ABIGlibc ||
		v1.Runtime.Workdir != "/workspace" || v1.Runtime.User != "1000:1000" ||
		v1.Runtime.Env["GOPATH"] != "/go" || v1.Runtime.Env["GOROOT"] != "/opt/bowl/tools/go" ||
		!slices.Contains(v1.Runtime.Path, "/opt/bowl/tools/go/bin") ||
		v1.DiskSizeBytes <= 0 || v1.InodeCount <= 0 {
		t.Fatalf("unexpected v1: %+v", v1)
	}

	putsAfterV1 := h.objects.Stats().PutOps
	v1Again, err := h.store.Apply(ctx, "bowl", "v1", envfileV1)
	if err != nil || v1Again.EnvfileHash != v1.EnvfileHash || h.objects.Stats().PutOps != putsAfterV1 {
		t.Fatalf("idempotent Apply(v1) = (%+v, %v), puts=%d/%d", v1Again, err, h.objects.Stats().PutOps, putsAfterV1)
	}

	envfileV11 := envfileV1 + "LAYER local://go-mod-cache:v1\n"
	v11, err := h.store.Apply(ctx, "bowl", "v1.1", envfileV11)
	if err != nil {
		t.Fatalf("Apply(v1.1) error = %v", err)
	}
	if delta := h.objects.Stats().PutOps - putsAfterV1; delta != 3 {
		t.Fatalf("objectstore PutOps delta for v1.1 = %d, want 3 (shared blobs must not re-unpack)", delta)
	}
	if len(v11.ArtifactDigests) != 3 || v11.ArtifactDigests[0] != rootfs.Digest || v11.ArtifactDigests[1] != goTool.Digest || v11.ArtifactDigests[2] != modCache.Digest {
		t.Fatalf("unexpected v1.1 artifact digests: %v", v11.ArtifactDigests)
	}

	latestVer, err := h.store.Get(ctx, "bowl", "latest")
	if err != nil || latestVer.Version != "v1.1" {
		t.Fatalf("Get(bowl, latest) = (%+v, %v)", latestVer, err)
	}
	defaultVer, err := h.store.Get(ctx, "bowl", "")
	if err != nil || defaultVer.Version != "v1.1" {
		t.Fatalf("Get(bowl, \"\") = (%+v, %v)", defaultVer, err)
	}
	gotV1, err := h.store.Get(ctx, "bowl", "v1")
	if err != nil || gotV1.Version != "v1" {
		t.Fatalf("Get(bowl, v1) = (%+v, %v)", gotV1, err)
	}
	vers, err := h.store.List(ctx, "bowl")
	if err != nil || len(vers) != 2 || vers[0].Version != "v1" || vers[1].Version != "v1.1" {
		t.Fatalf("List(bowl) = (%+v, %v)", vers, err)
	}
	allVers, err := h.store.List(ctx, "")
	if err != nil || len(allVers) != 2 {
		t.Fatalf("List(\"\") = (%+v, %v)", allVers, err)
	}
}

func TestOpenImageAndMerge(t *testing.T) {
	ctx := t.Context()
	h := newTestHarness(t)

	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: rootfs
name: base
version: "1"
compat:
  os: linux
  arch: amd64
  abi: glibc
`, map[string]string{
		"etc/os-release":        "ID=bowl\n",
		"workspace/keep.txt":    "keep",
		"workspace/replace.txt": "old",
		"workspace/delete.txt":  "gone",
	})
	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: tool
name: go
version: "1.24"
compat:
  os: linux
  arch: amd64
  abi: static
`, map[string]string{
		"bin/go": "go-bin-payload",
	})
	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: data
name: overlay
version: "1"
prefix: /workspace
`, map[string]string{
		"replace.txt": "new",
		"added.txt":   "added",
	})
	importPatchDataLayer(t, h.layers, "patch", "1", "/workspace", []layer.TarEntry{
		{Path: "/workspace", Kind: layer.TarEntryDir, Mode: 0o755},
		{Path: "/workspace/delete.txt", Kind: layer.TarEntryWhiteout},
		{
			Path: "/workspace/patched.txt",
			Kind: layer.TarEntryRegular,
			Mode: 0o644,
			Size: int64(len("patched")),
			Open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("patched")), nil },
		},
	})

	if _, err := h.store.Apply(ctx, "bowl", "v1", `
FROM local://base:1
LAYER local://go:1.24
`); err != nil {
		t.Fatalf("Apply(v1): %v", err)
	}
	if _, err := h.store.Apply(ctx, "bowl", "v1.1", `
FROM local://base:1
LAYER local://go:1.24
LAYER local://overlay:1 /workspace overwrite
LAYER local://patch:1 /workspace patch
`); err != nil {
		t.Fatalf("Apply(v1.1): %v", err)
	}

	imgV1, err := h.store.OpenImage(ctx, "bowl", "v1", 0)
	if err != nil {
		t.Fatalf("OpenImage(v1): %v", err)
	}
	if got := readExt4File(t, imgV1, "/etc/os-release"); got != "ID=bowl\n" {
		t.Fatalf("v1 /etc/os-release = %q", got)
	}
	if got := readExt4File(t, imgV1, "/opt/bowl/tools/go/bin/go"); got != "go-bin-payload" {
		t.Fatalf("v1 /opt/bowl/tools/go/bin/go = %q", got)
	}
	if got := readExt4File(t, imgV1, "/workspace/replace.txt"); got != "old" {
		t.Fatalf("v1 /workspace/replace.txt = %q", got)
	}
	if got := readExt4File(t, imgV1, "/workspace/delete.txt"); got != "gone" {
		t.Fatalf("v1 /workspace/delete.txt = %q", got)
	}

	imgV11, err := h.store.OpenImage(ctx, "bowl", "latest", 0)
	if err != nil {
		t.Fatalf("OpenImage(latest v1.1): %v", err)
	}
	if got := readExt4File(t, imgV11, "/workspace/keep.txt"); got != "keep" {
		t.Fatalf("v1.1 /workspace/keep.txt = %q", got)
	}
	if got := readExt4File(t, imgV11, "/workspace/replace.txt"); got != "new" {
		t.Fatalf("v1.1 /workspace/replace.txt = %q", got)
	}
	if got := readExt4File(t, imgV11, "/workspace/added.txt"); got != "added" {
		t.Fatalf("v1.1 /workspace/added.txt = %q", got)
	}
	if got := readExt4File(t, imgV11, "/workspace/patched.txt"); got != "patched" {
		t.Fatalf("v1.1 /workspace/patched.txt = %q", got)
	}
	if _, ok := lookupExt4Inode(t, imgV11, "/workspace/delete.txt"); ok {
		t.Fatalf("v1.1 /workspace/delete.txt should have been whiteout-deleted")
	}
}

func TestDeleteAndPrune(t *testing.T) {
	ctx := t.Context()
	h := newTestHarness(t)

	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: rootfs
name: base
version: "1"
compat:
  os: linux
  arch: amd64
  abi: static
`, map[string]string{
		"etc/hello.txt": "hello",
	})
	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: data
name: extra
version: "1"
prefix: /data
`, map[string]string{
		"a.txt": "alpha",
	})

	if _, err := h.store.Apply(ctx, "bowl", "v1", "FROM local://base:1\n"); err != nil {
		t.Fatalf("Apply(v1): %v", err)
	}
	if _, err := h.store.Apply(ctx, "bowl", "v2", "FROM local://base:1\nLAYER local://extra:1\n"); err != nil {
		t.Fatalf("Apply(v2): %v", err)
	}

	if err := h.store.Delete(ctx, "bowl", "v1"); err != nil {
		t.Fatalf("Delete(bowl, v1) error = %v", err)
	}
	if _, err := h.store.Get(ctx, "bowl", "v1"); !errors.Is(err, env.ErrNotFound) {
		t.Fatalf("Get(v1 after delete) = %v, want ErrNotFound", err)
	}

	if err := h.store.Delete(ctx, "bowl", ""); err != nil {
		t.Fatalf("Delete(bowl, \"\") error = %v", err)
	}
	if _, err := h.store.Get(ctx, "bowl", "latest"); !errors.Is(err, env.ErrNotFound) {
		t.Fatalf("Get(bowl after delete) = %v, want ErrNotFound", err)
	}

	res, err := h.store.Prune(ctx)
	if err != nil {
		t.Fatalf("Prune() error = %v", err)
	}
	if res.DeletedBlobs != 2 || res.FreedObjects <= 0 {
		t.Fatalf("Prune() = %+v, want DeletedBlobs=2 and FreedObjects>0", res)
	}
	if h.objects.Stats().DeleteOps == 0 {
		t.Fatalf("expected objectstore deletions, got 0")
	}
}

func TestOpenImageExpandAndCache(t *testing.T) {
	ctx := t.Context()
	h := newTestHarness(t)

	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: rootfs
name: base
version: "1"
compat:
  os: linux
  arch: amd64
  abi: static
`, map[string]string{
		"etc/hello.txt": "hello-expand",
	})
	if _, err := h.store.Apply(ctx, "bowl", "v1", "FROM local://base:1\n"); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	baseImg, err := h.store.OpenImage(ctx, "bowl", "v1", 0)
	if err != nil {
		t.Fatalf("OpenImage(base): %v", err)
	}
	readsAfterFirst := h.objects.Stats().ReadAtOps

	expandedImg, err := h.store.OpenImage(ctx, "bowl", "latest", 256<<20)
	if err != nil {
		t.Fatalf("OpenImage(expanded): %v", err)
	}
	if h.objects.Stats().ReadAtOps != readsAfterFirst {
		t.Fatalf("OpenImage did not hit bundle cache: ReadAtOps %d -> %d", readsAfterFirst, h.objects.Stats().ReadAtOps)
	}
	if expandedImg.Version() != "v1" || expandedImg.Size() != 256<<20 || baseImg.Size() != 128<<20 {
		t.Fatalf("unexpected image sizes/version: base=%d expanded=(%s, %d)", baseImg.Size(), expandedImg.Version(), expandedImg.Size())
	}
	var sb [1024]byte
	if _, err := expandedImg.ReadAt(sb[:], 1024); err != nil {
		t.Fatalf("read expanded sb: %v", err)
	}
	if blocks := binary.LittleEndian.Uint32(sb[0x04:0x08]); blocks != 2*32768 {
		t.Fatalf("expanded sb blocks = %d, want %d", blocks, 2*32768)
	}
	if got := readExt4File(t, expandedImg, "/etc/hello.txt"); got != "hello-expand" {
		t.Fatalf("/etc/hello.txt = %q, want hello-expand", got)
	}
}

func TestAgentLayerInjection(t *testing.T) {
	ctx := t.Context()
	h := newTestHarness(t, func(o *env.Options) {
		o.AgentLayerRef = "local://bowl-agent:1"
	})

	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: rootfs
name: base
version: "1"
compat:
  os: linux
  arch: amd64
  abi: glibc
`, map[string]string{
		"etc/os-release": "ID=bowl\n",
	})
	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: tool
name: bowl-agent
version: "1"
compat:
  os: linux
  arch: amd64
  abi: static
`, map[string]string{
		"bin/bowl-agent": "agent-elf",
	})

	if _, err := h.store.Apply(ctx, "bowl", "v1", "FROM local://base:1\n"); err != nil {
		t.Fatalf("Apply with AgentLayerRef: %v", err)
	}
	img, err := h.store.OpenImage(ctx, "bowl", "v1", 0)
	if err != nil {
		t.Fatalf("OpenImage: %v", err)
	}
	if got := readExt4File(t, img, env.SystemAgentBinPath); got != "agent-elf" {
		t.Fatalf("%s = %q, want agent-elf", env.SystemAgentBinPath, got)
	}

	if _, err := h.store.Apply(ctx, "bowl", "v2", "FROM local://base:1\nLAYER local://bowl-agent:1\n"); !errors.Is(err, env.ErrPolicyViolation) {
		t.Fatalf("Apply occupying SystemAgentPrefix = %v, want ErrPolicyViolation", err)
	}
}

func TestDeleteActiveSandboxConflict(t *testing.T) {
	ctx := t.Context()
	h := newTestHarness(t, func(o *env.Options) {
		o.HasActiveSandboxes = func(_ context.Context, name, version string) (bool, error) {
			return name == "bowl" && (version == "" || version == "v1"), nil
		}
	})

	packLayer(t, h.layers, `
schema: bowl.layer/v1
kind: rootfs
name: base
version: "1"
compat:
  os: linux
  arch: amd64
  abi: static
`, map[string]string{
		"etc/hello.txt": "hello",
	})
	if _, err := h.store.Apply(ctx, "bowl", "v1", "FROM local://base:1\n"); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := h.store.Delete(ctx, "bowl", "v1"); !errors.Is(err, env.ErrConflict) {
		t.Fatalf("Delete with active sandbox = %v, want ErrConflict", err)
	}
	if _, err := h.store.Get(ctx, "bowl", "v1"); err != nil {
		t.Fatalf("Get after blocked Delete: %v", err)
	}
}

func readExt4File(t *testing.T, img *env.Image, filePath string) string {
	t.Helper()
	ino, ok := lookupExt4Inode(t, img, filePath)
	if !ok {
		t.Fatalf("ext4 path %q not found", filePath)
	}
	return string(readExt4InodeData(t, img, ino))
}

func lookupExt4Inode(t *testing.T, img *env.Image, filePath string) (uint32, bool) {
	t.Helper()
	var sb [1024]byte
	if _, err := img.ReadAt(sb[:], 1024); err != nil {
		t.Fatalf("read superblock: %v", err)
	}
	if magic := binary.LittleEndian.Uint16(sb[0x38:0x3A]); magic != 0xEF53 {
		t.Fatalf("bad ext4 superblock magic 0x%04x", magic)
	}
	cur := uint32(2)
	for seg := range strings.SplitSeq(strings.TrimPrefix(path.Clean(filePath), "/"), "/") {
		if seg == "" {
			continue
		}
		dirData := readExt4InodeData(t, img, cur)
		found := false
		for off := 0; off+8 <= len(dirData); {
			ino := binary.LittleEndian.Uint32(dirData[off : off+4])
			recLen := int(binary.LittleEndian.Uint16(dirData[off+4 : off+6]))
			nameLen := int(dirData[off+6])
			if recLen < 8 || off+recLen > len(dirData) {
				break
			}
			if ino != 0 && string(dirData[off+8:off+8+nameLen]) == seg {
				cur = ino
				found = true
				break
			}
			off += recLen
		}
		if !found {
			return 0, false
		}
	}
	return cur, true
}

func readExt4InodeData(t *testing.T, img *env.Image, ino uint32) []byte {
	t.Helper()
	blkSize := int64(img.BlockSize())
	var sb [1024]byte
	if _, err := img.ReadAt(sb[:], 1024); err != nil {
		t.Fatalf("read superblock: %v", err)
	}
	inodesPerGroup := binary.LittleEndian.Uint32(sb[0x28:0x2C])
	inodeSize := int64(binary.LittleEndian.Uint16(sb[0x58:0x5A]))
	descSize := int64(binary.LittleEndian.Uint16(sb[0xFE:0x100]))
	if descSize < 32 {
		descSize = 32
	}

	group := (ino - 1) / inodesPerGroup
	idxInGroup := int64((ino - 1) % inodesPerGroup)

	gdBuf := make([]byte, descSize)
	if _, err := img.ReadAt(gdBuf, blkSize+int64(group)*descSize); err != nil {
		t.Fatalf("read group desc %d: %v", group, err)
	}
	itableBlk := uint64(binary.LittleEndian.Uint32(gdBuf[0x08:0x0C]))
	if descSize >= 64 {
		itableBlk |= uint64(binary.LittleEndian.Uint32(gdBuf[0x28:0x2C])) << 32
	}

	inoBuf := make([]byte, inodeSize)
	if _, err := img.ReadAt(inoBuf, int64(itableBlk)*blkSize+idxInGroup*inodeSize); err != nil {
		t.Fatalf("read inode %d: %v", ino, err)
	}
	size := int64(binary.LittleEndian.Uint32(inoBuf[0x04:0x08]))
	if (binary.LittleEndian.Uint16(inoBuf[0x00:0x02]) & 0xF000) == 0x8000 {
		size |= int64(binary.LittleEndian.Uint32(inoBuf[0x6C:0x70])) << 32
	}
	if size == 0 {
		return nil
	}

	ext := inoBuf[0x28 : 0x28+60]
	entries := int(binary.LittleEndian.Uint16(ext[2:4]))
	out := make([]byte, size)
	for i := range entries {
		e := ext[12+i*12 : 24+i*12]
		logicalBlk := int64(binary.LittleEndian.Uint32(e[0:4]))
		blkCount := int64(binary.LittleEndian.Uint16(e[4:6]))
		physBlk := int64(binary.LittleEndian.Uint32(e[8:12])) | (int64(binary.LittleEndian.Uint16(e[6:8])) << 32)
		fileOff := logicalBlk * blkSize
		n := min(blkCount*blkSize, size-fileOff)
		if n > 0 {
			if _, err := img.ReadAt(out[fileOff:fileOff+n], physBlk*blkSize); err != nil {
				t.Fatalf("read inode %d data: %v", ino, err)
			}
		}
	}
	return out
}
