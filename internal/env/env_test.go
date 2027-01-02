package env_test

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/pkg/pg/pgtest"
)

type testHarness struct {
	pool    *pgxpool.Pool
	objDir  string
	layers  *layer.Store
	objects *objectstore.Store
	store   *env.Store
	cap     *mockSnapshotCapturer
}

type mockSnapshotCapturer struct {
	lastReq   env.SnapshotRequest
	kernelID  string
	vmState   []byte
	mem       []byte
	deltaData []byte
	deltaRuns []env.DiskDeltaRange
}

func (m *mockSnapshotCapturer) Capture(_ context.Context, req env.SnapshotRequest) (env.SnapshotResult, error) {
	m.lastReq = req
	dir, err := os.MkdirTemp("", "mock-golden-*")
	if err != nil {
		return env.SnapshotResult{}, err
	}
	vmState := m.vmState
	if len(vmState) == 0 {
		vmState = []byte("mock-vmstate")
	}
	mem := m.mem
	if len(mem) == 0 {
		mem = make([]byte, 8192)
		copy(mem[:4096], bytes.Repeat([]byte{0xAB}, 4096))
	}
	vmPath := filepath.Join(dir, "vmstate")
	memPath := filepath.Join(dir, "mem")
	deltaPath := filepath.Join(dir, "disk.delta")
	if err := os.WriteFile(vmPath, vmState, 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return env.SnapshotResult{}, err
	}
	if err := os.WriteFile(memPath, mem, 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return env.SnapshotResult{}, err
	}
	if err := os.WriteFile(deltaPath, m.deltaData, 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return env.SnapshotResult{}, err
	}
	kernelID := m.kernelID
	if kernelID == "" {
		kernelID = "sha256:test-kernel"
	}
	return env.SnapshotResult{
		KernelID:      kernelID,
		VMStatePath:   vmPath,
		MemPath:       memPath,
		DiskDeltaPath: deltaPath,
		DiskDeltaRuns: m.deltaRuns,
		Cleanup:       func() error { return os.RemoveAll(dir) },
	}, nil
}

func newTestHarness(t *testing.T, optMutators ...func(*env.Options)) *testHarness {
	t.Helper()
	pool := pgtest.OpenPool(t)
	tmp := t.TempDir()
	objDir := filepath.Join(tmp, "objects")

	layers, err := layer.New(t.Context(), layer.Options{
		DB:      pool,
		DataDir: filepath.Join(tmp, "layers"),
	})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	objects, err := objectstore.New(objectstore.Options{
		DataDir: objDir,
	})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	cap := &mockSnapshotCapturer{}
	opts := env.Options{
		DB:            pool,
		Objects:       objects,
		Layers:        layers,
		DiskSizeBytes: 128 << 20,
		Capturer:      cap,
	}
	for _, fn := range optMutators {
		fn(&opts)
	}
	store, err := env.New(t.Context(), opts)
	if err != nil {
		t.Fatalf("env.New: %v", err)
	}
	return &testHarness{pool: pool, objDir: objDir, layers: layers, objects: objects, store: store, cap: cap}
}

func packLayer(t *testing.T, layers *layer.Store, ref string, cfg layer.Config, files map[string]string, symlinks map[string]string) layer.ArtifactRecord {
	t.Helper()
	dir := t.TempDir()
	for rel, body := range files {
		full := filepath.Join(dir, filepath.FromSlash(strings.TrimPrefix(rel, "/")))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	for rel, target := range symlinks {
		full := filepath.Join(dir, filepath.FromSlash(strings.TrimPrefix(rel, "/")))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir symlink %s: %v", rel, err)
		}
		if err := os.Symlink(target, full); err != nil {
			t.Fatalf("symlink %s -> %s: %v", rel, target, err)
		}
	}
	if cfg.Schema == "" {
		cfg.Schema = layer.SchemaVersion
	}
	rec, err := layers.PackDir(t.Context(), layer.PackDirOptions{
		Dir:       dir,
		Config:    cfg,
		Ref:       ref,
		CreatedAt: time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("PackDir(%s): %v", ref, err)
	}
	return rec
}

func importTarLayer(t *testing.T, layers *layer.Store, ref string, cfg layer.Config, entries []layer.TarEntry) layer.ArtifactRecord {
	t.Helper()
	var blobBuf bytes.Buffer
	diffID, err := layer.WriteDeterministicTar(t.Context(), &blobBuf, "zstd", entries)
	if err != nil {
		t.Fatalf("WriteDeterministicTar: %v", err)
	}
	blobBytes := blobBuf.Bytes()
	blobDigest := digest.FromBytes(blobBytes)

	if cfg.Schema == "" {
		cfg.Schema = layer.SchemaVersion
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

	tarPath := filepath.Join(t.TempDir(), cfg.Name+".oci.tar")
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
		Ref:      ref,
	})
	if err != nil {
		t.Fatalf("ImportOCILayout(%s): %v", ref, err)
	}
	return rec
}

func TestParseEnvfile(t *testing.T) {
	raw := `
# unified semantic block Envfile
PLATFORM linux/amd64
VCPU 4
MEMORY_MB 1024
DISK_SIZE 268435456

ROOTFS docker.io/library/debian:13-slim AS local://debian-bench:v1
  RUN apt-get update && \
      apt-get install -y perl

TOOL local://go:1.24

TOOL AS local://bench-tools:v1
  PREFIX /opt/bowl/tools/bench-tools
  ABI glibc
  COPY ./bin/ /opt/bowl/tools/bench-tools/bin/
  COPY bin /opt/bowl/tools/bench-tools/bin2
  PATH /opt/bowl/tools/bench-tools/bin
  ENV BENCH_HOME=/opt/bowl/tools/bench-tools

DATA local://go-mod-cache:v1 MOUNT /go/pkg/mod STRATEGY overwrite

ENV GOPATH=/go
ENV FOO=bar=baz
WORKDIR /bench/work
USER 1000:1000
`
	spec, err := env.ParseEnvfile(raw)
	if err != nil {
		t.Fatalf("ParseEnvfile() error = %v", err)
	}
	if spec.Platform != (layer.Platform{OS: "linux", Arch: "amd64"}) ||
		spec.VCPU != 4 ||
		spec.MemoryMB != 1024 ||
		spec.DiskSizeBytes != 256<<20 ||
		len(spec.Blocks) != 4 ||
		spec.Blocks[0].Kind != env.BlockRootfs ||
		spec.Blocks[0].Ref != "docker.io/library/debian:13-slim" ||
		spec.Blocks[0].OutputRef != "local://debian-bench:v1" ||
		len(spec.Blocks[0].Ops) != 1 ||
		spec.Blocks[0].Ops[0].Run != "apt-get update && apt-get install -y perl" ||
		spec.Blocks[1].Kind != env.BlockTool || spec.Blocks[1].Ref != "local://go:1.24" ||
		spec.Blocks[2].Kind != env.BlockTool || spec.Blocks[2].OutputRef != "local://bench-tools:v1" ||
		spec.Blocks[2].Prefix != "/opt/bowl/tools/bench-tools" ||
		spec.Blocks[2].ABI != layer.ABIGlibc ||
		len(spec.Blocks[2].Ops) != 2 ||
		!slices.Equal(spec.Blocks[2].Path, []string{"/opt/bowl/tools/bench-tools/bin"}) ||
		spec.Blocks[2].Env["BENCH_HOME"] != "/opt/bowl/tools/bench-tools" ||
		spec.Blocks[3].Kind != env.BlockData ||
		spec.Blocks[3].MountPath != "/go/pkg/mod" ||
		spec.Blocks[3].Strategy != env.StrategyOverwrite ||
		spec.Env["GOPATH"] != "/go" ||
		spec.Env["FOO"] != "bar=baz" ||
		spec.Workdir != "/bench/work" ||
		spec.User != "1000:1000" {
		t.Fatalf("unexpected spec: %+v", spec)
	}
	if got := spec.CopySources(); !slices.Equal(got, []string{"bin"}) {
		t.Fatalf("CopySources() = %v, want [bin]", got)
	}
}

func TestBuildLayersPureCopyTool(t *testing.T) {
	ctx := t.Context()
	h := newTestHarness(t, func(o *env.Options) {
		o.AgentLayerRef = "local://bowl-agent:v1"
	})

	ctxDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(ctxDir, "bowl-agent"), []byte("agent-binary"), 0o755); err != nil {
		t.Fatalf("write bowl-agent: %v", err)
	}

	envfile := `
PLATFORM linux/amd64
TOOL AS local://bowl-agent:v1
  PREFIX /opt/bowl/tools/bowl-agent
  ABI static
  COPY ./bowl-agent /opt/bowl/tools/bowl-agent/bin/bowl-agent
  PATH /opt/bowl/tools/bowl-agent/bin
`
	recs, err := h.store.BuildLayers(ctx, envfile, env.BuildLayersOptions{
		ContextDir: ctxDir,
		Platform:   layer.Platform{OS: "linux", Arch: "amd64"},
	})
	if err != nil {
		t.Fatalf("BuildLayers() error = %v", err)
	}
	if len(recs) != 1 || recs[0].Config.Kind != layer.KindTool || recs[0].Config.Prefix != env.SystemAgentPrefix {
		t.Fatalf("unexpected BuildLayers result: %+v", recs)
	}
	got, err := h.layers.Get(ctx, "local://bowl-agent:v1", layer.Platform{OS: "linux", Arch: "amd64"})
	if err != nil || got.Digest != recs[0].Digest {
		t.Fatalf("layers.Get(bowl-agent) = (%+v, %v)", got, err)
	}
}

type mockRunExecutor struct {
	calls int
	fn    func(req env.RunRequest) (map[string]string, error)
}

func (m *mockRunExecutor) Execute(_ context.Context, req env.RunRequest) (env.RunResult, error) {
	m.calls++
	files, err := m.fn(req)
	if err != nil {
		return env.RunResult{}, err
	}
	diffDir, err := os.MkdirTemp("", "mock-diff-*")
	if err != nil {
		return env.RunResult{}, err
	}
	for p, body := range files {
		full := filepath.Join(diffDir, filepath.FromSlash(strings.TrimPrefix(p, "/")))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			_ = os.RemoveAll(diffDir)
			return env.RunResult{}, err
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			_ = os.RemoveAll(diffDir)
			return env.RunResult{}, err
		}
	}
	return env.RunResult{
		DiffDir: diffDir,
		Cleanup: func() error { return os.RemoveAll(diffDir) },
	}, nil
}

func TestApplyWithRunExecutorAndCache(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	exec := &mockRunExecutor{}
	h := newTestHarness(t, func(o *env.Options) {
		o.Executor = exec
	})

	packLayer(t, h.layers, "local://base:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
	}, map[string]string{
		"etc/os-release": "ID=debian\n",
	}, nil)
	packLayer(t, h.layers, "local://extra:1", layer.Config{
		Kind:    layer.KindData,
		Name:    "extra",
		Version: "1",
		Prefix:  "/data",
		Compat:  layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
	}, map[string]string{
		"data/item.txt": "extra-data",
	}, nil)

	ctxDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(ctxDir, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ctxDir, "bin", "bench"), []byte("bench-bin"), 0o755); err != nil {
		t.Fatalf("write bench: %v", err)
	}

	exec.fn = func(req env.RunRequest) (map[string]string, error) {
		if got := readExt4File(t, req.BaseImage, "/etc/os-release"); got != "ID=debian\n" {
			t.Fatalf("BaseImage /etc/os-release = %q, want ID=debian\\n", got)
		}
		return map[string]string{"/etc/built.txt": "from-run"}, nil
	}

	envfileV1 := `
PLATFORM linux/amd64
ROOTFS local://base:1
  RUN echo built > /etc/built.txt
TOOL AS local://bench-tools:v1
  ABI glibc
  COPY ./bin/ /opt/bowl/tools/bench-tools/bin/
  PATH /opt/bowl/tools/bench-tools/bin
WORKDIR /bench/work
`
	v1, err := h.store.Apply(ctx, "bench", "v1", envfileV1, env.ApplyOptions{ContextDir: ctxDir, Platform: plat})
	if err != nil {
		t.Fatalf("Apply(v1) error = %v", err)
	}
	if exec.calls != 1 || v1.Platform != plat || v1.Runtime.Workdir != "/bench/work" {
		t.Fatalf("unexpected v1=%+v calls=%d", v1, exec.calls)
	}
	if _, err := h.layers.Get(ctx, "local://bench-tools:v1", plat); err != nil {
		t.Fatalf("named tool not registered: %v", err)
	}
	img, err := h.store.OpenImage(ctx, "bench", "v1", plat, 0)
	if err != nil {
		t.Fatalf("OpenImage(v1): %v", err)
	}
	if got := readExt4File(t, img, "/etc/built.txt"); got != "from-run" {
		t.Fatalf("/etc/built.txt = %q, want from-run", got)
	}
	if got := readExt4File(t, img, "/opt/bowl/tools/bench-tools/bin/bench"); got != "bench-bin" {
		t.Fatalf("bench bin = %q, want bench-bin", got)
	}

	envfileV2 := envfileV1 + "DATA local://extra:1\n"
	if _, err := h.store.Apply(ctx, "bench", "v2", envfileV2, env.ApplyOptions{ContextDir: ctxDir, Platform: plat}); err != nil {
		t.Fatalf("Apply(v2) error = %v", err)
	}
	if exec.calls != 1 {
		t.Fatalf("expected cache hit on v2, calls = %d, want 1", exec.calls)
	}

	if _, err := h.store.Apply(ctx, "bench", "v3", envfileV2, env.ApplyOptions{ContextDir: ctxDir, Platform: plat, NoCache: true}); err != nil {
		t.Fatalf("Apply(v3, NoCache) error = %v", err)
	}
	if exec.calls != 2 {
		t.Fatalf("expected NoCache re-run on v3, calls = %d, want 2", exec.calls)
	}

	exec.fn = func(req env.RunRequest) (map[string]string, error) {
		return map[string]string{"/etc/evil": "escape"}, nil
	}
	badEnvfile := `
PLATFORM linux/amd64
ROOTFS local://base:1
TOOL AS local://bad-tool:v1
  PREFIX /opt/bowl/tools/bad-tool
  ABI static
  RUN touch /etc/evil
`
	if _, err := h.store.Apply(ctx, "bench", "v4", badEnvfile, env.ApplyOptions{Platform: plat}); !errors.Is(err, env.ErrPolicyViolation) {
		t.Fatalf("TOOL writing outside PREFIX = %v, want ErrPolicyViolation", err)
	}
}

func TestApplyAndVersioning(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t)

	rootfs := packLayer(t, h.layers, "local://debian:bookworm", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "debian",
		Version: "bookworm",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64"},
		Runtime: &layer.RuntimeConfig{Workdir: "/root"},
	}, map[string]string{
		"etc/os-release": "ID=debian\n",
		"lib/x86_64-linux-gnu/ld-linux-x86-64.so.2": "elf-ld",
	}, nil)
	goTool := packLayer(t, h.layers, "local://go:1.24", layer.Config{
		Kind:    layer.KindTool,
		Name:    "go",
		Version: "1.24",
		Prefix:  "/opt/bowl/tools/go",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
		Runtime: &layer.RuntimeConfig{
			Path: []string{"/opt/bowl/tools/go/bin"},
			Env:  map[string]string{"GOROOT": "/opt/bowl/tools/go"},
		},
	}, map[string]string{
		"opt/bowl/tools/go/bin/go": "go-binary",
	}, nil)
	modCache := packLayer(t, h.layers, "local://go-mod-cache:v1", layer.Config{
		Kind:    layer.KindData,
		Name:    "go-mod-cache",
		Version: "v1",
		Prefix:  "/go/pkg/mod",
		Compat:  layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
	}, map[string]string{
		"go/pkg/mod/mod.txt": "cached-mod",
	}, nil)

	envfileV1 := `
PLATFORM linux/amd64
ROOTFS local://debian:bookworm
TOOL local://go:1.24
ENV GOPATH=/go
WORKDIR /workspace
USER 1000:1000
`
	v1, err := h.store.Apply(ctx, "bowl", "v1", envfileV1, env.ApplyOptions{Platform: plat})
	if err != nil {
		t.Fatalf("Apply(v1) error = %v", err)
	}
	if v1.EnvName != "bowl" || v1.Version != "v1" || v1.Platform != plat || v1.DetectedABI != layer.ABIGlibc ||
		v1.Runtime.Workdir != "/workspace" || v1.Runtime.User != "1000:1000" ||
		v1.Runtime.Env["GOPATH"] != "/go" || v1.Runtime.Env["GOROOT"] != "/opt/bowl/tools/go" ||
		!slices.Contains(v1.Runtime.Path, "/opt/bowl/tools/go/bin") ||
		v1.DiskSizeBytes <= 0 || v1.InodeCount <= 0 {
		t.Fatalf("unexpected v1: %+v", v1)
	}

	putsAfterV1 := h.objects.Stats().PutOps
	v1Again, err := h.store.Apply(ctx, "bowl", "v1", envfileV1, env.ApplyOptions{Platform: plat})
	if err != nil || v1Again.EnvfileHash != v1.EnvfileHash || h.objects.Stats().PutOps != putsAfterV1 {
		t.Fatalf("idempotent Apply(v1) = (%+v, %v), puts=%d/%d", v1Again, err, h.objects.Stats().PutOps, putsAfterV1)
	}

	envfileV11 := envfileV1 + "DATA local://go-mod-cache:v1\n"
	v11, err := h.store.Apply(ctx, "bowl", "v1.1", envfileV11, env.ApplyOptions{Platform: plat})
	if err != nil {
		t.Fatalf("Apply(v1.1) error = %v", err)
	}
	if len(v11.ArtifactDigests) != 3 || v11.ArtifactDigests[0] != rootfs.Digest || v11.ArtifactDigests[1] != goTool.Digest || v11.ArtifactDigests[2] != modCache.Digest {
		t.Fatalf("unexpected v1.1 artifact digests: %v", v11.ArtifactDigests)
	}

	latestVer, err := h.store.Get(ctx, "bowl", "latest", plat)
	if err != nil || latestVer.Version != "v1.1" {
		t.Fatalf("Get(bowl, latest) = (%+v, %v)", latestVer, err)
	}
	vers, err := h.store.List(ctx, "bowl", layer.Platform{})
	if err != nil || len(vers) != 2 || vers[0].Version != "v1" || vers[1].Version != "v1.1" {
		t.Fatalf("List(bowl) = (%+v, %v)", vers, err)
	}
}

func TestOpenImageAndMerge(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t)

	packLayer(t, h.layers, "local://base:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
	}, map[string]string{
		"usr/bin/sh":            "dash-bin",
		"usr/bin/gone":          "to-delete",
		"workspace/keep.txt":    "keep",
		"workspace/replace.txt": "old",
		"workspace/delete.txt":  "gone",
	}, map[string]string{
		"bin": "usr/bin",
	})

	importTarLayer(t, h.layers, "local://base-diff:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base-diff",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
	}, []layer.TarEntry{
		{Path: "/bin", Kind: layer.TarEntryDir, Mode: 0o755},
		{Path: "/bin/gone", Kind: layer.TarEntryWhiteout},
		{
			Path: "/bin/grep",
			Kind: layer.TarEntryRegular,
			Mode: 0o755,
			Size: int64(len("grep-bin")),
			Open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("grep-bin")), nil },
		},
		{Path: "/bin/egrep", Kind: layer.TarEntryHardlink, LinkTarget: "/bin/grep"},
	})

	packLayer(t, h.layers, "local://overlay:1", layer.Config{
		Kind:    layer.KindData,
		Name:    "overlay",
		Version: "1",
		Prefix:  "/workspace",
		Compat:  layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
	}, map[string]string{
		"workspace/replace.txt": "new",
		"workspace/added.txt":   "added",
	}, nil)
	importTarLayer(t, h.layers, "local://patch:1", layer.Config{
		Kind:    layer.KindData,
		Name:    "patch",
		Version: "1",
		Prefix:  "/workspace",
		Compat:  layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
	}, []layer.TarEntry{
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
PLATFORM linux/amd64
ROOTFS local://base:1
ROOTFS local://base-diff:1
DATA local://overlay:1 MOUNT /workspace STRATEGY overwrite
DATA local://patch:1 MOUNT /workspace STRATEGY patch
`, env.ApplyOptions{Platform: plat}); err != nil {
		t.Fatalf("Apply(v1): %v", err)
	}

	img, err := h.store.OpenImage(ctx, "bowl", "v1", plat, 0)
	if err != nil {
		t.Fatalf("OpenImage(v1): %v", err)
	}
	if target := readExt4Symlink(t, img, "/bin"); target != "usr/bin" {
		t.Fatalf("/bin symlink target = %q, want usr/bin", target)
	}
	if got := readExt4File(t, img, "/usr/bin/sh"); got != "dash-bin" {
		t.Fatalf("/usr/bin/sh = %q", got)
	}
	if got := readExt4File(t, img, "/usr/bin/grep"); got != "grep-bin" {
		t.Fatalf("/usr/bin/grep = %q", got)
	}
	if got := readExt4File(t, img, "/usr/bin/egrep"); got != "grep-bin" {
		t.Fatalf("/usr/bin/egrep = %q", got)
	}
	if _, ok := lookupExt4Inode(t, img, "/usr/bin/gone"); ok {
		t.Fatalf("/usr/bin/gone should have been whiteout-deleted via /bin/gone")
	}
	if got := readExt4File(t, img, "/workspace/replace.txt"); got != "new" {
		t.Fatalf("/workspace/replace.txt = %q", got)
	}
	if got := readExt4File(t, img, "/workspace/patched.txt"); got != "patched" {
		t.Fatalf("/workspace/patched.txt = %q", got)
	}
	if _, ok := lookupExt4Inode(t, img, "/workspace/delete.txt"); ok {
		t.Fatalf("/workspace/delete.txt should have been whiteout-deleted")
	}
}

func TestDeleteAndPrune(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t)

	packLayer(t, h.layers, "local://base:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
	}, map[string]string{"etc/hello.txt": "hello"}, nil)
	packLayer(t, h.layers, "local://extra:1", layer.Config{
		Kind:    layer.KindData,
		Name:    "extra",
		Version: "1",
		Prefix:  "/data",
		Compat:  layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
	}, map[string]string{"data/a.txt": "alpha"}, nil)

	if _, err := h.store.Apply(ctx, "bowl", "v1", "PLATFORM linux/amd64\nROOTFS local://base:1\n", env.ApplyOptions{Platform: plat}); err != nil {
		t.Fatalf("Apply(v1): %v", err)
	}
	if _, err := h.store.Apply(ctx, "bowl", "v2", "PLATFORM linux/amd64\nROOTFS local://base:1\nDATA local://extra:1\n", env.ApplyOptions{Platform: plat}); err != nil {
		t.Fatalf("Apply(v2): %v", err)
	}

	if err := h.store.Delete(ctx, "bowl", "v1", plat); err != nil {
		t.Fatalf("Delete(bowl, v1) error = %v", err)
	}
	if _, err := h.store.Get(ctx, "bowl", "v1", plat); !errors.Is(err, env.ErrNotFound) {
		t.Fatalf("Get(v1 after delete) = %v, want ErrNotFound", err)
	}

	if err := h.store.Delete(ctx, "bowl", "", layer.Platform{}); err != nil {
		t.Fatalf("Delete(bowl, \"\") error = %v", err)
	}
	res, err := h.store.Prune(ctx)
	if err != nil {
		t.Fatalf("Prune() error = %v", err)
	}
	if res.DeletedBlobs != 2 || res.FreedObjects <= 0 {
		t.Fatalf("Prune() = %+v, want DeletedBlobs=2 and FreedObjects>0", res)
	}
}

func TestOpenImageExpandAndCache(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t)

	packLayer(t, h.layers, "local://base:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
	}, map[string]string{"etc/hello.txt": "hello-expand"}, nil)
	if _, err := h.store.Apply(ctx, "bowl", "v1", "PLATFORM linux/amd64\nROOTFS local://base:1\n", env.ApplyOptions{Platform: plat}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	baseImg, err := h.store.OpenImage(ctx, "bowl", "v1", plat, 0)
	if err != nil {
		t.Fatalf("OpenImage(base): %v", err)
	}
	readsAfterFirst := h.objects.Stats().ReadAtOps

	expandedImg, err := h.store.OpenImage(ctx, "bowl", "latest", plat, 256<<20)
	if err != nil {
		t.Fatalf("OpenImage(expanded): %v", err)
	}
	if h.objects.Stats().ReadAtOps != readsAfterFirst {
		t.Fatalf("OpenImage did not hit bundle cache: ReadAtOps %d -> %d", readsAfterFirst, h.objects.Stats().ReadAtOps)
	}
	if expandedImg.Version() != "v1" || expandedImg.Size() != 256<<20 || baseImg.Size() != 128<<20 {
		t.Fatalf("unexpected image sizes/version: base=%d expanded=(%s, %d)", baseImg.Size(), expandedImg.Version(), expandedImg.Size())
	}
	if got := readExt4File(t, expandedImg, "/etc/hello.txt"); got != "hello-expand" {
		t.Fatalf("/etc/hello.txt = %q, want hello-expand", got)
	}
}

func TestAgentLayerInjection(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t, func(o *env.Options) {
		o.AgentLayerRef = "local://bowl-agent:1"
	})

	packLayer(t, h.layers, "local://base:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
	}, map[string]string{"etc/os-release": "ID=bowl\n"}, nil)
	packLayer(t, h.layers, "local://bowl-agent:1", layer.Config{
		Kind:    layer.KindTool,
		Name:    "bowl-agent",
		Version: "1",
		Prefix:  env.SystemAgentPrefix,
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
	}, map[string]string{"opt/bowl/tools/bowl-agent/bin/bowl-agent": "agent-elf"}, nil)

	if _, err := h.store.Apply(ctx, "bowl", "v1", "PLATFORM linux/amd64\nROOTFS local://base:1\n", env.ApplyOptions{Platform: plat}); err != nil {
		t.Fatalf("Apply with AgentLayerRef: %v", err)
	}
	img, err := h.store.OpenImage(ctx, "bowl", "v1", plat, 0)
	if err != nil {
		t.Fatalf("OpenImage: %v", err)
	}
	if got := readExt4File(t, img, env.SystemAgentBinPath); got != "agent-elf" {
		t.Fatalf("%s = %q, want agent-elf", env.SystemAgentBinPath, got)
	}

	if _, err := h.store.Apply(ctx, "bowl", "v2", "PLATFORM linux/amd64\nROOTFS local://base:1\nTOOL local://bowl-agent:1\n", env.ApplyOptions{Platform: plat}); !errors.Is(err, env.ErrPolicyViolation) {
		t.Fatalf("Apply occupying SystemAgentPrefix = %v, want ErrPolicyViolation", err)
	}
}

func TestDeleteActiveSandboxConflict(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t, func(o *env.Options) {
		o.HasActiveSandboxes = func(_ context.Context, name, version string) (bool, error) {
			return name == "bowl" && (version == "" || version == "v1"), nil
		}
	})

	packLayer(t, h.layers, "local://base:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
	}, map[string]string{"etc/hello.txt": "hello"}, nil)
	if _, err := h.store.Apply(ctx, "bowl", "v1", "PLATFORM linux/amd64\nROOTFS local://base:1\n", env.ApplyOptions{Platform: plat}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := h.store.Delete(ctx, "bowl", "v1", plat); !errors.Is(err, env.ErrConflict) {
		t.Fatalf("Delete with active sandbox = %v, want ErrConflict", err)
	}
}

func TestGoldenSnapshotLifecycleAndGC(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t)

	dirtyBlock := bytes.Repeat([]byte{0x5C}, 4096)
	h.cap.kernelID = "sha256:kernel-golden-1"
	h.cap.vmState = []byte("golden-vmstate-payload")
	memBuf := make([]byte, 3*4096)
	copy(memBuf[0:4096], bytes.Repeat([]byte{0x11}, 4096))
	copy(memBuf[8192:12288], bytes.Repeat([]byte{0x22}, 4096))
	h.cap.mem = memBuf
	h.cap.deltaData = dirtyBlock
	h.cap.deltaRuns = []env.DiskDeltaRange{
		{StartLBA: 500, BlockCount: 1},
		{StartLBA: 501, BlockCount: 1, Zeroed: true},
	}

	packLayer(t, h.layers, "local://base:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
	}, map[string]string{"etc/hello.txt": "hello-golden"}, nil)

	envfile := `
PLATFORM linux/amd64
VCPU 4
MEMORY_MB 1024
DISK_SIZE 268435456
ROOTFS local://base:1
`
	v, err := h.store.Apply(ctx, "golden", "v1", envfile, env.ApplyOptions{Platform: plat})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if v.VCPU != 4 || v.MemoryMB != 1024 || v.DiskSizeBytes != 256<<20 ||
		v.GoldenSnapshot.KernelID != "sha256:kernel-golden-1" ||
		v.GoldenSnapshot.VMStateBytes != int64(len(h.cap.vmState)) ||
		v.GoldenSnapshot.MemSizeBytes != 3*4096 ||
		v.GoldenSnapshot.MemStoredBytes != 2*4096 ||
		v.GoldenSnapshot.DiskDeltaBytes != 4096 {
		t.Fatalf("unexpected version metadata: %+v", v)
	}
	if h.cap.lastReq.VCPU != 4 || h.cap.lastReq.MemoryMB != 1024 || h.cap.lastReq.BaseImage.Size() != 256<<20 {
		t.Fatalf("unexpected capture request: %+v", h.cap.lastReq)
	}

	got, err := h.store.Get(ctx, "golden", "v1", plat)
	if err != nil || got.VCPU != 4 || got.MemoryMB != 1024 || got.GoldenSnapshot != v.GoldenSnapshot {
		t.Fatalf("Get = (%+v, %v)", got, err)
	}

	snap, err := h.store.OpenGoldenSnapshot(ctx, "golden", "v1", plat)
	if err != nil {
		t.Fatalf("OpenGoldenSnapshot: %v", err)
	}
	if len(snap.MemExtents) != 2 || snap.MemExtents[0].Offset != 0 || snap.MemExtents[1].Offset != 8192 {
		t.Fatalf("unexpected sparse MemExtents: %+v", snap.MemExtents)
	}
	vmState, err := snap.ReadVMState(ctx)
	if err != nil || !bytes.Equal(vmState, h.cap.vmState) {
		t.Fatalf("ReadVMState = (%q, %v), want %q", vmState, err, h.cap.vmState)
	}
	page := make([]byte, 4096)
	if ok, err := snap.ReadMemPage(ctx, page, 0); err != nil || !ok || !bytes.Equal(page, memBuf[0:4096]) {
		t.Fatalf("ReadMemPage(0) = (ok=%v, err=%v)", ok, err)
	}
	if ok, err := snap.ReadMemPage(ctx, page, 4096); err != nil || ok {
		t.Fatalf("ReadMemPage(4096) = (ok=%v, err=%v), want zero page", ok, err)
	}
	if ok, err := snap.ReadMemPage(ctx, page, 8192); err != nil || !ok || !bytes.Equal(page, memBuf[8192:12288]) {
		t.Fatalf("ReadMemPage(8192) = (ok=%v, err=%v)", ok, err)
	}
	buf := make([]byte, 8192)
	if _, err := snap.Image.ReadAt(buf, 500*4096); err != nil {
		t.Fatalf("ReadAt disk delta: %v", err)
	}
	if !bytes.Equal(buf[:4096], dirtyBlock) || !bytes.Equal(buf[4096:], make([]byte, 4096)) {
		t.Fatalf("disk delta overlay mismatch")
	}
	if text := readExt4File(t, snap.Image, "/etc/hello.txt"); text != "hello-golden" {
		t.Fatalf("ext4 read = %q, want hello-golden", text)
	}

	if _, err := h.store.OpenImage(ctx, "golden", "v1", plat, 512<<20); !errors.Is(err, env.ErrInvalidInput) {
		t.Fatalf("OpenImage mismatched disk size = %v, want ErrInvalidInput", err)
	}

	if err := h.store.Delete(ctx, "golden", "v1", plat); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := h.store.Prune(ctx); err != nil {
		t.Fatalf("Prune: %v", err)
	}
	var refCount int64
	if err := h.pool.QueryRow(ctx, "SELECT COUNT(*) FROM env.object_refs").Scan(&refCount); err != nil {
		t.Fatalf("count object_refs: %v", err)
	}
	if refCount != 0 {
		t.Fatalf("env.object_refs count = %d, want 0", refCount)
	}
	var remainingFiles int
	_ = filepath.WalkDir(h.objDir, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			remainingFiles++
		}
		return nil
	})
	if remainingFiles != 0 {
		t.Fatalf("objectstore still has %d leaked files", remainingFiles)
	}
}

func TestApplyFailFastWithoutCapturer(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t, func(o *env.Options) {
		o.Capturer = nil
	})
	if _, err := h.store.Apply(ctx, "bowl", "v1", "PLATFORM linux/amd64\nROOTFS local://base:1\n", env.ApplyOptions{Platform: plat}); !errors.Is(err, env.ErrInvalidInput) {
		t.Fatalf("Apply without capturer = %v, want ErrInvalidInput", err)
	}
}

func TestPublishSnapshotAndSourceDeletion(t *testing.T) {
	ctx := t.Context()
	plat := layer.Platform{OS: "linux", Arch: "amd64"}
	h := newTestHarness(t)

	baseBlk := bytes.Repeat([]byte{0x1A}, 4096)
	baseBlk2 := bytes.Repeat([]byte{0x2B}, 4096)
	h.cap.kernelID = "sha256:k-pub"
	h.cap.vmState = []byte("vm-v1")
	h.cap.deltaData = append(slices.Clone(baseBlk), baseBlk2...)
	h.cap.deltaRuns = []env.DiskDeltaRange{{StartLBA: 600, BlockCount: 2}}

	packLayer(t, h.layers, "local://base:1", layer.Config{
		Kind:    layer.KindRootfs,
		Name:    "base",
		Version: "1",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
	}, map[string]string{"etc/hello.txt": "hello-pub"}, nil)

	envfile := "PLATFORM linux/amd64\nVCPU 4\nMEMORY_MB 1024\nDISK_SIZE 268435456\nROOTFS local://base:1\n"
	if _, err := h.store.Apply(ctx, "app", "v1", envfile, env.ApplyOptions{Platform: plat}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	tmp := t.TempDir()
	vm2 := []byte("vm-v2-mutated")
	mem2 := make([]byte, 2*4096)
	copy(mem2[:4096], bytes.Repeat([]byte{0x77}, 4096))
	overBlk := bytes.Repeat([]byte{0x9F}, 4096)
	vmPath := filepath.Join(tmp, "vmstate")
	memPath := filepath.Join(tmp, "mem")
	deltaPath := filepath.Join(tmp, "disk.delta")
	if err := os.WriteFile(vmPath, vm2, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(memPath, mem2, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(deltaPath, overBlk, 0o600); err != nil {
		t.Fatal(err)
	}

	pub, err := h.store.PublishSnapshot(ctx, env.PublishSnapshotRequest{
		SourceEnvName:    "app",
		SourceEnvVersion: "v1",
		Platform:         plat,
		TargetEnvName:    "app",
		TargetVersion:    "snap-1",
		Snapshot: env.SnapshotResult{
			KernelID:      "sha256:k-pub",
			VMStatePath:   vmPath,
			MemPath:       memPath,
			DiskDeltaPath: deltaPath,
			DiskDeltaRuns: []env.DiskDeltaRange{{StartLBA: 601, BlockCount: 1}},
		},
	})
	if err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if pub.VCPU != 4 || pub.MemoryMB != 1024 || pub.DiskSizeBytes != 256<<20 || pub.GoldenSnapshot.DiskDeltaBytes != 2*4096 {
		t.Fatalf("unexpected published version: %+v", pub)
	}

	if _, err := h.store.Apply(ctx, "app", "snap-1", envfile, env.ApplyOptions{Platform: plat}); !errors.Is(err, env.ErrAlreadyExists) {
		t.Fatalf("Apply colliding with published snapshot = %v, want ErrAlreadyExists", err)
	}
	if err := h.store.Delete(ctx, "app", "v1", plat); err != nil {
		t.Fatalf("Delete source env: %v", err)
	}
	if _, err := h.store.Prune(ctx); err != nil {
		t.Fatalf("Prune: %v", err)
	}

	snap, err := h.store.OpenGoldenSnapshot(ctx, "app", "snap-1", plat)
	if err != nil {
		t.Fatalf("OpenGoldenSnapshot(snap-1): %v", err)
	}
	gotVM, err := snap.ReadVMState(ctx)
	if err != nil || !bytes.Equal(gotVM, vm2) {
		t.Fatalf("ReadVMState = (%q, %v), want %q", gotVM, err, vm2)
	}
	page := make([]byte, 4096)
	if ok, err := snap.ReadMemPage(ctx, page, 0); err != nil || !ok || !bytes.Equal(page, mem2[:4096]) {
		t.Fatalf("ReadMemPage(0) = (%v, %v)", ok, err)
	}
	diskBuf := make([]byte, 2*4096)
	if _, err := snap.Image.ReadAt(diskBuf, 600*4096); err != nil {
		t.Fatalf("ReadAt merged delta: %v", err)
	}
	if !bytes.Equal(diskBuf[:4096], baseBlk) || !bytes.Equal(diskBuf[4096:], overBlk) {
		t.Fatalf("merged disk delta mismatch")
	}
	if got := readExt4File(t, snap.Image, "/etc/hello.txt"); got != "hello-pub" {
		t.Fatalf("ext4 file = %q, want hello-pub", got)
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

func readExt4Symlink(t *testing.T, img *env.Image, filePath string) string {
	t.Helper()
	ino, ok := lookupExt4Inode(t, img, filePath)
	if !ok {
		t.Fatalf("ext4 symlink %q not found", filePath)
	}
	inoBuf := readExt4RawInode(t, img, ino)
	if mode := binary.LittleEndian.Uint16(inoBuf[0x00:0x02]); (mode & 0xF000) != 0xA000 {
		t.Fatalf("ext4 path %q mode = 0x%x, want symlink (0xA000)", filePath, mode)
	}
	size := int64(binary.LittleEndian.Uint32(inoBuf[0x04:0x08]))
	if size <= 60 {
		return string(inoBuf[0x28 : 0x28+size])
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

func readExt4RawInode(t *testing.T, img *env.Image, ino uint32) []byte {
	t.Helper()
	blkSize := int64(img.BlockSize())
	var sb [1024]byte
	if _, err := img.ReadAt(sb[:], 1024); err != nil {
		t.Fatalf("read superblock: %v", err)
	}
	inodesPerGroup := binary.LittleEndian.Uint32(sb[0x28:0x2C])
	inodeSize := int64(binary.LittleEndian.Uint16(sb[0x58:0x5A]))
	descSize := max(int64(binary.LittleEndian.Uint16(sb[0xFE:0x100])), 32)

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
	return inoBuf
}

func readExt4InodeData(t *testing.T, img *env.Image, ino uint32) []byte {
	t.Helper()
	blkSize := int64(img.BlockSize())
	inoBuf := readExt4RawInode(t, img, ino)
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
