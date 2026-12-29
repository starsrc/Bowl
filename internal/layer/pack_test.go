package layer

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/pg/pgtest"
)

func TestStorePackInspectTagDeletePruneAndLayout(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	fixedNow := time.Date(2026, 12, 29, 7, 30, 0, 0, time.UTC)
	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
		Now:     func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	toolDir := filepath.Join(t.TempDir(), "uv-src")
	if err := os.MkdirAll(filepath.Join(toolDir, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(toolDir, "bin", "uv"), []byte("#!/bin/sh\necho uv\n"), 0o755); err != nil {
		t.Fatalf("write uv: %v", err)
	}
	if err := os.Symlink("uv", filepath.Join(toolDir, "bin", "uvx")); err != nil {
		t.Fatalf("symlink uvx: %v", err)
	}
	yamlContent := `schema: bowl.layer/v1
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
`
	if err := os.WriteFile(filepath.Join(toolDir, DefaultManifestFilename), []byte(yamlContent), 0o644); err != nil {
		t.Fatalf("write bowl-layer.yaml: %v", err)
	}

	rec1, err := store.Pack(ctx, PackOptions{Dir: toolDir, CreatedAt: fixedNow})
	if err != nil {
		t.Fatalf("Pack(1) error = %v", err)
	}
	rec2, err := store.Pack(ctx, PackOptions{Dir: toolDir, CreatedAt: fixedNow})
	if err != nil {
		t.Fatalf("Pack(2) error = %v", err)
	}
	if rec1.Digest != rec2.Digest {
		t.Fatalf("Pack() not deterministic: %s != %s", rec1.Digest, rec2.Digest)
	}
	if rec1.ArtifactType != MediaTypeBowlLayerArtifact || rec1.Config.Prefix != "/opt/bowl/tools/uv" {
		t.Fatalf("unexpected packed record: %+v", rec1)
	}
	if !slices.Contains(rec1.Refs, "local://uv:0.6.12") {
		t.Fatalf("refs = %v, want local://uv:0.6.12", rec1.Refs)
	}

	if err := store.Tag(ctx, "local://uv:latest", rec1.Digest); err != nil {
		t.Fatalf("Tag() error = %v", err)
	}
	resolved, err := store.ResolveRef(ctx, "local://uv:latest")
	if err != nil || resolved != rec1.Digest {
		t.Fatalf("ResolveRef() = (%s, %v), want %s", resolved, err, rec1.Digest)
	}
	byDigest, err := store.Get(ctx, rec1.Digest.String())
	if err != nil || len(byDigest.Refs) != 2 {
		t.Fatalf("Get(digest) = (%+v, %v)", byDigest, err)
	}

	listTool, err := store.List(ctx, ListFilter{Kind: KindTool})
	if err != nil || len(listTool) != 1 {
		t.Fatalf("List(tool) = (%d, %v), want 1", len(listTool), err)
	}
	listData, err := store.List(ctx, ListFilter{Kind: KindData})
	if err != nil || len(listData) != 0 {
		t.Fatalf("List(data) = (%d, %v), want 0", len(listData), err)
	}

	layoutPath := filepath.Join(t.TempDir(), "uv.oci.tar")
	if err := store.ExportOCILayout(ctx, "local://uv:0.6.12", layoutPath); err != nil {
		t.Fatalf("ExportOCILayout() error = %v", err)
	}

	if err := store.Delete(ctx, rec1.Digest.String()); !errors.Is(err, ErrConflict) {
		t.Fatalf("Delete(referenced digest) = %v, want ErrConflict", err)
	}
	if err := store.Delete(ctx, "local://uv:0.6.12"); err != nil {
		t.Fatalf("Delete(ref 1) error = %v", err)
	}
	pruneKeep, err := store.Prune(ctx, PruneOptions{})
	if err != nil || pruneKeep.DeletedArtifacts != 0 || pruneKeep.DeletedBlobs != 0 {
		t.Fatalf("Prune(still tagged) = (%+v, %v), want 0 deleted", pruneKeep, err)
	}

	if err := store.Delete(ctx, "local://uv:latest"); err != nil {
		t.Fatalf("Delete(ref 2) error = %v", err)
	}
	pruneAll, err := store.Prune(ctx, PruneOptions{})
	if err != nil {
		t.Fatalf("Prune(unreferenced) error = %v", err)
	}
	if pruneAll.DeletedArtifacts != 1 || pruneAll.DeletedBlobs != 3 || pruneAll.ReclaimedBytes <= 0 {
		t.Fatalf("unexpected Prune result: %+v", pruneAll)
	}

	reimported, err := store.ImportOCILayout(ctx, layoutPath, ImportOptions{
		PinnedDigest: rec1.Digest,
		Ref:          "local://uv:imported",
	})
	if err != nil {
		t.Fatalf("ImportOCILayout() error = %v", err)
	}
	if reimported.Digest != rec1.Digest {
		t.Fatalf("reimported digest = %s, want %s", reimported.Digest, rec1.Digest)
	}
}

func TestPackRejectsPolicyViolations(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	whDir := filepath.Join(t.TempDir(), "bad-wh")
	if err := os.MkdirAll(whDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(whDir, ".wh.secret"), nil, 0o644); err != nil {
		t.Fatalf("write whiteout: %v", err)
	}
	if err := os.WriteFile(filepath.Join(whDir, DefaultManifestFilename), []byte(`schema: bowl.layer/v1
kind: tool
name: badtool
version: 1.0.0
compat:
  os: linux
  arch: amd64
  abi: static
`), 0o644); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	if _, err := store.Pack(ctx, PackOptions{Dir: whDir}); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("Pack(whiteout in tool) = %v, want ErrPolicyViolation", err)
	}

	suidDir := filepath.Join(t.TempDir(), "bad-suid")
	if err := os.MkdirAll(suidDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	suidPath := filepath.Join(suidDir, "suidbin")
	if err := os.WriteFile(suidPath, []byte("x"), 0o755); err != nil {
		t.Fatalf("write suidbin: %v", err)
	}
	if err := os.Chmod(suidPath, 0o755|os.ModeSetuid); err != nil {
		t.Fatalf("chmod setuid: %v", err)
	}
	if err := os.WriteFile(filepath.Join(suidDir, DefaultManifestFilename), []byte(`schema: bowl.layer/v1
kind: data
name: baddata
version: 1.0.0
prefix: /workspace/data
`), 0o644); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	if _, err := store.Pack(ctx, PackOptions{Dir: suidDir}); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("Pack(setuid in data) = %v, want ErrPolicyViolation", err)
	}
}
