package layer_test

import (
	"errors"
	"io"
	"path/filepath"
	"testing"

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

func TestLayerVolumeExtractAndPruneIntegration(t *testing.T) {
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

	vol, _, err := volStore.CreateVolume(ctx, volume.CreateOptions{
		Name: "extract-sb",
		Kind: volume.KindData,
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	if _, err := volStore.WriteFile(ctx, vol.ID, "main", "/etc/os-release", []byte("ID=ubuntu\n"), volume.WritePathOptions{Mode: 0o644}); err != nil {
		t.Fatalf("WriteFile(os-release): %v", err)
	}
	if _, err := volStore.WriteFile(ctx, vol.ID, "main", "/lib64/ld-linux-x86-64.so.2", []byte("elf"), volume.WritePathOptions{Mode: 0o755}); err != nil {
		t.Fatalf("WriteFile(ld-linux): %v", err)
	}
	if _, err := volStore.WriteFile(ctx, vol.ID, "main", "/var/cache/fresh.txt", []byte("fresh"), volume.WritePathOptions{Mode: 0o644}); err != nil {
		t.Fatalf("WriteFile(fresh.txt): %v", err)
	}
	baseCmt, err := volStore.CommitBranch(ctx, vol.ID, "main", volume.CommitOptions{Message: "base"})
	if err != nil {
		t.Fatalf("CommitBranch(base): %v", err)
	}

	if _, err := volStore.WriteFile(ctx, vol.ID, "main", "/opt/bowl/tools/demo/bin/demo", []byte("demo-v1"), volume.WritePathOptions{Mode: 0o755}); err != nil {
		t.Fatalf("WriteFile(demo): %v", err)
	}
	if _, err := volStore.DeletePath(ctx, vol.ID, "main", "/var/cache/fresh.txt"); err != nil {
		t.Fatalf("DeletePath(fresh.txt): %v", err)
	}
	headCmt, err := volStore.CommitBranch(ctx, vol.ID, "main", volume.CommitOptions{Message: "install demo"})
	if err != nil {
		t.Fatalf("CommitBranch(head): %v", err)
	}

	extSub, err := layerStore.Extract(ctx, layer.ExtractOptions{
		VolumeID: vol.ID,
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
		VolumeID: vol.ID,
		Ref:      string(headCmt.ID),
		Mode:     layer.ExtractModeWhole,
		Name:     "snapshot-whole",
		Version:  "1.0.0",
	})
	if err != nil {
		t.Fatalf("Extract(whole): %v", err)
	}
	if extWhole.DetectedABI != layer.ABIGlibc {
		t.Fatalf("Extract(whole) DetectedABI = %q, want glibc", extWhole.DetectedABI)
	}
	extDiff, err := layerStore.Extract(ctx, layer.ExtractOptions{
		VolumeID: vol.ID,
		Ref:      string(headCmt.ID),
		BaseRef:  string(baseCmt.ID),
		Mode:     layer.ExtractModeDiff,
		Name:     "snapshot-diff",
		Version:  "1.0.0",
	})
	if err != nil {
		t.Fatalf("Extract(diff): %v", err)
	}

	inspectLayer := func(rec layer.ArtifactRecord, strat layer.ConflictStrategy) (map[string]string, []layer.SanitizedEntry) {
		t.Helper()
		metaMap, err := layerStore.GetBlobMeta(ctx, rec.LayerDigests)
		if err != nil {
			t.Fatalf("GetBlobMeta: %v", err)
		}
		meta := metaMap[rec.LayerDigests[0]]
		rc, err := layerStore.Blobs().Open(ctx, rec.LayerDigests[0])
		if err != nil {
			t.Fatalf("Blobs.Open: %v", err)
		}
		defer rc.Close()

		files := make(map[string]string)
		var entries []layer.SanitizedEntry
		opts := layer.SanitizeOptionsForLayer(rec.Config.Kind, rec.Config.Prefix, rec.Config.Prefix, strat)
		if _, err := layer.StreamTar(ctx, rc, meta.MediaType, opts, func(e layer.SanitizedEntry, body io.Reader) error {
			entries = append(entries, e)
			if body != nil {
				data, err := io.ReadAll(body)
				if err != nil {
					return err
				}
				files[e.Path] = string(data)
			}
			return nil
		}); err != nil {
			t.Fatalf("StreamTar: %v", err)
		}
		return files, entries
	}

	subFiles, _ := inspectLayer(extSub, layer.StrategyStrict)
	if subFiles["/opt/bowl/tools/demo/bin/demo"] != "demo-v1" {
		t.Fatalf("subpath files = %+v", subFiles)
	}

	wholeFiles, _ := inspectLayer(extWhole, "")
	if wholeFiles["/etc/os-release"] != "ID=ubuntu\n" || wholeFiles["/opt/bowl/tools/demo/bin/demo"] != "demo-v1" {
		t.Fatalf("whole files = %+v", wholeFiles)
	}

	diffFiles, diffEntries := inspectLayer(extDiff, "")
	if diffFiles["/opt/bowl/tools/demo/bin/demo"] != "demo-v1" {
		t.Fatalf("diff files = %+v", diffFiles)
	}
	var sawFreshWhiteout bool
	for _, e := range diffEntries {
		if e.Kind == layer.TarEntryWhiteout && e.WhiteoutTarget == "/var/cache/fresh.txt" {
			sawFreshWhiteout = true
		}
	}
	if !sawFreshWhiteout {
		t.Fatalf("diff missing whiteout for /var/cache/fresh.txt: %+v", diffEntries)
	}

	if err := layerStore.Delete(ctx, extDiff.Refs[0]); err != nil {
		t.Fatalf("Delete(extDiff ref): %v", err)
	}
	pruneRes, err := layerStore.Prune(ctx, layer.PruneOptions{})
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if pruneRes.DeletedArtifacts != 1 || pruneRes.DeletedBlobs != 3 || pruneRes.ReclaimedBytes <= 0 {
		t.Fatalf("unexpected Prune result: %+v", pruneRes)
	}
	if _, err := layerStore.Get(ctx, extDiff.Digest.String()); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("pruned artifact still found: %v", err)
	}
	if _, err := layerStore.Get(ctx, extWhole.Refs[0]); err != nil {
		t.Fatalf("kept artifact extWhole missing: %v", err)
	}
}
