package control

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume"
)

type mockLayerStore struct {
	records        map[string]layer.ArtifactRecord
	lastPullRef    string
	lastPullOpts   layer.PullOptions
	lastPushLocal  string
	lastPushTarget string
	lastPackOpts   layer.PackOptions
	lastExtract    layer.ExtractOptions
	lastExportRef  string
	lastExportDest string
	lastCompose    layer.ComposeSpec
	deletedRefs    []string
	pruneRes       layer.PruneResult
	composeRes     layer.ComposeResult
	forceErr       error
}

func newMockLayerStore() *mockLayerStore {
	now := time.Now().UTC()
	dgst := digest.FromString("manifest-uv")
	rec := layer.ArtifactRecord{
		Digest:       dgst,
		MediaType:    layer.MediaTypeOCIImageManifest,
		ArtifactType: layer.MediaTypeBowlLayerArtifact,
		ConfigDigest: digest.FromString("cfg-uv"),
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindTool,
			Name:    "uv",
			Version: "0.6.12",
			Prefix:  "/opt/bowl/tools/uv",
			Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
			Runtime: &layer.RuntimeConfig{
				Path: []string{"/opt/bowl/tools/uv/bin"},
				Env:  map[string]string{"UV_CACHE_DIR": "/tmp/uv"},
			},
		},
		Runtime: layer.RuntimeConfig{
			Path: []string{"/opt/bowl/tools/uv/bin"},
			Env:  map[string]string{"UV_CACHE_DIR": "/tmp/uv"},
		},
		LayerDigests: []digest.Digest{digest.FromString("blob-uv")},
		TotalSize:    1024,
		Refs:         []string{"oci://ghcr.io/starsrc/uv:0.6.12", "local://uv:0.6.12"},
		CreatedAt:    now,
	}
	return &mockLayerStore{
		records: map[string]layer.ArtifactRecord{
			dgst.String():                   rec,
			"oci://ghcr.io/starsrc/uv:0.6.12": rec,
			"local://uv:0.6.12":             rec,
		},
		pruneRes: layer.PruneResult{
			DeletedArtifacts:      1,
			DeletedBlobs:          2,
			ReclaimedBytes:        4096,
			EvictedComposeEntries: 1,
		},
		composeRes: layer.ComposeResult{
			TreeID: "composed-tree-1",
			Usage:  volume.Usage{Bytes: 2048, Files: 5},
			Runtime: layer.RuntimeConfig{
				Path:    []string{"/opt/bowl/tools/uv/bin", "/usr/bin"},
				Env:     map[string]string{"UV_CACHE_DIR": "/tmp/uv"},
				Workdir: "/workspace",
				User:    "root",
			},
			LayerRefs: []string{"oci://ubuntu:24.04", "oci://ghcr.io/starsrc/uv:0.6.12"},
		},
	}
}

func (m *mockLayerStore) Pull(_ context.Context, ref string, opts layer.PullOptions) (layer.ArtifactRecord, error) {
	if m.forceErr != nil {
		return layer.ArtifactRecord{}, m.forceErr
	}
	m.lastPullRef = ref
	m.lastPullOpts = opts
	rec, ok := m.records[ref]
	if !ok {
		return layer.ArtifactRecord{}, layer.ErrNotFound
	}
	return rec, nil
}

func (m *mockLayerStore) Push(_ context.Context, localRef, targetRef string, _ layer.PushOptions) (string, error) {
	if m.forceErr != nil {
		return "", m.forceErr
	}
	m.lastPushLocal = localRef
	m.lastPushTarget = targetRef
	rec, ok := m.records[localRef]
	if !ok {
		return "", layer.ErrNotFound
	}
	return rec.Digest.String(), nil
}

func (m *mockLayerStore) Pack(_ context.Context, opts layer.PackOptions) (layer.ArtifactRecord, error) {
	if m.forceErr != nil {
		return layer.ArtifactRecord{}, m.forceErr
	}
	m.lastPackOpts = opts
	return m.records["local://uv:0.6.12"], nil
}

func (m *mockLayerStore) Extract(_ context.Context, opts layer.ExtractOptions) (layer.ArtifactRecord, error) {
	if m.forceErr != nil {
		return layer.ArtifactRecord{}, m.forceErr
	}
	m.lastExtract = opts
	return m.records["local://uv:0.6.12"], nil
}

func (m *mockLayerStore) ExportOCILayout(_ context.Context, ref, destPath string) error {
	if m.forceErr != nil {
		return m.forceErr
	}
	m.lastExportRef = ref
	m.lastExportDest = destPath
	return nil
}

func (m *mockLayerStore) Get(_ context.Context, ref string) (layer.ArtifactRecord, error) {
	if m.forceErr != nil {
		return layer.ArtifactRecord{}, m.forceErr
	}
	rec, ok := m.records[ref]
	if !ok {
		return layer.ArtifactRecord{}, layer.ErrNotFound
	}
	return rec, nil
}

func (m *mockLayerStore) List(_ context.Context, filter layer.ListFilter) ([]layer.ArtifactRecord, error) {
	if m.forceErr != nil {
		return nil, m.forceErr
	}
	rec := m.records["local://uv:0.6.12"]
	if filter.Kind != "" && rec.Config.Kind != filter.Kind {
		return []layer.ArtifactRecord{}, nil
	}
	return []layer.ArtifactRecord{rec}, nil
}

func (m *mockLayerStore) Delete(_ context.Context, ref string) error {
	if m.forceErr != nil {
		return m.forceErr
	}
	m.deletedRefs = append(m.deletedRefs, ref)
	return nil
}

func (m *mockLayerStore) Prune(_ context.Context, _ layer.PruneOptions) (layer.PruneResult, error) {
	if m.forceErr != nil {
		return layer.PruneResult{}, m.forceErr
	}
	return m.pruneRes, nil
}

func (m *mockLayerStore) Compose(_ context.Context, spec layer.ComposeSpec) (layer.ComposeResult, error) {
	if m.forceErr != nil {
		return layer.ComposeResult{}, m.forceErr
	}
	m.lastCompose = spec
	return m.composeRes, nil
}

func TestLayerHTTPAPIAndComposedVolumeCreate(t *testing.T) {
	vols := newMockVolumeStore()
	layers := newMockLayerStore()
	svc, err := New(Options{Volumes: vols, Layers: layers})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(ts.Close)

	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := t.Context()

	pulled, err := cli.PullLayer(ctx, api.PullLayerRequest{
		Ref:  "oci://ghcr.io/starsrc/uv:0.6.12",
		OS:   "linux",
		Arch: "amd64",
	})
	if err != nil || pulled.Name != "uv" || layers.lastPullRef != "oci://ghcr.io/starsrc/uv:0.6.12" {
		t.Fatalf("PullLayer = (%+v, %v)", pulled, err)
	}

	listed, err := cli.ListLayers(ctx, "tool")
	if err != nil || len(listed) != 1 || listed[0].Name != "uv" {
		t.Fatalf("ListLayers(tool) = (%+v, %v)", listed, err)
	}
	emptyList, err := cli.ListLayers(ctx, "data")
	if err != nil || len(emptyList) != 0 {
		t.Fatalf("ListLayers(data) = (%+v, %v)", emptyList, err)
	}

	gotBySlashRef, err := cli.GetLayer(ctx, "oci://ghcr.io/starsrc/uv:0.6.12")
	if err != nil || gotBySlashRef.Digest != pulled.Digest {
		t.Fatalf("GetLayer(slash ref) = (%+v, %v)", gotBySlashRef, err)
	}
	gotByDigest, err := cli.GetLayer(ctx, pulled.Digest)
	if err != nil || gotByDigest.Name != "uv" {
		t.Fatalf("GetLayer(digest) = (%+v, %v)", gotByDigest, err)
	}

	packed, err := cli.PackLayer(ctx, api.PackLayerRequest{Dir: "/tmp/uv-src", Ref: "local://uv:0.6.12"})
	if err != nil || packed.Name != "uv" || layers.lastPackOpts.Dir != "/tmp/uv-src" {
		t.Fatalf("PackLayer = (%+v, %v)", packed, err)
	}

	extracted, err := cli.ExtractLayer(ctx, api.ExtractLayerRequest{
		VolumeID: "vol-1",
		Ref:      "main",
		Mode:     "subpath",
		Subpath:  "/opt/bowl/tools/uv",
		Name:     "uv",
		Version:  "0.6.12",
	})
	if err != nil || extracted.Name != "uv" || layers.lastExtract.Subpath != "/opt/bowl/tools/uv" {
		t.Fatalf("ExtractLayer = (%+v, %v)", extracted, err)
	}

	pushed, err := cli.PushLayer(ctx, api.PushLayerRequest{
		LocalRef:  "local://uv:0.6.12",
		TargetRef: "ghcr.io/starsrc/uv:0.6.12",
	})
	if err != nil || pushed.Digest != pulled.Digest || layers.lastPushTarget != "ghcr.io/starsrc/uv:0.6.12" {
		t.Fatalf("PushLayer = (%+v, %v)", pushed, err)
	}

	exported, err := cli.ExportLayer(ctx, api.ExportLayerRequest{
		Ref:      "local://uv:0.6.12",
		DestPath: "/tmp/uv.oci.tar",
	})
	if err != nil || exported.DestPath != "/tmp/uv.oci.tar" || layers.lastExportDest != "/tmp/uv.oci.tar" {
		t.Fatalf("ExportLayer = (%+v, %v)", exported, err)
	}

	volResp, err := cli.CreateVolume(ctx, api.CreateVolumeRequest{
		Name:   "sb-composed",
		Rootfs: "oci://ubuntu:24.04",
		Layers: []api.LayerMountSpec{
			{Ref: "oci://ghcr.io/starsrc/uv:0.6.12"},
			{Ref: "local://skills:1.0", MountPath: "/workspace/skills", Strategy: "overwrite"},
		},
		EnvOverrides: map[string]string{"FOO": "bar"},
	})
	if err != nil {
		t.Fatalf("CreateVolume(composed): %v", err)
	}
	if volResp.Volume.Kind != "rootfs" || volResp.Volume.ImageRef != "oci://ubuntu:24.04" {
		t.Fatalf("CreateVolume(composed) vol = %+v", volResp.Volume)
	}
	if !slices.Equal(volResp.Volume.LayerRefs, []string{"oci://ubuntu:24.04", "oci://ghcr.io/starsrc/uv:0.6.12"}) {
		t.Fatalf("LayerRefs = %v", volResp.Volume.LayerRefs)
	}
	if volResp.Volume.Runtime == nil || !reflect.DeepEqual(volResp.Volume.Runtime.Path, []string{"/opt/bowl/tools/uv/bin", "/usr/bin"}) || volResp.Volume.Runtime.Workdir != "/workspace" {
		t.Fatalf("Runtime = %+v", volResp.Volume.Runtime)
	}
	if layers.lastCompose.Rootfs != "oci://ubuntu:24.04" || len(layers.lastCompose.Layers) != 2 || layers.lastCompose.EnvOverrides["FOO"] != "bar" {
		t.Fatalf("lastCompose = %+v", layers.lastCompose)
	}

	if err := cli.DeleteLayer(ctx, "oci://ghcr.io/starsrc/uv:0.6.12"); err != nil {
		t.Fatalf("DeleteLayer: %v", err)
	}
	if !slices.Equal(layers.deletedRefs, []string{"oci://ghcr.io/starsrc/uv:0.6.12"}) {
		t.Fatalf("deletedRefs = %v", layers.deletedRefs)
	}

	pruned, err := cli.PruneLayers(ctx, api.PruneLayersRequest{EvictComposeCache: true})
	if err != nil || pruned.ReclaimedBytes != 4096 || pruned.EvictedComposeEntries != 1 {
		t.Fatalf("PruneLayers = (%+v, %v)", pruned, err)
	}
}

func TestLayerErrorMappingAndUnsupported(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"policy_violation", layer.ErrPolicyViolation, http.StatusUnprocessableEntity, api.CodePolicyViolation},
		{"incompatible", layer.ErrIncompatible, http.StatusUnprocessableEntity, api.CodeIncompatible},
		{"integrity", layer.ErrIntegrityMismatch, http.StatusUnprocessableEntity, api.CodeIntegrityMismatch},
		{"not_found", layer.ErrNotFound, http.StatusNotFound, api.CodeNotFound},
		{"conflict", layer.ErrConflict, http.StatusConflict, api.CodeConflict},
		{"invalid_input", layer.ErrInvalidInput, http.StatusBadRequest, api.CodeInvalidInput},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, body := mapError(tc.err)
			if status != tc.wantStatus || body.Code != tc.wantCode {
				t.Fatalf("mapError(%v) = (%d, %q), want (%d, %q)", tc.err, status, body.Code, tc.wantStatus, tc.wantCode)
			}
		})
	}

	svc, err := New(Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(ts.Close)
	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	_, err = cli.ListLayers(t.Context(), "")
	var ae *client.APIError
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusNotImplemented || ae.Code != api.CodeUnsupported {
		t.Fatalf("ListLayers(nil layers) = %v, want 501 unsupported", err)
	}
}

func TestLayerControlEndToEndPostgres(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	tmpDir := t.TempDir()

	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: filepath.Join(tmpDir, "objects")})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	volStore, err := volume.New(ctx, volume.Options{
		DB:           pool,
		Objects:      objStore,
		BlockDataDir: filepath.Join(tmpDir, "blocks"),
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

	svc, err := New(Options{DB: pool, Volumes: volStore, Layers: layerStore})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}
	ts := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(ts.Close)
	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	dataDir := t.TempDir()
	manifestYAML := `schema: bowl.layer/v1
kind: data
name: skills
version: 1.0.0
prefix: /workspace/skills
`
	if err := os.WriteFile(filepath.Join(dataDir, "bowl-layer.yaml"), []byte(manifestYAML), 0o644); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "hello.txt"), []byte("hello-skill"), 0o644); err != nil {
		t.Fatalf("write hello.txt: %v", err)
	}

	packed, err := cli.PackLayer(ctx, api.PackLayerRequest{Dir: dataDir})
	if err != nil {
		t.Fatalf("PackLayer: %v", err)
	}
	if packed.Name != "skills" || len(packed.Refs) == 0 {
		t.Fatalf("PackLayer = %+v", packed)
	}

	created, err := cli.CreateVolume(ctx, api.CreateVolumeRequest{
		Name:   "data-with-skills",
		Kind:   "data",
		Layers: []api.LayerMountSpec{{Ref: packed.Refs[0]}},
	})
	if err != nil {
		t.Fatalf("CreateVolume(data + layer): %v", err)
	}
	rc, err := cli.ReadFile(ctx, created.Volume.ID, "main", "/workspace/skills/hello.txt")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	buf := make([]byte, 64)
	n, _ := rc.Read(buf)
	_ = rc.Close()
	if string(buf[:n]) != "hello-skill" {
		t.Fatalf("ReadFile = %q, want hello-skill", buf[:n])
	}

	exportPath := filepath.Join(tmpDir, "skills.oci.tar")
	if _, err := cli.ExportLayer(ctx, api.ExportLayerRequest{Ref: packed.Refs[0], DestPath: exportPath}); err != nil {
		t.Fatalf("ExportLayer: %v", err)
	}
	if _, err := os.Stat(exportPath); err != nil {
		t.Fatalf("exported archive missing: %v", err)
	}
}
