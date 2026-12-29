package control

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg/pgtest"
)

type mockEnvStore struct {
	recipes    map[string]env.Recipe
	versions   map[string][]env.RecipeVersion
	prepared   env.PreparedImage
	pruneImg   env.PruneImagesResult
	pruneBlobs env.PruneBlobsResult
	lastPrune  env.PruneImagesOptions
	cacheTotal int
	cacheIdle  int
	forceErr   error
}

func newMockEnvStore() *mockEnvStore {
	return &mockEnvStore{
		recipes:    make(map[string]env.Recipe),
		versions:   make(map[string][]env.RecipeVersion),
		pruneImg:   env.PruneImagesResult{DeletedImages: 2, FreedObjects: 5},
		pruneBlobs: env.PruneBlobsResult{DeletedBlobs: 3, FreedObjects: 7},
	}
}

func (m *mockEnvStore) find(idOrName string) (env.Recipe, bool) {
	if r, ok := m.recipes[idOrName]; ok {
		return r, true
	}
	for _, r := range m.recipes {
		if r.Name == idOrName {
			return r, true
		}
	}
	return env.Recipe{}, false
}

func (m *mockEnvStore) CreateRecipe(_ context.Context, opts env.CreateRecipeOptions) (env.Recipe, error) {
	if m.forceErr != nil {
		return env.Recipe{}, m.forceErr
	}
	if _, exists := m.find(opts.Name); exists {
		return env.Recipe{}, env.ErrAlreadyExists
	}
	id := opts.ID
	if id == "" {
		id = env.RecipeID("env-" + opts.Name)
	}
	now := time.Now().UTC()
	rec := env.Recipe{
		ID:          id,
		Name:        opts.Name,
		Description: opts.Description,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	m.recipes[string(id)] = rec
	return rec, nil
}

func (m *mockEnvStore) GetRecipe(_ context.Context, idOrName string) (env.Recipe, error) {
	if m.forceErr != nil {
		return env.Recipe{}, m.forceErr
	}
	r, ok := m.find(idOrName)
	if !ok {
		return env.Recipe{}, env.ErrNotFound
	}
	return r, nil
}

func (m *mockEnvStore) ListRecipes(_ context.Context) ([]env.Recipe, error) {
	if m.forceErr != nil {
		return nil, m.forceErr
	}
	out := make([]env.Recipe, 0, len(m.recipes))
	for _, r := range m.recipes {
		out = append(out, r)
	}
	return out, nil
}

func (m *mockEnvStore) DeleteRecipe(_ context.Context, idOrName string) error {
	if m.forceErr != nil {
		return m.forceErr
	}
	r, ok := m.find(idOrName)
	if !ok {
		return env.ErrNotFound
	}
	delete(m.recipes, string(r.ID))
	delete(m.versions, string(r.ID))
	return nil
}

func (m *mockEnvStore) PublishVersion(_ context.Context, recipeIDOrName string, opts env.PublishVersionOptions) (env.RecipeVersion, error) {
	if m.forceErr != nil {
		return env.RecipeVersion{}, m.forceErr
	}
	r, ok := m.find(recipeIDOrName)
	if !ok {
		return env.RecipeVersion{}, env.ErrNotFound
	}
	nextVer := r.LatestVersion + 1
	r.LatestVersion = nextVer
	if nextVer == 1 || opts.Activate {
		r.ActiveVersion = nextVer
	}
	r.UpdatedAt = time.Now().UTC()
	m.recipes[string(r.ID)] = r

	rv := env.RecipeVersion{
		RecipeID:        r.ID,
		Version:         nextVer,
		Spec:            opts.Spec,
		ArtifactDigests: []digest.Digest{digest.FromString("art-1")},
		StackDigest:     digest.FromString("stack-" + r.Name).String(),
		Runtime: layer.RuntimeConfig{
			Path: []string{"/usr/bin"},
			Env:  opts.Spec.EnvOverrides,
		},
		DetectedABI: layer.ABIGlibc,
		Message:     opts.Message,
		Author:      opts.Author,
		CreatedAt:   r.UpdatedAt,
	}
	m.versions[string(r.ID)] = append(m.versions[string(r.ID)], rv)
	return rv, nil
}

func (m *mockEnvStore) GetVersion(_ context.Context, recipeIDOrName string, version int32) (env.RecipeVersion, error) {
	if m.forceErr != nil {
		return env.RecipeVersion{}, m.forceErr
	}
	r, ok := m.find(recipeIDOrName)
	if !ok {
		return env.RecipeVersion{}, env.ErrNotFound
	}
	target := version
	if target == 0 {
		target = r.ActiveVersion
	}
	for _, v := range m.versions[string(r.ID)] {
		if v.Version == target {
			return v, nil
		}
	}
	return env.RecipeVersion{}, env.ErrNotFound
}

func (m *mockEnvStore) ListVersions(_ context.Context, recipeIDOrName string) ([]env.RecipeVersion, error) {
	if m.forceErr != nil {
		return nil, m.forceErr
	}
	r, ok := m.find(recipeIDOrName)
	if !ok {
		return nil, env.ErrNotFound
	}
	return slices.Clone(m.versions[string(r.ID)]), nil
}

func (m *mockEnvStore) SetActiveVersion(_ context.Context, recipeIDOrName string, version int32) (env.Recipe, error) {
	if m.forceErr != nil {
		return env.Recipe{}, m.forceErr
	}
	r, ok := m.find(recipeIDOrName)
	if !ok {
		return env.Recipe{}, env.ErrNotFound
	}
	found := false
	for _, v := range m.versions[string(r.ID)] {
		if v.Version == version {
			found = true
			break
		}
	}
	if !found {
		return env.Recipe{}, env.ErrNotFound
	}
	r.ActiveVersion = version
	m.recipes[string(r.ID)] = r
	return r, nil
}

func (m *mockEnvStore) PrepareImage(_ context.Context, recipeIDOrName string, version int32) (env.PreparedImage, error) {
	if m.forceErr != nil {
		return env.PreparedImage{}, m.forceErr
	}
	rv, err := m.GetVersion(context.Background(), recipeIDOrName, version)
	if err != nil {
		return env.PreparedImage{}, err
	}
	if m.prepared.StackDigest != "" {
		return m.prepared, nil
	}
	now := time.Now().UTC()
	return env.PreparedImage{
		StackDigest:   rv.StackDigest,
		DiskSizeBytes: 64 << 20,
		InodeCount:    42,
		BlobDigests:   []digest.Digest{digest.FromString("blob-1")},
		DetectedABI:   rv.DetectedABI,
		Runtime:       rv.Runtime,
		CacheHit:      false,
		CreatedAt:     now,
		LastUsedAt:    now,
	}, nil
}

func (m *mockEnvStore) PruneImages(_ context.Context, opts env.PruneImagesOptions) (env.PruneImagesResult, error) {
	if m.forceErr != nil {
		return env.PruneImagesResult{}, m.forceErr
	}
	m.lastPrune = opts
	return m.pruneImg, nil
}

func (m *mockEnvStore) PruneUnusedBlobs(_ context.Context) (env.PruneBlobsResult, error) {
	if m.forceErr != nil {
		return env.PruneBlobsResult{}, m.forceErr
	}
	return m.pruneBlobs, nil
}

func (m *mockEnvStore) ImageCacheStats() (total, idle int) {
	return m.cacheTotal, m.cacheIdle
}

func TestEnvHTTPAPIAndClientRoundTrip(t *testing.T) {
	envs := newMockEnvStore()
	svc, err := New(Options{Envs: envs})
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

	created, err := cli.CreateEnv(ctx, api.CreateEnvRequest{
		Name:        "py-agent",
		Description: "python sandbox",
		Rootfs:      "oci://ubuntu:24.04",
		Layers: []api.LayerMountSpec{
			{Ref: "oci://ghcr.io/starsrc/uv:0.6.12", MountPath: "/opt/bowl/tools/uv", Strategy: "strict"},
		},
		OS:           "linux",
		Arch:         "amd64",
		EnvOverrides: map[string]string{"FOO": "bar"},
		Message:      "initial",
		Author:       "tester",
	})
	if err != nil {
		t.Fatalf("CreateEnv: %v", err)
	}
	if created.Env.Name != "py-agent" || created.Env.LatestVersion != 1 || created.Env.ActiveVersion != 1 {
		t.Fatalf("CreateEnv env = %+v", created.Env)
	}
	if created.Version == nil || created.Version.Version != 1 || created.Version.Rootfs != "oci://ubuntu:24.04" {
		t.Fatalf("CreateEnv version = %+v", created.Version)
	}

	listed, err := cli.ListEnvs(ctx)
	if err != nil || len(listed) != 1 || listed[0].Name != "py-agent" {
		t.Fatalf("ListEnvs = (%+v, %v)", listed, err)
	}

	got, err := cli.GetEnv(ctx, "py-agent")
	if err != nil || got.ID != created.Env.ID {
		t.Fatalf("GetEnv = (%+v, %v)", got, err)
	}

	v2, err := cli.PublishEnvVersion(ctx, "py-agent", api.PublishEnvVersionRequest{
		Rootfs:   "oci://ubuntu:24.04",
		Activate: false,
		Message:  "v2",
	})
	if err != nil || v2.Version != 2 {
		t.Fatalf("PublishEnvVersion = (%+v, %v)", v2, err)
	}

	versions, err := cli.ListEnvVersions(ctx, "py-agent")
	if err != nil || len(versions) != 2 {
		t.Fatalf("ListEnvVersions = (%+v, %v)", versions, err)
	}

	gotV2, err := cli.GetEnvVersion(ctx, "py-agent", 2)
	if err != nil || gotV2.Version != 2 || gotV2.Message != "v2" {
		t.Fatalf("GetEnvVersion(2) = (%+v, %v)", gotV2, err)
	}

	activated, err := cli.ActivateEnvVersion(ctx, "py-agent", 2)
	if err != nil || activated.ActiveVersion != 2 {
		t.Fatalf("ActivateEnvVersion(2) = (%+v, %v)", activated, err)
	}

	prepared, err := cli.PrepareEnv(ctx, "py-agent", 0)
	if err != nil || prepared.DiskSizeBytes != 64<<20 || prepared.InodeCount != 42 {
		t.Fatalf("PrepareEnv = (%+v, %v)", prepared, err)
	}

	pruned, err := cli.PruneEnvs(ctx, api.PruneEnvsRequest{
		KeepEntries: 4,
		MaxAge:      "1h",
		EvictAll:    false,
	})
	if err != nil || pruned.DeletedImages != 2 || pruned.DeletedBlobs != 3 || pruned.FreedObjects != 12 {
		t.Fatalf("PruneEnvs = (%+v, %v)", pruned, err)
	}
	if envs.lastPrune.KeepEntries != 4 || envs.lastPrune.MaxAge != time.Hour {
		t.Fatalf("lastPrune = %+v", envs.lastPrune)
	}

	if err := cli.DeleteEnv(ctx, "py-agent"); err != nil {
		t.Fatalf("DeleteEnv: %v", err)
	}
	if _, err := cli.GetEnv(ctx, "py-agent"); err == nil {
		t.Fatalf("expected 404 after DeleteEnv")
	}
}

func TestEnvErrorMappingAndUnsupported(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"already_exists", env.ErrAlreadyExists, http.StatusConflict, api.CodeAlreadyExists},
		{"policy_violation", env.ErrPolicyViolation, http.StatusUnprocessableEntity, api.CodePolicyViolation},
		{"incompatible", env.ErrIncompatible, http.StatusUnprocessableEntity, api.CodeIncompatible},
		{"integrity", env.ErrIntegrityMismatch, http.StatusUnprocessableEntity, api.CodeIntegrityMismatch},
		{"not_found", env.ErrNotFound, http.StatusNotFound, api.CodeNotFound},
		{"conflict", env.ErrConflict, http.StatusConflict, api.CodeConflict},
		{"invalid_input", env.ErrInvalidInput, http.StatusBadRequest, api.CodeInvalidInput},
		{"invalid_format", env.ErrInvalidFormat, http.StatusBadRequest, api.CodeInvalidInput},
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
	_, err = cli.ListEnvs(t.Context())
	var ae *client.APIError
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusNotImplemented || ae.Code != api.CodeUnsupported {
		t.Fatalf("ListEnvs(nil envs) = %v, want 501 unsupported", err)
	}
}

func TestEnvControlEndToEndPostgres(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	tmpDir := t.TempDir()

	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: filepath.Join(tmpDir, "objects")})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		DataDir: filepath.Join(tmpDir, "layers"),
	})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	envStore, err := env.New(ctx, env.Options{
		DB:       pool,
		Objects:  objStore,
		Layers:   env.NewLayerStore(layerStore),
		CacheDir: filepath.Join(tmpDir, "envs"),
	})
	if err != nil {
		t.Fatalf("env.New: %v", err)
	}
	t.Cleanup(func() { _ = envStore.Close() })

	svc, err := New(Options{DB: pool, Layers: layerStore, Envs: envStore})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}
	ts := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(ts.Close)
	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	rootfsDir := t.TempDir()
	rootfsYAML := `schema: bowl.layer/v1
kind: rootfs
name: base-os
version: 1.0.0
prefix: /
compat:
  os: linux
  arch: amd64
  abi: glibc
`
	if err := os.WriteFile(filepath.Join(rootfsDir, "bowl-layer.yaml"), []byte(rootfsYAML), 0o644); err != nil {
		t.Fatalf("write rootfs manifest: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(rootfsDir, "etc"), 0o755); err != nil {
		t.Fatalf("mkdir etc: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootfsDir, "etc", "os-release"), []byte("ID=bowl\n"), 0o644); err != nil {
		t.Fatalf("write os-release: %v", err)
	}
	packedRootfs, err := cli.PackLayer(ctx, api.PackLayerRequest{Dir: rootfsDir})
	if err != nil {
		t.Fatalf("PackLayer(rootfs): %v", err)
	}

	toolDir := t.TempDir()
	manifestYAML := `schema: bowl.layer/v1
kind: tool
name: demo-tool
version: 1.0.0
prefix: /opt/bowl/tools/demo
compat:
  os: linux
  arch: amd64
  abi: static
runtime:
  path:
    - /opt/bowl/tools/demo/bin
`
	if err := os.WriteFile(filepath.Join(toolDir, "bowl-layer.yaml"), []byte(manifestYAML), 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(toolDir, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(toolDir, "bin", "demo"), []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatalf("write demo: %v", err)
	}

	packedTool, err := cli.PackLayer(ctx, api.PackLayerRequest{Dir: toolDir})
	if err != nil {
		t.Fatalf("PackLayer(tool): %v", err)
	}

	created, err := cli.CreateEnv(ctx, api.CreateEnvRequest{
		Name:   "demo-env",
		Rootfs: packedRootfs.Refs[0],
		Layers: []api.LayerMountSpec{{Ref: packedTool.Refs[0]}},
	})
	if err != nil {
		t.Fatalf("CreateEnv: %v", err)
	}
	if created.Env.ActiveVersion != 1 || created.Version == nil {
		t.Fatalf("CreateEnv = %+v", created)
	}

	prep1, err := cli.PrepareEnv(ctx, "demo-env", 0)
	if err != nil {
		t.Fatalf("PrepareEnv(1): %v", err)
	}
	if prep1.CacheHit || prep1.DiskSizeBytes <= 0 || prep1.InodeCount == 0 {
		t.Fatalf("PrepareEnv(1) = %+v", prep1)
	}

	prep2, err := cli.PrepareEnv(ctx, "demo-env", 1)
	if err != nil {
		t.Fatalf("PrepareEnv(2): %v", err)
	}
	if !prep2.CacheHit || prep2.StackDigest != prep1.StackDigest {
		t.Fatalf("PrepareEnv(2) = %+v", prep2)
	}

	if err := cli.DeleteEnv(ctx, "demo-env"); err != nil {
		t.Fatalf("DeleteEnv: %v", err)
	}
	pruned, err := cli.PruneEnvs(ctx, api.PruneEnvsRequest{})
	if err != nil {
		t.Fatalf("PruneEnvs: %v", err)
	}
	if pruned.DeletedImages != 1 || pruned.DeletedBlobs != 2 || pruned.FreedObjects <= 0 {
		t.Fatalf("PruneEnvs = %+v", pruned)
	}
}
