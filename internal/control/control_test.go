package control_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume"
)

func newTestServer(t *testing.T, logOut io.Writer) (*control.Service, *client.Client, string) {
	t.Helper()
	pool := pgtest.OpenPool(t)
	dir := t.TempDir()

	objs, err := objectstore.New(objectstore.Options{DataDir: filepath.Join(dir, "objects")})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	vols, err := volume.New(t.Context(), volume.Options{DB: pool, Objects: objs})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = vols.Close() })

	layers, err := layer.New(t.Context(), layer.Options{DB: pool, DataDir: filepath.Join(dir, "layers")})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	envs, err := env.New(t.Context(), env.Options{DB: pool, Objects: objs, Layers: layers})
	if err != nil {
		t.Fatalf("env.New: %v", err)
	}

	logger := slog.New(slog.DiscardHandler)
	if logOut != nil {
		logger, err = obs.NewLogger(logOut, "info", "json")
		if err != nil {
			t.Fatalf("obs.NewLogger: %v", err)
		}
	}

	svc, err := control.New(control.Options{
		DB:      pool,
		Volumes: vols,
		Layers:  layers,
		Envs:    envs,
		Logger:  logger,
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	ts := httptest.NewServer(svc.Handler())
	t.Cleanup(ts.Close)

	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	return svc, cli, ts.URL
}

func TestHealthAndObservability(t *testing.T) {
	var logBuf bytes.Buffer
	svc, cli, baseURL := newTestServer(t, &logBuf)

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/v1/health", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set(obs.HeaderTraceparent, "00-"+traceID+"-00f067aa0ba902b7-01")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get(obs.HeaderRequestID); got != traceID {
		t.Fatalf("X-Request-ID = %q, want %q", got, traceID)
	}

	h, err := cli.Health(t.Context())
	if err != nil || h.Status != "ok" || h.Database != "ok" || h.DBPool == nil {
		t.Fatalf("Health = %+v, err=%v", h, err)
	}

	var ev map[string]any
	firstLine := strings.Split(strings.TrimSpace(logBuf.String()), "\n")[0]
	if err := json.Unmarshal([]byte(firstLine), &ev); err != nil {
		t.Fatalf("unmarshal log: %v", err)
	}
	if ev["event"] != "http.request" || ev["trace_id"] != traceID || ev["route"] != "GET /v1/health" {
		t.Fatalf("unexpected log event: %+v", ev)
	}

	tw := obs.NewTextWriter()
	svc.WriteMetrics(tw)
	metrics := string(tw.Bytes())
	if !strings.Contains(metrics, `bowl_http_requests_total{route="GET /v1/health",status_class="2xx"} 2`) ||
		!strings.Contains(metrics, `bowl_http_request_duration_seconds_count{route="GET /v1/health"} 2`) {
		t.Fatalf("unexpected metrics:\n%s", metrics)
	}
}

func TestVolumeLifecycleAndFS(t *testing.T) {
	ctx := t.Context()
	_, cli, _ := newTestServer(t, nil)

	created, err := cli.CreateVolume(ctx, api.CreateVolumeRequest{
		Name:  "ws",
		Quota: api.QuotaInfo{MaxBytes: 1 << 20, MaxFiles: 100},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	volID := created.Volume.ID

	if vols, err := cli.ListVolumes(ctx); err != nil || len(vols) != 1 {
		t.Fatalf("ListVolumes = %d, err=%v", len(vols), err)
	}
	if _, err := cli.UpdateVolumeQuota(ctx, volID, api.UpdateQuotaRequest{MaxBytes: 2 << 20, MaxFiles: 200}); err != nil {
		t.Fatalf("UpdateVolumeQuota: %v", err)
	}

	if _, err := cli.Mkdir(ctx, volID, api.MkdirRequest{Branch: "main", Path: "/dir", Mode: 0o755}, ""); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if _, err := cli.WriteFile(ctx, volID, "main", "/dir/hello.txt", strings.NewReader("hello world"), client.PathWriteOptions{Mode: 0o644}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	rc, err := cli.ReadFile(ctx, volID, "main", "/dir/hello.txt")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	data, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(data) != "hello world" {
		t.Fatalf("ReadFile = %q", data)
	}
	part, err := cli.ReadFileRange(ctx, volID, "main", "/dir/hello.txt", 6, 5)
	if err != nil || string(part) != "world" {
		t.Fatalf("ReadFileRange = %q, err=%v", part, err)
	}
	if attr, err := cli.StatPath(ctx, volID, "main", "/dir/hello.txt"); err != nil || attr.Size != 11 {
		t.Fatalf("StatPath = %+v, err=%v", attr, err)
	}
	if entries, err := cli.ReadDir(ctx, volID, "main", "/dir"); err != nil || len(entries) != 1 {
		t.Fatalf("ReadDir = %+v, err=%v", entries, err)
	}
	if _, err := cli.Symlink(ctx, volID, api.SymlinkRequest{Branch: "main", Path: "/dir/link", Target: "hello.txt"}, ""); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if err := cli.Rename(ctx, volID, api.RenameRequest{Branch: "main", OldPath: "/dir/link", NewPath: "/dir/link2"}, ""); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	mode := uint32(0o600)
	if _, err := cli.SetAttr(ctx, volID, api.SetAttrRequest{Branch: "main", Path: "/dir/hello.txt", Mode: &mode}, ""); err != nil {
		t.Fatalf("SetAttr: %v", err)
	}
	if _, err := cli.DeletePath(ctx, volID, "main", "/dir/link2", client.PathDeleteOptions{}); err != nil {
		t.Fatalf("DeletePath: %v", err)
	}

	c1, err := cli.CommitVolume(ctx, volID, api.VolumeCommitRequest{Branch: "main", Message: "init"})
	if err != nil {
		t.Fatalf("CommitVolume: %v", err)
	}
	if _, err := cli.CreateBranch(ctx, volID, api.CreateBranchRequest{Name: "feat/a", FromRef: "main"}); err != nil {
		t.Fatalf("CreateBranch: %v", err)
	}
	if _, err := cli.WriteFile(ctx, volID, "feat/a", "/dir/new.txt", strings.NewReader("new"), client.PathWriteOptions{}); err != nil {
		t.Fatalf("WriteFile feat/a: %v", err)
	}
	if _, err := cli.CommitVolume(ctx, volID, api.VolumeCommitRequest{Branch: "feat/a", Message: "feat"}); err != nil {
		t.Fatalf("CommitVolume feat/a: %v", err)
	}
	if diffs, err := cli.DiffVolume(ctx, volID, "main", "feat/a", ""); err != nil || len(diffs) != 1 {
		t.Fatalf("DiffVolume = %+v, err=%v", diffs, err)
	}
	if merged, err := cli.MergeVolume(ctx, volID, api.MergeRequest{TargetBranch: "main", SourceRef: "feat/a"}); err != nil || !merged.FastForward {
		t.Fatalf("MergeVolume = %+v, err=%v", merged, err)
	}
	if commits, err := cli.LogCommits(ctx, volID, "main", 10); err != nil || len(commits) < 2 {
		t.Fatalf("LogCommits = %d, err=%v", len(commits), err)
	}
	if _, err := cli.ResolveRef(ctx, volID, "main"); err != nil {
		t.Fatalf("ResolveRef: %v", err)
	}
	if _, err := cli.ResetBranch(ctx, volID, api.ResetBranchRequest{Name: "feat/a", TargetRef: c1.ID}); err != nil {
		t.Fatalf("ResetBranch: %v", err)
	}
	if err := cli.DeleteBranch(ctx, volID, "feat/a"); err != nil {
		t.Fatalf("DeleteBranch: %v", err)
	}

	m, err := cli.AcquireMount(ctx, volID, api.AcquireMountRequest{Branch: "main", Mode: "rw", Mountpoint: "/mnt/ws"})
	if err != nil {
		t.Fatalf("AcquireMount: %v", err)
	}
	if mounts, err := cli.ListMounts(ctx, volID); err != nil || len(mounts) != 1 {
		t.Fatalf("ListMounts = %d, err=%v", len(mounts), err)
	}
	if _, err := cli.HeartbeatMount(ctx, volID, m.ID, api.HeartbeatMountRequest{TTL: "30s"}); err != nil {
		t.Fatalf("HeartbeatMount: %v", err)
	}
	if err := cli.ReleaseMount(ctx, volID, m.ID); err != nil {
		t.Fatalf("ReleaseMount: %v", err)
	}

	if err := cli.DeleteVolume(ctx, volID); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
	_, err = cli.GetVolume(ctx, volID)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound || apiErr.Code != api.CodeNotFound {
		t.Fatalf("GetVolume after delete: got %v, want 404 not_found", err)
	}
}

func TestLayerAndEnvLifecycle(t *testing.T) {
	ctx := t.Context()
	_, cli, _ := newTestServer(t, nil)

	srcDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(srcDir, "root", "etc"), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "root", "etc", "os-release"), []byte("NAME=Bowl\n"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	manifest := `schema: bowl.layer/v1
kind: rootfs
name: base
version: 1.0.0
root: root
compat:
  os: linux
  arch: amd64
  abi: static
`
	if err := os.WriteFile(filepath.Join(srcDir, "bowl-layer.yaml"), []byte(manifest), 0o644); err != nil {
		t.Fatalf("WriteFile manifest: %v", err)
	}

	packed, err := cli.PackLayer(ctx, api.PackLayerRequest{Dir: srcDir})
	if err != nil {
		t.Fatalf("PackLayer: %v", err)
	}
	ref := "local://base:1.0.0"
	if got, err := cli.GetLayer(ctx, ref); err != nil || got.Digest != packed.Digest {
		t.Fatalf("GetLayer = %+v, err=%v", got, err)
	}
	if list, err := cli.ListLayers(ctx, "rootfs"); err != nil || len(list) != 1 {
		t.Fatalf("ListLayers = %d, err=%v", len(list), err)
	}
	exportPath := filepath.Join(t.TempDir(), "base.oci.tar")
	if err := cli.ExportLayer(ctx, api.ExportLayerRequest{Ref: ref, DestPath: exportPath}); err != nil {
		t.Fatalf("ExportLayer: %v", err)
	}

	envfile := "FROM " + ref + "\nPLATFORM linux/amd64\n"
	applied, err := cli.ApplyEnv(ctx, "dev", "v1", envfile)
	if err != nil || applied.EnvName != "dev" || applied.Version != "v1" {
		t.Fatalf("ApplyEnv = %+v, err=%v", applied, err)
	}
	if list, err := cli.ListEnvs(ctx, "dev"); err != nil || len(list) != 1 {
		t.Fatalf("ListEnvs = %d, err=%v", len(list), err)
	}
	if got, err := cli.GetEnv(ctx, "dev", "latest"); err != nil || got.Version != "v1" {
		t.Fatalf("GetEnv latest = %+v, err=%v", got, err)
	}
	if err := cli.DeleteEnv(ctx, "dev", "v1"); err != nil {
		t.Fatalf("DeleteEnv: %v", err)
	}
	if _, err := cli.PruneEnvs(ctx); err != nil {
		t.Fatalf("PruneEnvs: %v", err)
	}

	if err := cli.DeleteLayer(ctx, ref); err != nil {
		t.Fatalf("DeleteLayer: %v", err)
	}
	if res, err := cli.PruneLayers(ctx); err != nil || res.DeletedArtifacts < 1 {
		t.Fatalf("PruneLayers = %+v, err=%v", res, err)
	}
}
