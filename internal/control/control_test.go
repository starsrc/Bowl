package control_test

import (
	"archive/tar"
	"bytes"
	"context"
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
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/pkg/obs"
	"github.com/starsrc/bowl/pkg/pg/pgtest"
)

type testSnapshotCapturer struct{}

func (testSnapshotCapturer) Capture(_ context.Context, _ env.SnapshotRequest) (env.SnapshotResult, error) {
	dir, err := os.MkdirTemp("", "ctrl-golden-*")
	if err != nil {
		return env.SnapshotResult{}, err
	}
	vmPath := filepath.Join(dir, "vmstate")
	memPath := filepath.Join(dir, "mem")
	if err := os.WriteFile(vmPath, []byte("vmstate"), 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return env.SnapshotResult{}, err
	}
	if err := os.WriteFile(memPath, bytes.Repeat([]byte{0x01}, 4096), 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return env.SnapshotResult{}, err
	}
	return env.SnapshotResult{
		KernelID:    "sha256:ctrl-kernel",
		VMStatePath: vmPath,
		MemPath:     memPath,
		Cleanup:     func() error { return os.RemoveAll(dir) },
	}, nil
}

func newTestServer(t *testing.T, logOut io.Writer) (*control.Service, *layer.Store, *client.Client, string) {
	t.Helper()
	pool := pgtest.OpenPool(t)
	dir := t.TempDir()

	objs, err := objectstore.New(objectstore.Options{DataDir: filepath.Join(dir, "objects")})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	vfsStore, err := vfs.New(t.Context(), vfs.Options{DB: pool, Objects: objs, Loader: volume.NewSnapshotLoader()})
	if err != nil {
		t.Fatalf("vfs.New: %v", err)
	}
	vols, err := volume.New(t.Context(), volume.Options{DB: pool, Objects: objs, VFS: vfsStore})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = vols.Close() })

	layers, err := layer.New(t.Context(), layer.Options{DB: pool, DataDir: filepath.Join(dir, "layers")})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	envs, err := env.New(t.Context(), env.Options{
		DB:       pool,
		Objects:  objs,
		Layers:   layers,
		Capturer: testSnapshotCapturer{},
	})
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
		VFS:     vfsStore,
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
	return svc, layers, cli, ts.URL
}

func TestHealthAndObservability(t *testing.T) {
	var logBuf bytes.Buffer
	svc, _, cli, baseURL := newTestServer(t, &logBuf)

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
	firstLine, _, _ := strings.Cut(strings.TrimSpace(logBuf.String()), "\n")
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
	_, _, cli, _ := newTestServer(t, nil)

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
	_, layers, cli, _ := newTestServer(t, nil)

	rootDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(rootDir, "etc"), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "etc", "os-release"), []byte("NAME=Bowl\n"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	baseRef := "local://base:1.0.0"
	if _, err := layers.PackDir(ctx, layer.PackDirOptions{
		Dir: rootDir,
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindRootfs,
			Name:    "base",
			Version: "1.0.0",
			Prefix:  "/",
			Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
		},
		Ref: baseRef,
	}); err != nil {
		t.Fatalf("PackDir base: %v", err)
	}

	var toolTar bytes.Buffer
	tw := tar.NewWriter(&toolTar)
	payload := []byte("#!/bin/sh\necho hi\n")
	if err := tw.WriteHeader(&tar.Header{Name: "bin/demo", Mode: 0o755, Size: int64(len(payload))}); err != nil {
		t.Fatalf("tar header: %v", err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatalf("tar write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}

	toolEnvfile := `TOOL AS local://demo:v1
  PREFIX /opt/bowl/tools/demo
  ABI static
  COPY ./bin/demo /opt/bowl/tools/demo/bin/demo
  PATH /opt/bowl/tools/demo/bin
`
	built, err := cli.BuildLayers(ctx, api.BuildLayersRequest{
		Envfile: toolEnvfile,
		OS:      "linux",
		Arch:    "amd64",
	}, &toolTar)
	if err != nil || len(built) != 1 || built[0].Name != "demo" {
		t.Fatalf("BuildLayers = (%+v, %v)", built, err)
	}
	toolRef := "local://demo:v1"
	if got, err := cli.GetLayer(ctx, toolRef, "linux", "amd64"); err != nil || got.Digest != built[0].Digest {
		t.Fatalf("GetLayer = %+v, err=%v", got, err)
	}
	if list, err := cli.ListLayers(ctx, "tool", false); err != nil || len(list) != 1 {
		t.Fatalf("ListLayers = %d, err=%v", len(list), err)
	}
	exportPath := filepath.Join(t.TempDir(), "demo.oci.tar")
	if err := cli.ExportLayer(ctx, api.ExportLayerRequest{Ref: toolRef, DestPath: exportPath}); err != nil {
		t.Fatalf("ExportLayer: %v", err)
	}

	envfile := "PLATFORM linux/amd64\nROOTFS " + baseRef + "\nTOOL " + toolRef + "\n"
	applied, err := cli.ApplyEnv(ctx, "dev", "v1", api.ApplyEnvRequest{
		Envfile:       envfile,
		VCPU:          4,
		MemoryMB:      1024,
		DiskSizeBytes: 256 << 20,
	}, nil)
	if err != nil || applied.EnvName != "dev" || applied.Version != "v1" || applied.OS != "linux" || applied.Arch != "amd64" ||
		applied.VCPU != 4 || applied.MemoryMB != 1024 || applied.DiskSizeBytes != 256<<20 ||
		applied.GoldenSnapshot == nil || applied.GoldenSnapshot.KernelID != "sha256:ctrl-kernel" {
		t.Fatalf("ApplyEnv = %+v, err=%v", applied, err)
	}
	if list, err := cli.ListEnvs(ctx, "dev", "linux", "amd64"); err != nil || len(list) != 1 {
		t.Fatalf("ListEnvs = %d, err=%v", len(list), err)
	}
	if got, err := cli.GetEnv(ctx, "dev", "latest", "linux", "amd64"); err != nil || got.Version != "v1" {
		t.Fatalf("GetEnv latest = %+v, err=%v", got, err)
	}
	if err := cli.DeleteEnv(ctx, "dev", "v1", "linux", "amd64"); err != nil {
		t.Fatalf("DeleteEnv: %v", err)
	}
	if _, err := cli.PruneEnvs(ctx); err != nil {
		t.Fatalf("PruneEnvs: %v", err)
	}

	if err := cli.DeleteLayer(ctx, toolRef, "linux", "amd64"); err != nil {
		t.Fatalf("DeleteLayer tool: %v", err)
	}
	if err := cli.DeleteLayer(ctx, baseRef, "linux", "amd64"); err != nil {
		t.Fatalf("DeleteLayer base: %v", err)
	}
	if res, err := cli.PruneLayers(ctx, true); err != nil || res.DeletedArtifacts < 2 {
		t.Fatalf("PruneLayers = %+v, err=%v", res, err)
	}
}

func TestVFSMountEndpoints(t *testing.T) {
	ctx := t.Context()
	_, _, cli, _ := newTestServer(t, nil)

	created, err := cli.CreateVolume(ctx, api.CreateVolumeRequest{Name: "vfs-api"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	volID := created.Volume.ID

	m, err := cli.AcquireMount(ctx, volID, api.AcquireMountRequest{Branch: "main", Mode: "rw"})
	if err != nil {
		t.Fatalf("AcquireMount RW: %v", err)
	}

	dir, err := cli.VFSMkdir(ctx, volID, m.ID, api.VFSMkdirRequest{Parent: 1, Name: "work", Mode: 0o755})
	if err != nil || dir.Kind != "dir" {
		t.Fatalf("VFSMkdir: %+v err=%v", dir, err)
	}
	file, err := cli.VFSCreate(ctx, volID, m.ID, api.VFSCreateRequest{Parent: dir.Ino, Name: "a.txt", Mode: 0o644, Excl: true})
	if err != nil || file.Kind != "regular" {
		t.Fatalf("VFSCreate: %+v err=%v", file, err)
	}
	if _, err := cli.VFSWriteData(ctx, volID, m.ID, file.Ino, 0, strings.NewReader("hello world")); err != nil {
		t.Fatalf("VFSWriteData: %v", err)
	}
	if got, err := cli.VFSReadData(ctx, volID, m.ID, file.Ino, 6, 5); err != nil || string(got) != "world" {
		t.Fatalf("VFSReadData = %q, err=%v", got, err)
	}
	newMode := uint32(0o600)
	if attr, err := cli.VFSSetAttr(ctx, volID, m.ID, file.Ino, api.VFSSetAttrRequest{Mode: &newMode}); err != nil || attr.Mode != 0o600 {
		t.Fatalf("VFSSetAttr = %+v, err=%v", attr, err)
	}

	if linked, err := cli.VFSLink(ctx, volID, m.ID, api.VFSLinkRequest{Ino: file.Ino, NewParent: dir.Ino, NewName: "b.txt"}); err != nil || linked.Nlink != 2 {
		t.Fatalf("VFSLink = %+v, err=%v", linked, err)
	}
	sym, err := cli.VFSSymlink(ctx, volID, m.ID, api.VFSSymlinkRequest{Parent: dir.Ino, Name: "sym", Target: "b.txt"})
	if err != nil {
		t.Fatalf("VFSSymlink: %v", err)
	}
	if target, err := cli.VFSReadLink(ctx, volID, m.ID, sym.Ino); err != nil || target != "b.txt" {
		t.Fatalf("VFSReadLink = %q, err=%v", target, err)
	}
	if err := cli.VFSRename(ctx, volID, m.ID, api.VFSRenameRequest{
		OldParent: dir.Ino, OldName: "b.txt", NewParent: dir.Ino, NewName: "final.txt", Flags: api.VFSRenameNoReplace,
	}); err != nil {
		t.Fatalf("VFSRename: %v", err)
	}
	if entries, err := cli.VFSReadDir(ctx, volID, m.ID, dir.Ino, true); err != nil || len(entries) != 3 {
		t.Fatalf("VFSReadDir = %+v, err=%v", entries, err)
	}

	if err := cli.VFSSetXattr(ctx, volID, m.ID, file.Ino, "user.k", []byte("val"), api.VFSXattrCreate); err != nil {
		t.Fatalf("VFSSetXattr: %v", err)
	}
	if xv, err := cli.VFSGetXattr(ctx, volID, m.ID, file.Ino, "user.k"); err != nil || string(xv) != "val" {
		t.Fatalf("VFSGetXattr = %q, err=%v", xv, err)
	}
	if xnames, err := cli.VFSListXattr(ctx, volID, m.ID, file.Ino); err != nil || len(xnames) != 1 || xnames[0] != "user.k" {
		t.Fatalf("VFSListXattr = %+v, err=%v", xnames, err)
	}
	if err := cli.VFSRemoveXattr(ctx, volID, m.ID, file.Ino, "user.k"); err != nil {
		t.Fatalf("VFSRemoveXattr: %v", err)
	}

	if err := cli.VFSFlock(ctx, volID, m.ID, api.VFSFlockRequest{Ino: file.Ino, Owner: 1, Type: api.VFSLockExcl}); err != nil {
		t.Fatalf("VFSFlock EX: %v", err)
	}
	err = cli.VFSFlock(ctx, volID, m.ID, api.VFSFlockRequest{Ino: file.Ino, Owner: 2, Type: api.VFSLockExcl})
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != api.CodeWouldBlock {
		t.Fatalf("VFSFlock conflict = %v, want would_block", err)
	}
	if err := cli.VFSFlock(ctx, volID, m.ID, api.VFSFlockRequest{Ino: file.Ino, Owner: 1, Type: api.VFSLockUnlock}); err != nil {
		t.Fatalf("VFSFlock UN: %v", err)
	}

	if err := cli.VFSSetlk(ctx, volID, m.ID, api.VFSSetlkRequest{
		Ino: file.Ino, Lock: api.VFSPlock{Owner: 10, PID: 100, Type: api.VFSLockExcl, Start: 0, End: 10},
	}); err != nil {
		t.Fatalf("VFSSetlk: %v", err)
	}
	if gotLk, err := cli.VFSGetlk(ctx, volID, m.ID, api.VFSGetlkRequest{
		Ino: file.Ino, Lock: api.VFSPlock{Owner: 20, PID: 200, Type: api.VFSLockShared, Start: 5, End: 15},
	}); err != nil || gotLk.Type != api.VFSLockExcl || gotLk.Owner != 10 {
		t.Fatalf("VFSGetlk = %+v, err=%v", gotLk, err)
	}
	if err := cli.VFSSetlk(ctx, volID, m.ID, api.VFSSetlkRequest{
		Ino: file.Ino, Lock: api.VFSPlock{Owner: 10, PID: 100, Type: api.VFSLockUnlock, Start: 0, End: 10},
	}); err != nil {
		t.Fatalf("VFSSetlk unlock: %v", err)
	}

	tmpFile, err := cli.VFSCreate(ctx, volID, m.ID, api.VFSCreateRequest{Parent: dir.Ino, Name: "ghost.txt", Mode: 0o644})
	if err != nil {
		t.Fatalf("VFSCreate ghost: %v", err)
	}
	if _, err := cli.VFSWriteData(ctx, volID, m.ID, tmpFile.Ino, 0, strings.NewReader("phantom")); err != nil {
		t.Fatalf("VFSWriteData ghost: %v", err)
	}
	if _, err := cli.VFSOpen(ctx, volID, m.ID, tmpFile.Ino); err != nil {
		t.Fatalf("VFSOpen ghost: %v", err)
	}
	if err := cli.VFSUnlink(ctx, volID, m.ID, dir.Ino, "ghost.txt"); err != nil {
		t.Fatalf("VFSUnlink ghost: %v", err)
	}
	if got, err := cli.VFSReadData(ctx, volID, m.ID, tmpFile.Ino, 0, 7); err != nil || string(got) != "phantom" {
		t.Fatalf("VFSReadData open-unlinked = %q, err=%v", got, err)
	}
	if err := cli.VFSRelease(ctx, volID, m.ID, tmpFile.Ino); err != nil {
		t.Fatalf("VFSRelease ghost: %v", err)
	}

	ro, err := cli.AcquireMount(ctx, volID, api.AcquireMountRequest{Branch: "main", Mode: "ro"})
	if err != nil {
		t.Fatalf("AcquireMount RO: %v", err)
	}
	if looked, err := cli.VFSLookup(ctx, volID, ro.ID, dir.Ino, "final.txt"); err != nil || looked.Ino != file.Ino {
		t.Fatalf("RO VFSLookup = %+v, err=%v", looked, err)
	}
	_, err = cli.VFSMkdir(ctx, volID, ro.ID, api.VFSMkdirRequest{Parent: 1, Name: "nope", Mode: 0o755})
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusForbidden || apiErr.Code != api.CodeReadOnly {
		t.Fatalf("RO VFSMkdir = %v, want 403 read_only", err)
	}
	if err := cli.ReleaseMount(ctx, volID, ro.ID); err != nil {
		t.Fatalf("ReleaseMount RO: %v", err)
	}
	if err := cli.ReleaseMount(ctx, volID, m.ID); err != nil {
		t.Fatalf("ReleaseMount RW: %v", err)
	}

	c, err := cli.CommitVolume(ctx, volID, api.VolumeCommitRequest{Branch: "main", Message: "vfs commit"})
	if err != nil {
		t.Fatalf("CommitVolume: %v", err)
	}
	rc, err := cli.ReadFile(ctx, volID, c.ID, "/work/final.txt")
	if err != nil {
		t.Fatalf("ReadFile committed: %v", err)
	}
	gotCommitted, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(gotCommitted) != "hello world" {
		t.Fatalf("committed /work/final.txt = %q", gotCommitted)
	}

	roCommit, err := cli.AcquireMount(ctx, volID, api.AcquireMountRequest{CommitID: c.ID, Mode: "ro"})
	if err != nil {
		t.Fatalf("AcquireMount RO commit: %v", err)
	}
	cDir, err := cli.VFSLookup(ctx, volID, roCommit.ID, 1, "work")
	if err != nil || cDir.Kind != "dir" {
		t.Fatalf("RO commit VFSLookup work = %+v, err=%v", cDir, err)
	}
	cFile, err := cli.VFSLookup(ctx, volID, roCommit.ID, cDir.Ino, "final.txt")
	if err != nil {
		t.Fatalf("RO commit VFSLookup final.txt: %v", err)
	}
	if got, err := cli.VFSReadData(ctx, volID, roCommit.ID, cFile.Ino, 0, 11); err != nil || string(got) != "hello world" {
		t.Fatalf("RO commit VFSReadData = %q, err=%v", got, err)
	}
	if err := cli.ReleaseMount(ctx, volID, roCommit.ID); err != nil {
		t.Fatalf("ReleaseMount RO commit: %v", err)
	}
}

func TestPartialRangeWriteEndpoints(t *testing.T) {
	ctx := t.Context()
	_, _, cli, _ := newTestServer(t, nil)

	created, err := cli.CreateVolume(ctx, api.CreateVolumeRequest{Name: "partial-write"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	volID := created.Volume.ID

	if _, err := cli.WriteFile(ctx, volID, "main", "/doc.txt", strings.NewReader("0123456789"), client.PathWriteOptions{Mode: 0o644}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := cli.WriteFileAt(ctx, volID, "main", "/doc.txt", 3, strings.NewReader("ABCD"), client.PathWriteOptions{}); err != nil {
		t.Fatalf("WriteFileAt: %v", err)
	}
	rc, err := cli.ReadFile(ctx, volID, "main", "/doc.txt")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "012ABCD789" {
		t.Fatalf("ReadFile after WriteFileAt = %q, want %q", got, "012ABCD789")
	}

	m, err := cli.AcquireMount(ctx, volID, api.AcquireMountRequest{Branch: "main", Mode: "rw"})
	if err != nil {
		t.Fatalf("AcquireMount RW: %v", err)
	}
	defer func() { _ = cli.ReleaseMount(ctx, volID, m.ID) }()

	file, err := cli.VFSCreate(ctx, volID, m.ID, api.VFSCreateRequest{Parent: 1, Name: "batch.bin", Mode: 0o644, Excl: true})
	if err != nil {
		t.Fatalf("VFSCreate: %v", err)
	}
	if _, err := cli.VFSWriteData(ctx, volID, m.ID, file.Ino, 0, strings.NewReader("aaaaaaaaaa")); err != nil {
		t.Fatalf("VFSWriteData: %v", err)
	}
	attr, err := cli.VFSWriteRanges(ctx, volID, m.ID, file.Ino, []api.VFSWriteRange{
		{Offset: 1, Data: []byte("BB")},
		{Offset: 7, Data: []byte("CCCC")},
	})
	if err != nil || attr.Size != 11 {
		t.Fatalf("VFSWriteRanges = %+v, err=%v", attr, err)
	}
	gotVFS, err := cli.VFSReadData(ctx, volID, m.ID, file.Ino, 0, 11)
	if err != nil || string(gotVFS) != "aBBaaaaCCCC" {
		t.Fatalf("VFSReadData = %q, err=%v, want %q", gotVFS, err, "aBBaaaaCCCC")
	}
}

func TestVolumeMetrics(t *testing.T) {
	ctx := t.Context()
	svc, _, cli, _ := newTestServer(t, nil)

	created, err := cli.CreateVolume(ctx, api.CreateVolumeRequest{Name: "metrics-vol"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	volID := created.Volume.ID

	if _, err := cli.WriteFile(ctx, volID, "main", "/doc.txt", strings.NewReader("0123456789"), client.PathWriteOptions{Mode: 0o644}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := cli.WriteFileAt(ctx, volID, "main", "/doc.txt", 3, strings.NewReader("ABCD"), client.PathWriteOptions{}); err != nil {
		t.Fatalf("WriteFileAt: %v", err)
	}

	rc, err := cli.ReadFile(ctx, volID, "main", "/doc.txt")
	if err != nil {
		t.Fatalf("ReadFile workspace: %v", err)
	}
	_, _ = io.ReadAll(rc)
	_ = rc.Close()

	commit, err := cli.CommitVolume(ctx, volID, api.VolumeCommitRequest{Branch: "main", Message: "snap"})
	if err != nil {
		t.Fatalf("CommitVolume: %v", err)
	}
	rc, err = cli.ReadFile(ctx, volID, commit.ID, "/doc.txt")
	if err != nil {
		t.Fatalf("ReadFile snapshot: %v", err)
	}
	_, _ = io.ReadAll(rc)
	_ = rc.Close()

	tw := obs.NewTextWriter()
	svc.WriteMetrics(tw)
	metrics := string(tw.Bytes())
	for _, want := range []string{
		"bowl_volume_write_bytes_total 14\n",
		"bowl_volume_read_extents_total 6\n",
		"bowl_volume_read_ops_total 2\n",
		"bowl_volume_fragmented_files 0\n",
		"bowl_volume_file_extents_max 3\n",
		"bowl_volume_physical_bytes 14\n",
		"bowl_volume_dead_bytes 4\n",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("missing %q in metrics:\n%s", want, metrics)
		}
	}
}
