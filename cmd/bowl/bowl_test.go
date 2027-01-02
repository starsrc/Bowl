package main

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/websocket"

	"github.com/starsrc/bowl/internal/control/api"
)

func runCLI(t *testing.T, args []string, stdin io.Reader, searchPaths []string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if stdin == nil {
		stdin = bytes.NewReader(nil)
	}
	code := run(t.Context(), args, deps{
		stdin:       stdin,
		stdout:      &stdout,
		stderr:      &stderr,
		lookupEnv:   func(string) (string, bool) { return "", false },
		searchPaths: searchPaths,
	})
	return code, stdout.String(), stderr.String()
}

func writeJSONResp(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func TestVersionAndHealth(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "bowl-uds-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "bowld.sock")

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/health" {
				http.NotFound(w, r)
				return
			}
			writeJSONResp(w, http.StatusOK, api.HealthResponse{Status: "ok", Database: "ok"})
		}),
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	cfgDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(cfgDir, "bowl.yaml"), []byte("unix_socket: "+sockPath+"\n"), 0o600); err != nil {
		t.Fatalf("write bowl.yaml: %v", err)
	}

	if code, out, errOut := runCLI(t, []string{"version"}, nil, nil); code != exitOK || errOut != "" || !strings.Contains(out, "VERSION") {
		t.Fatalf("version: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, out, errOut := runCLI(t, []string{"health"}, nil, []string{cfgDir}); code != exitOK || errOut != "" || !strings.Contains(out, "STATUS") {
		t.Fatalf("health table: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, out, errOut := runCLI(t, []string{"-q", "health"}, nil, []string{cfgDir}); code != exitOK || errOut != "" || out != "ok\n" {
		t.Fatalf("health quiet: code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, errOut := runCLI(t, []string{"--json", "health"}, nil, []string{cfgDir})
	if code != exitOK || errOut != "" {
		t.Fatalf("health json: code=%d err=%q", code, errOut)
	}
	var resp api.HealthResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil || resp.Status != "ok" {
		t.Fatalf("health json decode: err=%v resp=%+v", err, resp)
	}
}

func TestVolumeCommands(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	rawPayload := []byte{0x00, 'h', 'i', 0xff, '\n'}
	var written []byte

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/volumes", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusCreated, api.CreateVolumeResponse{
			Volume: api.VolumeInfo{ID: "vol-1", Name: "data", DefaultBranch: "main", CreatedAt: now},
			Commit: api.CommitInfo{ID: "c1", CreatedAt: now},
		})
	})
	mux.HandleFunc("GET /v1/volumes", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.VolumeInfo{{ID: "vol-1", Name: "data", DefaultBranch: "main", CreatedAt: now}})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.VolumeInfo{ID: "vol-1", Name: "data", DefaultBranch: "main", CreatedAt: now})
	})
	mux.HandleFunc("PATCH /v1/volumes/vol-1/quota", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.VolumeInfo{ID: "vol-1", Quota: api.QuotaInfo{MaxBytes: 1024, MaxFiles: 10}})
	})
	mux.HandleFunc("DELETE /v1/volumes/vol-1", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/volumes/vol-1/branches", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusCreated, api.BranchInfo{VolumeID: "vol-1", Name: "feat/a", CommitID: "c1"})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/branches", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.BranchInfo{{VolumeID: "vol-1", Name: "main", CommitID: "c1"}})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/branch", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "feat/a", CommitID: "c1"})
	})
	mux.HandleFunc("POST /v1/volumes/vol-1/branch/reset", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "feat/a", CommitID: "c0"})
	})
	mux.HandleFunc("DELETE /v1/volumes/vol-1/branch", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/volumes/vol-1/commit", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusCreated, api.CommitInfo{ID: "c4", VolumeID: "vol-1"})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/log", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.CommitInfo{{ID: "c2", Message: "m1"}})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/resolve", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.CommitInfo{ID: "c2"})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/diff", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.DiffEntryInfo{{Path: "/a", Kind: "added"}})
	})
	mux.HandleFunc("POST /v1/volumes/vol-1/merge", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.MergeResponse{Commit: api.CommitInfo{ID: "c3"}, FastForward: true})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/fs/ls", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.DirEntryInfo{{Name: "etc", Kind: "dir"}})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/fs/stat", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.FileAttrInfo{Kind: "regular", Mode: 0o644, Size: 5})
	})
	mux.HandleFunc("PUT /v1/volumes/vol-1/fs/file", func(w http.ResponseWriter, r *http.Request) {
		written, _ = io.ReadAll(r.Body)
		writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "main", Dirty: true})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/fs/file", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(rawPayload)
	})
	mux.HandleFunc("DELETE /v1/volumes/vol-1/fs/path", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "main", Dirty: true})
	})
	mux.HandleFunc("GET /v1/volumes/vol-1/mounts", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.MountInfo{{ID: "m1", Branch: "main", Mode: "rw", Mountpoint: "/mnt/m1"}})
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	base := []string{"--host", srv.URL}
	for _, args := range [][]string{
		{"vol", "create", "--name", "data", "--max-bytes", "1024"},
		{"vol", "ls"},
		{"vol", "inspect", "vol-1"},
		{"vol", "quota", "vol-1", "--max-bytes", "1024", "--max-files", "10"},
		{"vol", "br", "create", "vol-1", "feat/a", "main"},
		{"vol", "fork", "vol-1", "feat/b", "--from", "main"},
		{"vol", "br", "ls", "vol-1"},
		{"vol", "br", "inspect", "vol-1", "feat/a"},
		{"vol", "br", "reset", "vol-1", "feat/a", "c0", "--prune"},
		{"vol", "commit", "vol-1", "--branch", "main", "-m", "snap"},
		{"vol", "log", "vol-1", "--ref", "main", "--limit", "5"},
		{"vol", "resolve", "vol-1", "main"},
		{"vol", "diff", "vol-1", "c1", "c2", "--subpath", "/a"},
		{"vol", "merge", "vol-1", "--target", "main", "--source", "feat/a"},
		{"vol", "fs", "ls", "vol-1", "/"},
		{"vol", "fs", "stat", "vol-1", "/a"},
		{"vol", "fs", "rm", "vol-1", "/a"},
		{"vol", "mounts", "vol-1"},
		{"vol", "br", "rm", "vol-1", "feat/a"},
		{"vol", "rm", "vol-1"},
	} {
		if code, _, errOut := runCLI(t, append(base, args...), nil, nil); code != exitOK || errOut != "" {
			t.Fatalf("%v: code=%d err=%q", args, code, errOut)
		}
	}

	if code, _, errOut := runCLI(t, append(base, "vol", "fs", "write", "vol-1", "/bin/data", "--mode", "0755"), bytes.NewReader(rawPayload), nil); code != exitOK || errOut != "" || !bytes.Equal(written, rawPayload) {
		t.Fatalf("fs write: code=%d err=%q body=%x", code, errOut, written)
	}
	if code, out, errOut := runCLI(t, append(base, "vol", "fs", "cat", "vol-1", "/bin/data"), nil, nil); code != exitOK || errOut != "" || !bytes.Equal([]byte(out), rawPayload) {
		t.Fatalf("fs cat: code=%d err=%q out=%x", code, errOut, []byte(out))
	}
}

func TestLayerCommands(t *testing.T) {
	sample := api.LayerInfo{
		Digest:    "sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
		Kind:      "tool",
		Name:      "uv",
		Version:   "0.6.12",
		Prefix:    "/opt/bowl/tools/uv",
		Compat:    api.LayerCompatInfo{OS: "linux", Arch: "amd64", ABI: "static"},
		TotalSize: 2048,
		Refs:      []string{"local://uv:0.6.12"},
		CreatedAt: time.Unix(1700000000, 0).UTC(),
	}

	var sawContextFile bool
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/layers/pull", func(w http.ResponseWriter, _ *http.Request) { writeJSONResp(w, http.StatusOK, sample) })
	mux.HandleFunc("GET /v1/layers", func(w http.ResponseWriter, _ *http.Request) { writeJSONResp(w, http.StatusOK, []api.LayerInfo{sample}) })
	mux.HandleFunc("GET /v1/layers/ref", func(w http.ResponseWriter, _ *http.Request) { writeJSONResp(w, http.StatusOK, sample) })
	mux.HandleFunc("POST /v1/layers/build", func(w http.ResponseWriter, r *http.Request) {
		mr, err := r.MultipartReader()
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for {
			part, err := mr.NextPart()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if part.FormName() == "context" {
				for tr := tar.NewReader(part); ; {
					hdr, err := tr.Next()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						_ = part.Close()
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if hdr.Name == "bin/uv" {
						sawContextFile = true
					}
				}
			}
			_ = part.Close()
		}
		writeJSONResp(w, http.StatusCreated, []api.LayerInfo{sample})
	})
	mux.HandleFunc("POST /v1/layers/push", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.PushLayerResponse{Digest: sample.Digest, TargetRef: "ghcr.io/starsrc/uv:0.6.12"})
	})
	mux.HandleFunc("POST /v1/layers/export", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("DELETE /v1/layers/ref", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST /v1/layers/prune", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.PruneLayersResponse{DeletedBlobs: 2, ReclaimedBytes: 4096})
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	buildDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(buildDir, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(buildDir, "bin", "uv"), []byte("uv-bin"), 0o755); err != nil {
		t.Fatalf("write uv: %v", err)
	}
	envfilePath := filepath.Join(buildDir, "Envfile")
	envfile := "TOOL AS local://uv:0.6.12\n  PREFIX /opt/bowl/tools/uv\n  ABI static\n  COPY ./bin/uv /opt/bowl/tools/uv/bin/uv\n"
	if err := os.WriteFile(envfilePath, []byte(envfile), 0o644); err != nil {
		t.Fatalf("write Envfile: %v", err)
	}

	base := []string{"--host", srv.URL}
	for _, args := range [][]string{
		{"layer", "pull", "oci://ghcr.io/starsrc/uv:0.6.12"},
		{"layer", "ls", "--kind", "tool", "--all"},
		{"layer", "inspect", "local://uv:0.6.12", "--platform", "linux/amd64"},
		{"layer", "build", "-f", envfilePath, "--target", "local://uv:0.6.12", "--platform", "linux/amd64", "--no-cache"},
		{"layer", "push", "local://uv:0.6.12", "ghcr.io/starsrc/uv:0.6.12"},
		{"layer", "export", "local://uv:0.6.12", filepath.Join(t.TempDir(), "uv.oci.tar")},
		{"layer", "rm", "local://uv:0.6.12", "--platform", "linux/amd64"},
		{"layer", "prune", "--cache"},
	} {
		if code, _, errOut := runCLI(t, append(base, args...), nil, nil); code != exitOK || errOut != "" {
			t.Fatalf("%v: code=%d err=%q", args, code, errOut)
		}
	}
	if !sawContextFile {
		t.Fatalf("layer build did not stream bin/uv in multipart context tar")
	}
}

func TestEnvCommands(t *testing.T) {
	sample := api.EnvVersionInfo{
		EnvName:       "py-agent",
		Version:       "v1",
		OS:            "linux",
		Arch:          "amd64",
		DetectedABI:   "glibc",
		VCPU:          4,
		MemoryMB:      1024,
		DiskSizeBytes: 256 << 20,
		InodeCount:    128,
		GoldenSnapshot: &api.GoldenSnapshotInfo{
			KernelID:       "sha256:k1",
			VMStateBytes:   4096,
			MemSizeBytes:   1024 << 20,
			MemStoredBytes: 32 << 20,
			DiskDeltaBytes: 8192,
		},
		CreatedAt: time.Unix(1700000000, 0).UTC(),
	}

	var gotApply api.ApplyEnvRequest
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/envs/{name}/{version}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&gotApply)
		writeJSONResp(w, http.StatusOK, sample)
	})
	mux.HandleFunc("GET /v1/envs", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.EnvVersionInfo{sample})
	})
	mux.HandleFunc("GET /v1/envs/{name}/{version}", func(w http.ResponseWriter, _ *http.Request) { writeJSONResp(w, http.StatusOK, sample) })
	mux.HandleFunc("DELETE /v1/envs/{name}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("DELETE /v1/envs/{name}/{version}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST /v1/envs/prune", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.PruneEnvsResponse{DeletedBlobs: 3, FreedObjects: 10})
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	base := []string{"--host", srv.URL}
	if code, out, errOut := runCLI(t, append(base, "env", "apply", "py-agent", "v1", "--platform", "linux/amd64", "--no-cache", "--vcpu", "4", "--memory-mb", "1024", "--rootfs-size", "268435456"), strings.NewReader("ROOTFS oci://ubuntu:24.04\n"), nil); code != exitOK || errOut != "" || !strings.Contains(out, "py-agent") || !strings.Contains(out, "GOLDEN_KERNEL_ID") || gotApply.VCPU != 4 || gotApply.MemoryMB != 1024 || gotApply.DiskSizeBytes != 256<<20 {
		t.Fatalf("env apply: code=%d out=%q err=%q req=%+v", code, out, errOut, gotApply)
	}
	for _, args := range [][]string{
		{"env", "ls", "py-agent", "--platform", "linux/amd64"},
		{"env", "inspect", "py-agent", "--platform", "linux/amd64"},
		{"env", "prune"},
		{"env", "rm", "py-agent", "v1", "--platform", "linux/amd64"},
		{"env", "rm", "py-agent"},
	} {
		if code, _, errOut := runCLI(t, append(base, args...), nil, nil); code != exitOK || errOut != "" {
			t.Fatalf("%v: code=%d err=%q", args, code, errOut)
		}
	}
}

func TestErrorExitCodes(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/volumes/bad", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusBadRequest, api.ErrorResponse{Error: api.ErrorBody{Code: api.CodeInvalidInput, Message: "bad"}})
	})
	mux.HandleFunc("GET /v1/volumes/missing", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusNotFound, api.ErrorResponse{Error: api.ErrorBody{Code: api.CodeNotFound, Message: "missing"}})
	})
	mux.HandleFunc("POST /v1/volumes/vol-1/merge", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusConflict, api.ErrorResponse{
			Error: api.ErrorBody{
				Code:      api.CodeConflict,
				Message:   "merge conflict",
				Conflicts: []api.MergeConflict{{Path: "/etc/app.conf", Reason: "both modified"}},
			},
		})
	})
	mux.HandleFunc("GET /v1/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusInternalServerError, api.ErrorResponse{Error: api.ErrorBody{Code: api.CodeInternal, Message: "down"}})
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	base := []string{"--host", srv.URL}
	if code, _, _ := runCLI(t, append(base, "vol", "inspect", "bad"), nil, nil); code != exitUsage {
		t.Fatalf("400: got %d want %d", code, exitUsage)
	}
	if code, _, _ := runCLI(t, append(base, "vol", "inspect", "missing"), nil, nil); code != exitNotFound {
		t.Fatalf("404: got %d want %d", code, exitNotFound)
	}
	if code, _, errOut := runCLI(t, append(base, "vol", "merge", "vol-1", "--target", "main", "--source", "feat"), nil, nil); code != exitConflict || !strings.Contains(errOut, "conflict: /etc/app.conf (both modified)") {
		t.Fatalf("409: got code=%d err=%q", code, errOut)
	}
	if code, _, _ := runCLI(t, append(base, "health"), nil, nil); code != exitGeneral {
		t.Fatalf("500: got %d want %d", code, exitGeneral)
	}
}

func TestSandboxCommands(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	sample := api.SandboxInfo{
		ID:              "sb-1",
		EnvName:         "py-agent",
		EnvVersion:      "v1",
		State:           "running",
		VCPU:            2,
		MemoryMB:        512,
		RootfsSizeBytes: 8 << 30,
		TTL:             "1h0m0s",
		IdleTimeout:     "5m0s",
		Network:         api.SandboxNetworkPolicy{AllowInternetAccess: false, AllowOut: []string{"api.github.com:443:tcp"}},
		HostIP:          "10.11.0.1",
		CreatedAt:       now,
		LastActiveAt:    now,
		ExpiresAt:       now.Add(time.Hour),
	}
	point := api.SandboxMetricPoint{
		TimestampUnix: now.Unix(),
		Timestamp:     now.Format(time.RFC3339),
		CPUCount:      2,
		CPUUsedPct:    12.5,
		MemUsed:       64 << 20,
		MemTotal:      512 << 20,
		DiskUsed:      16 << 20,
		DiskTotal:     8 << 30,
	}

	var createReqs []api.CreateSandboxRequest
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		var req api.CreateSandboxRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		createReqs = append(createReqs, req)
		writeJSONResp(w, http.StatusCreated, sample)
	})
	mux.HandleFunc("GET /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.SandboxInfo{sample})
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}", func(w http.ResponseWriter, _ *http.Request) { writeJSONResp(w, http.StatusOK, sample) })
	mux.HandleFunc("PUT /v1/sandboxes/{id}/network", func(w http.ResponseWriter, _ *http.Request) { writeJSONResp(w, http.StatusOK, sample) })
	mux.HandleFunc("POST /v1/sandboxes/{id}/exec", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.ExecSandboxResponse{ExitCode: 0, Stdout: "hello\n", DurationMs: 4})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/ssh-keys", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusCreated, api.SandboxSSHKeyInfo{ID: "k-1", Fingerprint: "SHA256:abc", PublicKey: "ssh-ed25519 AAAA", CreatedAt: now})
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/ssh-keys", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.SandboxSSHKeyInfo{{ID: "k-1", Fingerprint: "SHA256:abc", PublicKey: "ssh-ed25519 AAAA", CreatedAt: now}})
	})
	mux.HandleFunc("DELETE /v1/sandboxes/{id}/ssh-keys/{key_id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.SandboxMetricPoint{point})
	})
	mux.HandleFunc("GET /v1/sandboxes/metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, map[string]api.SandboxMetricPoint{"sb-1": point})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/pause", func(w http.ResponseWriter, _ *http.Request) {
		p := sample
		p.State = "paused"
		p.PausedAt = now
		writeJSONResp(w, http.StatusOK, p)
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/resume", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, sample)
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/snapshot", func(w http.ResponseWriter, r *http.Request) {
		var req api.SnapshotSandboxRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		writeJSONResp(w, http.StatusCreated, api.EnvVersionInfo{EnvName: req.EnvName, Version: req.EnvVersion, OS: "linux", Arch: "amd64", CreatedAt: now})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/rollback", func(w http.ResponseWriter, r *http.Request) {
		var req api.RollbackSandboxRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		rb := sample
		rb.EnvName = req.EnvName
		rb.EnvVersion = req.EnvVersion
		writeJSONResp(w, http.StatusOK, rb)
	})
	mux.HandleFunc("DELETE /v1/sandboxes/{id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	base := []string{"--host", srv.URL}
	for _, args := range [][]string{
		{"sandbox", "create", "py-agent:v1", "--vcpu", "2", "--memory-mb", "512", "--ttl", "1h", "--idle-timeout", "10m", "--on-timeout", "pause", "--auto-resume", "--env", "A=1", "--metadata", "team=core", "--idempotency-key", "k1"},
		{"sandbox", "create", "py-agent:v1", "--idle-timeout", "0s"},
		{"sandbox", "ls", "--state", "running", "--env", "py-agent", "--metadata", "team=core"},
		{"sandbox", "get", "sb-1"},
		{"sandbox", "pause", "sb-1"},
		{"sandbox", "resume", "sb-1"},
		{"sandbox", "snapshot", "sb-1", "--env", "py-agent", "--version", "v2"},
		{"sandbox", "rollback", "sb-1", "py-agent:v1"},
		{"sandbox", "network", "sb-1", "--allow-internet=false", "--allow-out", "api.github.com:443:tcp"},
		{"sandbox", "ssh-key", "add", "sb-1", "ssh-ed25519 AAAA"},
		{"sandbox", "ssh-key", "ls", "sb-1"},
		{"sandbox", "ssh-key", "rm", "sb-1", "k-1"},
		{"sandbox", "metrics", "sb-1", "--start", "100", "--end", "200"},
		{"sandbox", "metrics", "--ids", "sb-1"},
		{"sandbox", "rm", "sb-1"},
	} {
		if code, _, errOut := runCLI(t, append(base, args...), nil, nil); code != exitOK || errOut != "" {
			t.Fatalf("%v: code=%d err=%q", args, code, errOut)
		}
	}
	if len(createReqs) != 2 ||
		createReqs[0].TTL != "1h" || createReqs[0].IdleTimeout == nil || *createReqs[0].IdleTimeout != "10m" ||
		createReqs[0].Lifecycle == nil || createReqs[0].Lifecycle.OnTimeout != "pause" || !createReqs[0].Lifecycle.AutoResume ||
		createReqs[1].TTL != "" || createReqs[1].IdleTimeout == nil || *createReqs[1].IdleTimeout != "0s" || createReqs[1].Lifecycle != nil {
		t.Fatalf("unexpected create requests: %+v", createReqs)
	}
	if code, out, errOut := runCLI(t, append(base, "sandbox", "exec", "sb-1", "--", "echo", "hello"), nil, nil); code != exitOK || errOut != "" || out != "hello\n" {
		t.Fatalf("sandbox exec: code=%d out=%q err=%q", code, out, errOut)
	}
}

func TestSandboxExecExitCode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, api.ExecSandboxResponse{ExitCode: 42, Stdout: "out\n", Stderr: "fail\n"})
	}))
	t.Cleanup(srv.Close)

	code, out, errOut := runCLI(t, []string{"--host", srv.URL, "sandbox", "exec", "sb-1", "--cmd", "exit 42"}, nil, nil)
	if code != 42 || out != "out\n" || errOut != "fail\n" {
		t.Fatalf("sandbox exec exit code: code=%d out=%q err=%q", code, out, errOut)
	}
}

func TestSandboxStreamingAndPTYCLI(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes/{id}/commands", func(w http.ResponseWriter, r *http.Request) {
		var req api.StartCommandRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Background {
			writeJSONResp(w, http.StatusCreated, api.ProcessInfo{PID: 88, Cmd: req.Cmd, Running: true})
			return
		}
		code := 0
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w)
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventStart, PID: 89})
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventStdout, Data: "stream-ok\n"})
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventExit, PID: 89, ExitCode: &code})
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/commands", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusOK, []api.ProcessInfo{{PID: 88, Cmd: "sleep 60", Running: true}})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/commands/{pid}/attach", func(w http.ResponseWriter, _ *http.Request) {
		code := 0
		enc := json.NewEncoder(w)
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventStdout, Data: "attached-ok\n"})
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventExit, PID: 88, ExitCode: &code})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/commands/{pid}/kill", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/pty", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONResp(w, http.StatusCreated, api.ProcessInfo{PID: 90, Cmd: "/bin/sh", Running: true})
	})
	mux.Handle("GET /v1/sandboxes/{id}/pty/{pid}/ws", websocket.Server{
		Handshake: func(*websocket.Config, *http.Request) error { return nil },
		Handler: func(ws *websocket.Conn) {
			defer ws.Close()
			buf := make([]byte, 32)
			n, _ := ws.Read(buf)
			ws.PayloadType = websocket.BinaryFrame
			_, _ = ws.Write(append([]byte("pty:"), buf[:n]...))
		},
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	base := []string{"--host", srv.URL}

	if code, out, errOut := runCLI(t, append(base, "sandbox", "exec", "sb-1", "--stream", "--cmd", "echo stream-ok"), nil, nil); code != exitOK || errOut != "" || out != "stream-ok\n" {
		t.Fatalf("exec --stream: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, out, errOut := runCLI(t, append(base, "sandbox", "exec", "sb-1", "--background", "--cmd", "sleep 60"), nil, nil); code != exitOK || errOut != "" || !strings.Contains(out, "88") {
		t.Fatalf("exec --background: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, out, errOut := runCLI(t, append(base, "sandbox", "ps", "sb-1"), nil, nil); code != exitOK || errOut != "" || !strings.Contains(out, "sleep 60") {
		t.Fatalf("ps: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, out, errOut := runCLI(t, append(base, "sandbox", "attach", "sb-1", "88"), nil, nil); code != exitOK || errOut != "" || out != "attached-ok\n" {
		t.Fatalf("attach: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, _, errOut := runCLI(t, append(base, "sandbox", "kill", "sb-1", "88", "--signal", "SIGTERM"), nil, nil); code != exitOK || errOut != "" {
		t.Fatalf("kill: code=%d err=%q", code, errOut)
	}
	if code, out, errOut := runCLI(t, append(base, "sandbox", "pty", "sb-1", "--cols", "80", "--rows", "24"), strings.NewReader("hi"), nil); code != exitOK || errOut != "" || out != "pty:hi" {
		t.Fatalf("pty: code=%d out=%q err=%q", code, out, errOut)
	}
}
