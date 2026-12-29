package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
)

func TestLayerCLICommandsAndVolumeComposeFlags(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	sampleLayer := api.LayerInfo{
		Digest:       "sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
		MediaType:    "application/vnd.oci.image.manifest.v1+json",
		ArtifactType: "application/vnd.bowl.layer.v1",
		ConfigDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Kind:         "tool",
		Name:         "uv",
		Version:      "0.6.12",
		Prefix:       "/opt/bowl/tools/uv",
		Compat:       api.LayerCompatInfo{OS: "linux", Arch: "amd64", ABI: "static"},
		Runtime: &api.LayerRuntimeInfo{
			Path: []string{"/opt/bowl/tools/uv/bin"},
		},
		LayerDigests: []string{"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
		TotalSize:    2048,
		Refs:         []string{"local://uv:0.6.12"},
		CreatedAt:    now,
	}

	var lastVolReq api.CreateVolumeRequest
	var lastExtractReq api.ExtractLayerRequest
	var lastPushReq api.PushLayerRequest

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/layers/pull", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(sampleLayer)
	})
	mux.HandleFunc("GET /v1/layers", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]api.LayerInfo{sampleLayer})
	})
	mux.HandleFunc("GET /v1/layers/{ref}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(sampleLayer)
	})
	mux.HandleFunc("POST /v1/layers/pack", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(sampleLayer)
	})
	mux.HandleFunc("POST /v1/layers/extract", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastExtractReq)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(sampleLayer)
	})
	mux.HandleFunc("POST /v1/layers/push", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastPushReq)
		_ = json.NewEncoder(w).Encode(api.PushLayerResponse{
			Digest:    sampleLayer.Digest,
			TargetRef: lastPushReq.TargetRef,
		})
	})
	mux.HandleFunc("POST /v1/layers/export", func(w http.ResponseWriter, r *http.Request) {
		var req api.ExportLayerRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = json.NewEncoder(w).Encode(api.ExportLayerResponse{Ref: req.Ref, DestPath: req.DestPath})
	})
	mux.HandleFunc("DELETE /v1/layers/{ref}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/layers/prune", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.PruneLayersResponse{DeletedBlobs: 2, ReclaimedBytes: 4096})
	})
	mux.HandleFunc("POST /v1/volumes", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastVolReq)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(api.CreateVolumeResponse{
			Volume: api.VolumeInfo{
				ID:            "vol-1",
				Name:          lastVolReq.Name,
				Kind:          "rootfs",
				ImageRef:      lastVolReq.Rootfs,
				LayerRefs:     []string{lastVolReq.Rootfs, "local://uv:0.6.12"},
				DefaultBranch: "main",
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Commit: api.CommitInfo{ID: "cmt-1", VolumeID: "vol-1", CreatedAt: now},
		})
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	runCLI := func(args ...string) (string, string, int) {
		var out, errBuf bytes.Buffer
		fullArgs := append([]string{"--host", ts.URL}, args...)
		code := RunWithDeps(t.Context(), fullArgs, Deps{
			Stdin:       strings.NewReader(""),
			Stdout:      &out,
			Stderr:      &errBuf,
			Getenv:      func(string) string { return "" },
			SearchPaths: []string{},
		})
		return out.String(), errBuf.String(), code
	}

	if out, errOut, code := runCLI("layer", "pull", "oci://ghcr.io/starsrc/uv:0.6.12"); code != 0 || !strings.Contains(out, "uv") {
		t.Fatalf("layer pull: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("layer", "ls", "--kind", "tool"); code != 0 || !strings.Contains(out, "local://uv:0.6.12") {
		t.Fatalf("layer ls: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("layer", "inspect", "local://uv:0.6.12"); code != 0 || !strings.Contains(out, "/opt/bowl/tools/uv") {
		t.Fatalf("layer inspect: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("layer", "pack", t.TempDir()); code != 0 || !strings.Contains(out, "uv") {
		t.Fatalf("layer pack: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("layer", "extract", "vol-1", "--mode", "subpath", "--subpath", "/opt/bowl/tools/uv", "--name", "uv", "--version", "0.6.12"); code != 0 || lastExtractReq.Subpath != "/opt/bowl/tools/uv" {
		t.Fatalf("layer extract: code=%d out=%q err=%q req=%+v", code, out, errOut, lastExtractReq)
	}
	if out, errOut, code := runCLI("layer", "push", "local://uv:0.6.12", "ghcr.io/starsrc/uv:0.6.12"); code != 0 || lastPushReq.TargetRef != "ghcr.io/starsrc/uv:0.6.12" {
		t.Fatalf("layer push: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("layer", "export", "local://uv:0.6.12", "uv.oci.tar"); code != 0 || !strings.Contains(out, "uv.oci.tar") {
		t.Fatalf("layer export: code=%d out=%q err=%q", code, out, errOut)
	}
	if _, errOut, code := runCLI("layer", "rm", "local://uv:0.6.12"); code != 0 {
		t.Fatalf("layer rm: code=%d err=%q", code, errOut)
	}
	if out, errOut, code := runCLI("layer", "prune", "--compose-cache"); code != 0 || !strings.Contains(out, "4096") {
		t.Fatalf("layer prune: code=%d out=%q err=%q", code, out, errOut)
	}

	out, errOut, code := runCLI(
		"volume", "create",
		"--name", "sb",
		"--rootfs", "oci://ubuntu:24.04",
		"--layer", "local://uv:0.6.12",
		"--layer", "local://skills:1.0:mount=/workspace/skills,strategy=overwrite",
		"--env", "UV_CACHE_DIR=/tmp/custom",
	)
	if code != 0 || !strings.Contains(out, "vol-1") {
		t.Fatalf("volume create composed: code=%d out=%q err=%q", code, out, errOut)
	}
	if lastVolReq.Rootfs != "oci://ubuntu:24.04" || len(lastVolReq.Layers) != 2 ||
		lastVolReq.Layers[1].Ref != "local://skills:1.0" ||
		lastVolReq.Layers[1].MountPath != "/workspace/skills" ||
		lastVolReq.Layers[1].Strategy != "overwrite" ||
		lastVolReq.EnvOverrides["UV_CACHE_DIR"] != "/tmp/custom" {
		t.Fatalf("unexpected CreateVolumeRequest: %+v", lastVolReq)
	}
}
