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

func TestEnvCLICommands(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	sampleEnv := api.EnvInfo{
		ID:            "env-1",
		Name:          "py-agent",
		Description:   "python sandbox",
		LatestVersion: 1,
		ActiveVersion: 1,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	sampleVer := api.EnvVersionInfo{
		RecipeID:        "env-1",
		Version:         1,
		Rootfs:          "oci://ubuntu:24.04",
		Layers:          []api.LayerMountSpec{{Ref: "local://uv:0.6.12"}},
		ArtifactDigests: []string{"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		StackDigest:     "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		DetectedABI:     "glibc",
		Message:         "init",
		CreatedAt:       now,
	}

	var lastCreateReq api.CreateEnvRequest
	var lastPublishReq api.PublishEnvVersionRequest
	var lastActivateReq api.ActivateEnvVersionRequest
	var lastPrepareReq api.PrepareEnvRequest
	var lastPruneReq api.PruneEnvsRequest

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/envs", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastCreateReq)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(api.CreateEnvResponse{Env: sampleEnv, Version: &sampleVer})
	})
	mux.HandleFunc("GET /v1/envs", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]api.EnvInfo{sampleEnv})
	})
	mux.HandleFunc("GET /v1/envs/{id}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(sampleEnv)
	})
	mux.HandleFunc("DELETE /v1/envs/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/envs/{id}/versions", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastPublishReq)
		v2 := sampleVer
		v2.Version = 2
		v2.Message = lastPublishReq.Message
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(v2)
	})
	mux.HandleFunc("GET /v1/envs/{id}/versions", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]api.EnvVersionInfo{sampleVer})
	})
	mux.HandleFunc("GET /v1/envs/{id}/versions/{version}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(sampleVer)
	})
	mux.HandleFunc("POST /v1/envs/{id}/activate", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastActivateReq)
		updated := sampleEnv
		updated.ActiveVersion = lastActivateReq.Version
		_ = json.NewEncoder(w).Encode(updated)
	})
	mux.HandleFunc("POST /v1/envs/{id}/prepare", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastPrepareReq)
		_ = json.NewEncoder(w).Encode(api.PreparedImageInfo{
			StackDigest:   sampleVer.StackDigest,
			DiskSizeBytes: 64 << 20,
			InodeCount:    128,
			BlobDigests:   []string{"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
			DetectedABI:   "glibc",
			CacheHit:      true,
			CreatedAt:     now,
			LastUsedAt:    now,
		})
	})
	mux.HandleFunc("POST /v1/envs/prune", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastPruneReq)
		_ = json.NewEncoder(w).Encode(api.PruneEnvsResponse{
			DeletedImages: 2,
			DeletedBlobs:  3,
			FreedObjects:  10,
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

	out, errOut, code := runCLI(
		"env", "create", "py-agent",
		"--description", "python sandbox",
		"--rootfs", "oci://ubuntu:24.04",
		"--layer", "local://uv:0.6.12",
		"--layer", "local://skills:1.0:mount=/workspace/skills,strategy=overwrite",
		"--env", "UV_CACHE_DIR=/tmp/custom",
		"-m", "init",
	)
	if code != 0 || !strings.Contains(out, "env-1") {
		t.Fatalf("env create: code=%d out=%q err=%q", code, out, errOut)
	}
	if lastCreateReq.Name != "py-agent" || lastCreateReq.Rootfs != "oci://ubuntu:24.04" ||
		len(lastCreateReq.Layers) != 2 ||
		lastCreateReq.Layers[1].MountPath != "/workspace/skills" ||
		lastCreateReq.Layers[1].Strategy != "overwrite" ||
		lastCreateReq.EnvOverrides["UV_CACHE_DIR"] != "/tmp/custom" {
		t.Fatalf("unexpected CreateEnvRequest: %+v", lastCreateReq)
	}

	if out, errOut, code := runCLI("env", "list"); code != 0 || !strings.Contains(out, "py-agent") {
		t.Fatalf("env list: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("env", "inspect", "py-agent"); code != 0 || !strings.Contains(out, "python sandbox") {
		t.Fatalf("env inspect: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("env", "inspect", "py-agent", "--version", "1"); code != 0 || !strings.Contains(out, "oci://ubuntu:24.04") {
		t.Fatalf("env inspect --version: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("env", "publish", "py-agent", "--rootfs", "oci://ubuntu:24.04", "--activate", "-m", "v2"); code != 0 || !strings.Contains(out, "v2") || !lastPublishReq.Activate {
		t.Fatalf("env publish: code=%d out=%q err=%q req=%+v", code, out, errOut, lastPublishReq)
	}
	if out, errOut, code := runCLI("env", "versions", "py-agent"); code != 0 || !strings.Contains(out, "glibc") {
		t.Fatalf("env versions: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("env", "activate", "py-agent", "2"); code != 0 || lastActivateReq.Version != 2 || !strings.Contains(out, "2") {
		t.Fatalf("env activate: code=%d out=%q err=%q req=%+v", code, out, errOut, lastActivateReq)
	}
	if out, errOut, code := runCLI("env", "prepare", "py-agent", "--version", "1"); code != 0 || lastPrepareReq.Version != 1 || !strings.Contains(out, "128") {
		t.Fatalf("env prepare: code=%d out=%q err=%q req=%+v", code, out, errOut, lastPrepareReq)
	}
	if out, errOut, code := runCLI("env", "prune", "--keep", "4", "--max-age", "24h", "--all"); code != 0 || lastPruneReq.KeepEntries != 4 || lastPruneReq.MaxAge != "24h" || !lastPruneReq.EvictAll || !strings.Contains(out, "10") {
		t.Fatalf("env prune: code=%d out=%q err=%q req=%+v", code, out, errOut, lastPruneReq)
	}
	if _, errOut, code := runCLI("env", "delete", "py-agent"); code != 0 {
		t.Fatalf("env delete: code=%d err=%q", code, errOut)
	}
}
