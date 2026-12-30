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
	sampleVer := api.EnvVersionInfo{
		EnvName:         "py-agent",
		Version:         "v1",
		Envfile:         "FROM oci://ubuntu:24.04\n",
		EnvfileHash:     "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		ArtifactDigests: []string{"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		BlobDigests:     []string{"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
		DetectedABI:     "glibc",
		DiskSizeBytes:   64 << 20,
		InodeCount:      128,
		CreatedAt:       now,
	}

	var lastApply api.ApplyEnvRequest

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/envs/{name}/{version}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastApply)
		_ = json.NewEncoder(w).Encode(sampleVer)
	})
	mux.HandleFunc("GET /v1/envs", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]api.EnvVersionInfo{sampleVer})
	})
	mux.HandleFunc("GET /v1/envs/{name}/{version}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(sampleVer)
	})
	mux.HandleFunc("DELETE /v1/envs/{name}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /v1/envs/{name}/{version}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/envs/prune", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.PruneEnvsResponse{DeletedBlobs: 3, FreedObjects: 10})
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	runCLI := func(stdin string, args ...string) (string, string, int) {
		var out, errBuf bytes.Buffer
		fullArgs := append([]string{"--host", ts.URL}, args...)
		code := RunWithDeps(t.Context(), fullArgs, Deps{
			Stdin:       strings.NewReader(stdin),
			Stdout:      &out,
			Stderr:      &errBuf,
			Getenv:      func(string) string { return "" },
			SearchPaths: []string{},
		})
		return out.String(), errBuf.String(), code
	}

	if out, errOut, code := runCLI("FROM oci://ubuntu:24.04\n", "env", "apply", "py-agent", "v1"); code != 0 || !strings.Contains(out, "py-agent") || lastApply.Envfile != "FROM oci://ubuntu:24.04\n" {
		t.Fatalf("env apply: code=%d out=%q err=%q req=%+v", code, out, errOut, lastApply)
	}
	if out, errOut, code := runCLI("", "env", "ls", "py-agent"); code != 0 || !strings.Contains(out, "v1") {
		t.Fatalf("env ls: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("", "env", "inspect", "py-agent"); code != 0 || !strings.Contains(out, "glibc") {
		t.Fatalf("env inspect: code=%d out=%q err=%q", code, out, errOut)
	}
	if out, errOut, code := runCLI("", "env", "prune"); code != 0 || !strings.Contains(out, "10") {
		t.Fatalf("env prune: code=%d out=%q err=%q", code, out, errOut)
	}
	if _, errOut, code := runCLI("", "env", "rm", "py-agent", "v1"); code != 0 {
		t.Fatalf("env rm version: code=%d err=%q", code, errOut)
	}
	if _, errOut, code := runCLI("", "env", "rm", "py-agent"); code != 0 {
		t.Fatalf("env rm: code=%d err=%q", code, errOut)
	}
}
