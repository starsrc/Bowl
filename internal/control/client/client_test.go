package client_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func TestClientUDSTransport(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "bowl-uds-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	sockPath := filepath.Join(tmpDir, "bowld.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.HealthResponse{Status: "ok", Database: "ok"})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	c, err := client.New(client.Options{SocketPath: sockPath})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	got, err := c.Health(t.Context())
	if err != nil || got.Status != "ok" {
		t.Fatalf("Health over UDS = %+v, err=%v", got, err)
	}
}

func TestClientHTTPAndAPIErrors(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/layers/ref", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		_ = json.NewEncoder(w).Encode(api.LayerInfo{
			Refs:   []string{q.Get("ref")},
			Compat: api.LayerCompatInfo{OS: q.Get("os"), Arch: q.Get("arch")},
		})
	})
	mux.HandleFunc("POST /v1/layers/build", func(w http.ResponseWriter, r *http.Request) {
		mr, err := r.MultipartReader()
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var meta api.BuildLayersRequest
		var ctxBytes []byte
		for {
			part, err := mr.NextPart()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			switch part.FormName() {
			case "metadata":
				_ = json.NewDecoder(part).Decode(&meta)
			case "context":
				ctxBytes, _ = io.ReadAll(part)
			}
			_ = part.Close()
		}
		if meta.Target != "local://demo:v1" || string(ctxBytes) != "fake-tar" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode([]api.LayerInfo{{Name: "demo", Version: "v1"}})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/merge", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(api.ErrorResponse{
			Error: api.ErrorBody{
				Code:      api.CodeConflict,
				Message:   "merge conflict",
				Conflicts: []api.MergeConflict{{Path: "/a.txt", Reason: "both_modified"}},
			},
		})
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	got, err := c.GetLayer(t.Context(), "oci://ghcr.io/starsrc/uv:0.6.12", "linux", "amd64")
	if err != nil || !reflect.DeepEqual(got.Refs, []string{"oci://ghcr.io/starsrc/uv:0.6.12"}) || got.Compat.Arch != "amd64" {
		t.Fatalf("GetLayer = %+v, err=%v", got, err)
	}

	built, err := c.BuildLayers(t.Context(), api.BuildLayersRequest{
		Envfile: "TOOL AS local://demo:v1\n",
		Target:  "local://demo:v1",
	}, bytes.NewReader([]byte("fake-tar")))
	if err != nil || len(built) != 1 || built[0].Name != "demo" {
		t.Fatalf("BuildLayers = (%+v, %v)", built, err)
	}

	_, err = c.MergeVolume(t.Context(), "vol-1", api.MergeRequest{TargetBranch: "main", SourceRef: "feat/a"})
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict || apiErr.Code != api.CodeConflict || len(apiErr.Conflicts) != 1 {
		t.Fatalf("expected structured APIError with conflicts, got %v", err)
	}
}

func TestClientSandboxes(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get(api.HeaderIdempotencyKey); got != "idem-1" {
			t.Errorf("Idempotency-Key = %q, want idem-1", got)
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(api.SandboxInfo{ID: "sb-1", EnvName: "dev", EnvVersion: "v1", State: "running"})
	})
	mux.HandleFunc("GET /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("env") != "dev" || q.Get("metadata.team") != "core" || len(q["state"]) != 2 {
			t.Errorf("unexpected list query: %v", q)
		}
		_ = json.NewEncoder(w).Encode([]api.SandboxInfo{{ID: "sb-1", State: "running"}})
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.SandboxInfo{ID: r.PathValue("id"), State: "running"})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/timeout", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.SandboxInfo{ID: r.PathValue("id"), State: "running"})
	})
	mux.HandleFunc("PUT /v1/sandboxes/{id}/network", func(w http.ResponseWriter, r *http.Request) {
		var req api.UpdateSandboxNetworkRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AllowInternetAccess == nil {
			t.Errorf("invalid network request: %+v err=%v", req, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(api.SandboxInfo{
			ID:     r.PathValue("id"),
			State:  "running",
			HostIP: "10.11.0.1",
			Network: api.SandboxNetworkPolicy{
				AllowInternetAccess: *req.AllowInternetAccess,
				AllowOut:            req.AllowOut,
				DenyOut:             req.DenyOut,
			},
		})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/exec", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.ExecSandboxResponse{ExitCode: 0, Stdout: "ok\n", DurationMs: 5})
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("start") != "100" || r.URL.Query().Get("end") != "200" {
			t.Errorf("unexpected metrics query: %v", r.URL.Query())
		}
		_ = json.NewEncoder(w).Encode([]api.SandboxMetricPoint{{TimestampUnix: 150, CPUCount: 2}})
	})
	mux.HandleFunc("GET /v1/sandboxes/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ids") != "sb-1,sb-2" {
			t.Errorf("ids = %q", r.URL.Query().Get("ids"))
		}
		_ = json.NewEncoder(w).Encode(map[string]api.SandboxMetricPoint{"sb-1": {TimestampUnix: 150, CPUCount: 2}})
	})
	mux.HandleFunc("DELETE /v1/sandboxes/{id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := t.Context()

	sb, err := c.CreateSandbox(ctx, api.CreateSandboxRequest{EnvName: "dev", EnvVersion: "v1"}, "idem-1")
	if err != nil || sb.ID != "sb-1" {
		t.Fatalf("CreateSandbox = %+v, err=%v", sb, err)
	}
	if list, err := c.ListSandboxes(ctx, client.ListSandboxesOptions{States: []string{"starting", "running"}, Env: "dev", Metadata: map[string]string{"team": "core"}}); err != nil || len(list) != 1 {
		t.Fatalf("ListSandboxes = %+v, err=%v", list, err)
	}
	if got, err := c.GetSandbox(ctx, "sb-1"); err != nil || got.ID != "sb-1" {
		t.Fatalf("GetSandbox = %+v, err=%v", got, err)
	}
	if got, err := c.SetSandboxTimeout(ctx, "sb-1", 600); err != nil || got.ID != "sb-1" {
		t.Fatalf("SetSandboxTimeout = %+v, err=%v", got, err)
	}
	allow := false
	if got, err := c.UpdateSandboxNetwork(ctx, "sb-1", api.UpdateSandboxNetworkRequest{
		AllowInternetAccess: &allow,
		AllowOut:            []string{"api.github.com:443:tcp"},
	}); err != nil || got.Network.AllowInternetAccess || !reflect.DeepEqual(got.Network.AllowOut, []string{"api.github.com:443:tcp"}) || got.HostIP != "10.11.0.1" {
		t.Fatalf("UpdateSandboxNetwork = %+v, err=%v", got, err)
	}
	if res, err := c.ExecSandbox(ctx, "sb-1", api.ExecSandboxRequest{Cmd: "echo ok"}); err != nil || res.Stdout != "ok\n" {
		t.Fatalf("ExecSandbox = %+v, err=%v", res, err)
	}
	if pts, err := c.SandboxMetrics(ctx, "sb-1", 100, 200); err != nil || len(pts) != 1 || pts[0].TimestampUnix != 150 {
		t.Fatalf("SandboxMetrics = %+v, err=%v", pts, err)
	}
	if batch, err := c.BatchSandboxMetrics(ctx, []string{"sb-1", "sb-2"}); err != nil || batch["sb-1"].CPUCount != 2 {
		t.Fatalf("BatchSandboxMetrics = %+v, err=%v", batch, err)
	}
	if err := c.DeleteSandbox(ctx, "sb-1"); err != nil {
		t.Fatalf("DeleteSandbox: %v", err)
	}
}
