package client_test

import (
	"encoding/json"
	"errors"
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
		_ = json.NewEncoder(w).Encode(api.LayerInfo{Refs: []string{r.URL.Query().Get("ref")}})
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

	got, err := c.GetLayer(t.Context(), "oci://ghcr.io/starsrc/uv:0.6.12")
	if err != nil || !reflect.DeepEqual(got.Refs, []string{"oci://ghcr.io/starsrc/uv:0.6.12"}) {
		t.Fatalf("GetLayer = %+v, err=%v", got, err)
	}

	_, err = c.MergeVolume(t.Context(), "vol-1", api.MergeRequest{TargetBranch: "main", SourceRef: "feat/a"})
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict || apiErr.Code != api.CodeConflict || len(apiErr.Conflicts) != 1 {
		t.Fatalf("expected structured APIError with conflicts, got %v", err)
	}
}
