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

	"golang.org/x/net/websocket"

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
		var req api.CreateSandboxRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TTL != "1h" || req.IdleTimeout == nil || *req.IdleTimeout != "10m" {
			t.Errorf("unexpected create request: %+v err=%v", req, err)
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(api.SandboxInfo{ID: "sb-1", EnvName: "dev", EnvVersion: "v1", State: "running", TTL: "1h0m0s", IdleTimeout: "10m0s"})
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
	mux.HandleFunc("POST /v1/sandboxes/{id}/ssh-keys", func(w http.ResponseWriter, r *http.Request) {
		var req api.AddSandboxSSHKeyRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.PublicKey == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(api.SandboxSSHKeyInfo{ID: "k-1", Fingerprint: "SHA256:abc", PublicKey: req.PublicKey})
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/ssh-keys", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]api.SandboxSSHKeyInfo{{ID: "k-1", Fingerprint: "SHA256:abc", PublicKey: "ssh-ed25519 AAAA"}})
	})
	mux.HandleFunc("DELETE /v1/sandboxes/{id}/ssh-keys/{key_id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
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
	mux.HandleFunc("POST /v1/sandboxes/{id}/pause", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "sb-busy" {
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(api.ErrorResponse{Error: api.ErrorBody{Code: api.CodeTransitioning, Message: "transitioning"}})
			return
		}
		_ = json.NewEncoder(w).Encode(api.SandboxInfo{ID: r.PathValue("id"), State: "paused"})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/resume", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.SandboxInfo{ID: r.PathValue("id"), State: "running"})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/snapshot", func(w http.ResponseWriter, r *http.Request) {
		var req api.SnapshotSandboxRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(api.EnvVersionInfo{EnvName: req.EnvName, Version: req.EnvVersion})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/rollback", func(w http.ResponseWriter, r *http.Request) {
		var req api.RollbackSandboxRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = json.NewEncoder(w).Encode(api.SandboxInfo{ID: r.PathValue("id"), EnvName: req.EnvName, EnvVersion: req.EnvVersion, State: "running"})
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

	idle := "10m"
	sb, err := c.CreateSandbox(ctx, api.CreateSandboxRequest{
		EnvName:     "dev",
		EnvVersion:  "v1",
		TTL:         "1h",
		IdleTimeout: &idle,
		Lifecycle:   &api.SandboxLifecyclePolicy{OnTimeout: "pause", AutoResume: true},
	}, "idem-1")
	if err != nil || sb.ID != "sb-1" {
		t.Fatalf("CreateSandbox = %+v, err=%v", sb, err)
	}
	if list, err := c.ListSandboxes(ctx, client.ListSandboxesOptions{States: []string{"starting", "running"}, Env: "dev", Metadata: map[string]string{"team": "core"}}); err != nil || len(list) != 1 {
		t.Fatalf("ListSandboxes = %+v, err=%v", list, err)
	}
	if got, err := c.GetSandbox(ctx, "sb-1"); err != nil || got.ID != "sb-1" {
		t.Fatalf("GetSandbox = %+v, err=%v", got, err)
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
	if key, err := c.AddSandboxSSHKey(ctx, "sb-1", "ssh-ed25519 AAAA"); err != nil || key.ID != "k-1" {
		t.Fatalf("AddSandboxSSHKey = %+v, err=%v", key, err)
	}
	if keys, err := c.ListSandboxSSHKeys(ctx, "sb-1"); err != nil || len(keys) != 1 || keys[0].ID != "k-1" {
		t.Fatalf("ListSandboxSSHKeys = %+v, err=%v", keys, err)
	}
	if err := c.DeleteSandboxSSHKey(ctx, "sb-1", "k-1"); err != nil {
		t.Fatalf("DeleteSandboxSSHKey: %v", err)
	}
	if pts, err := c.SandboxMetrics(ctx, "sb-1", 100, 200); err != nil || len(pts) != 1 || pts[0].TimestampUnix != 150 {
		t.Fatalf("SandboxMetrics = %+v, err=%v", pts, err)
	}
	if batch, err := c.BatchSandboxMetrics(ctx, []string{"sb-1", "sb-2"}); err != nil || batch["sb-1"].CPUCount != 2 {
		t.Fatalf("BatchSandboxMetrics = %+v, err=%v", batch, err)
	}
	if paused, err := c.PauseSandbox(ctx, "sb-1"); err != nil || paused.State != "paused" {
		t.Fatalf("PauseSandbox = %+v, err=%v", paused, err)
	}
	if _, err := c.PauseSandbox(ctx, "sb-busy"); err == nil {
		t.Fatalf("expected 503 error for transitioning sandbox")
	} else if apiErr, ok := errors.AsType[*client.APIError](err); !ok || apiErr.StatusCode != http.StatusServiceUnavailable || apiErr.RetryAfter != 2 {
		t.Fatalf("unexpected transitioning error: %v", err)
	}
	if resumed, err := c.ResumeSandbox(ctx, "sb-1"); err != nil || resumed.State != "running" {
		t.Fatalf("ResumeSandbox = %+v, err=%v", resumed, err)
	}
	if snap, err := c.SnapshotSandbox(ctx, "sb-1", api.SnapshotSandboxRequest{EnvName: "dev", EnvVersion: "v2"}); err != nil || snap.EnvName != "dev" || snap.Version != "v2" {
		t.Fatalf("SnapshotSandbox = %+v, err=%v", snap, err)
	}
	if rolled, err := c.RollbackSandbox(ctx, "sb-1", api.RollbackSandboxRequest{EnvName: "dev", EnvVersion: "v1"}); err != nil || rolled.ID != "sb-1" || rolled.EnvVersion != "v1" {
		t.Fatalf("RollbackSandbox = %+v, err=%v", rolled, err)
	}
	if err := c.DeleteSandbox(ctx, "sb-1"); err != nil {
		t.Fatalf("DeleteSandbox: %v", err)
	}
}

func TestSandboxCommandsAndPTYClient(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes/{id}/commands", func(w http.ResponseWriter, r *http.Request) {
		var req api.StartCommandRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Background {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(api.ProcessInfo{PID: 10, Cmd: req.Cmd, Running: true})
			return
		}
		code := 0
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w)
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventStart, PID: 11})
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventStdout, Data: "live\n"})
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventExit, PID: 11, ExitCode: &code})
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/commands", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]api.ProcessInfo{{PID: 10, Cmd: "sleep 5", Running: true}})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/commands/{pid}/attach", func(w http.ResponseWriter, _ *http.Request) {
		code := 0
		enc := json.NewEncoder(w)
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventStdout, Data: "bg\n"})
		_ = enc.Encode(api.CommandEvent{Type: api.CommandEventExit, PID: 10, ExitCode: &code})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/commands/{pid}/stdin", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/commands/{pid}/kill", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/pty", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(api.ProcessInfo{PID: 20, Cmd: "/bin/sh", Running: true})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/pty/{pid}/resize", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.Handle("GET /v1/sandboxes/{id}/pty/{pid}/ws", websocket.Server{
		Handshake: func(*websocket.Config, *http.Request) error { return nil },
		Handler: func(ws *websocket.Conn) {
			defer ws.Close()
			buf := make([]byte, 32)
			n, _ := ws.Read(buf)
			ws.PayloadType = websocket.BinaryFrame
			_, _ = ws.Write(append([]byte("ws:"), buf[:n]...))
		},
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := t.Context()

	proc, err := c.StartCommand(ctx, "sb-1", api.StartCommandRequest{Cmd: "sleep 5"})
	if err != nil || proc.PID != 10 {
		t.Fatalf("StartCommand = %+v err=%v", proc, err)
	}
	var out string
	if err := c.StreamCommand(ctx, "sb-1", api.StartCommandRequest{Cmd: "echo live"}, func(ev api.CommandEvent) error {
		out += ev.Data
		return nil
	}); err != nil || out != "live\n" {
		t.Fatalf("StreamCommand out=%q err=%v", out, err)
	}
	if list, err := c.ListCommands(ctx, "sb-1"); err != nil || len(list) != 1 || list[0].PID != 10 {
		t.Fatalf("ListCommands = %+v err=%v", list, err)
	}
	var bgOut string
	if err := c.AttachCommand(ctx, "sb-1", 10, func(ev api.CommandEvent) error {
		bgOut += ev.Data
		return nil
	}); err != nil || bgOut != "bg\n" {
		t.Fatalf("AttachCommand out=%q err=%v", bgOut, err)
	}
	if err := c.SendCommandStdin(ctx, "sb-1", 10, api.CommandStdinRequest{Data: "hi\n", EOF: true}); err != nil {
		t.Fatalf("SendCommandStdin: %v", err)
	}
	if err := c.KillCommand(ctx, "sb-1", 10, "SIGKILL"); err != nil {
		t.Fatalf("KillCommand: %v", err)
	}
	ptyProc, err := c.CreatePTY(ctx, "sb-1", api.CreatePTYRequest{Cols: 80, Rows: 24})
	if err != nil || ptyProc.PID != 20 {
		t.Fatalf("CreatePTY = %+v err=%v", ptyProc, err)
	}
	if err := c.ResizePTY(ctx, "sb-1", 20, 120, 40); err != nil {
		t.Fatalf("ResizePTY: %v", err)
	}
	ws, err := c.DialPTY(ctx, "sb-1", 20)
	if err != nil {
		t.Fatalf("DialPTY: %v", err)
	}
	defer ws.Close()
	if _, err := io.WriteString(ws, "tty"); err != nil {
		t.Fatalf("write ws: %v", err)
	}
	got, err := io.ReadAll(ws)
	if err != nil || string(got) != "ws:tty" {
		t.Fatalf("read ws = %q err=%v", string(got), err)
	}
}
