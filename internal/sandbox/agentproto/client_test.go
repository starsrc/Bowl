package agentproto_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

type vsockUDSListener struct {
	net.Listener
}

func (l *vsockUDSListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	br := bufio.NewReader(conn)
	line, err := br.ReadString('\n')
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	want := fmt.Sprintf("CONNECT %d\n", agentproto.VsockControlPort)
	if line != want {
		_, _ = fmt.Fprintf(conn, "ERR unexpected %q\n", line)
		_ = conn.Close()
		return nil, fmt.Errorf("unexpected handshake %q", line)
	}
	if _, err := fmt.Fprint(conn, "OK 1073741824\n"); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func TestClientVsockUDS(t *testing.T) {
	udsPath := filepath.Join(t.TempDir(), "v.sock")
	rawLn, err := net.Listen("unix", udsPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	ln := &vsockUDSListener{Listener: rawLn}

	var gotInit agentproto.InitRequest
	var gotShutdown bool

	mux := http.NewServeMux()
	mux.HandleFunc("POST /init", func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&gotInit); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /exec", func(w http.ResponseWriter, r *http.Request) {
		var req agentproto.ExecRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(agentproto.ExecResponse{
			ExitCode:   0,
			Stdout:     "ran:" + req.Cmd,
			Stderr:     "",
			DurationMs: 12,
		})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(agentproto.GuestMetrics{
			CPUCount:      2,
			CPUUsedPct:    25.5,
			MemUsed:       1024,
			MemTotal:      4096,
			MemCache:      512,
			DiskUsed:      2048,
			DiskTotal:     8192,
			GuestOOMKills: 1,
		})
	})
	mux.HandleFunc("POST /shutdown", func(w http.ResponseWriter, r *http.Request) {
		gotShutdown = true
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	client := agentproto.NewClient(udsPath)
	defer client.Close()

	ctx := context.Background()

	initReq := agentproto.InitRequest{
		SandboxID:    "sb-1",
		UnixTimeNano: 1700000000000000000,
		Env:          map[string]string{"A": "1"},
		Workdir:      "/work",
		User:         "root",
		Network: &agentproto.GuestNetConfig{
			IP:         "169.254.0.21/30",
			Gateway:    "169.254.0.22",
			DNSServers: []string{"169.254.0.22"},
		},
	}
	if err := client.Init(ctx, initReq); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if gotInit.SandboxID != "sb-1" || gotInit.Workdir != "/work" ||
		gotInit.Network == nil || gotInit.Network.IP != "169.254.0.21/30" ||
		gotInit.Network.Gateway != "169.254.0.22" ||
		len(gotInit.Network.DNSServers) != 1 || gotInit.Network.DNSServers[0] != "169.254.0.22" {
		t.Fatalf("unexpected init payload: %+v", gotInit)
	}

	execResp, err := client.Exec(ctx, agentproto.ExecRequest{Cmd: "echo hi"})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if execResp.ExitCode != 0 || execResp.Stdout != "ran:echo hi" || execResp.DurationMs != 12 {
		t.Fatalf("unexpected exec response: %+v", execResp)
	}

	metrics, err := client.Metrics(ctx)
	if err != nil {
		t.Fatalf("Metrics: %v", err)
	}
	if metrics.CPUCount != 2 || metrics.MemUsed != 1024 || metrics.GuestOOMKills != 1 {
		t.Fatalf("unexpected metrics: %+v", metrics)
	}

	if err := client.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if !gotShutdown {
		t.Fatal("shutdown endpoint was not called")
	}
}
