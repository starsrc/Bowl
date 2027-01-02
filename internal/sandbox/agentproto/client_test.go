package agentproto_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

func TestClientCommandsAndPTY(t *testing.T) {
	udsPath := filepath.Join(t.TempDir(), "v.sock")
	rawLn, err := net.Listen("unix", udsPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	ln := &vsockUDSListener{Listener: rawLn}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /commands", func(w http.ResponseWriter, r *http.Request) {
		var req agentproto.CommandRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Background {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(agentproto.ProcessInfo{PID: 42, Cmd: req.Cmd, Running: true})
			return
		}
		code := 0
		enc := json.NewEncoder(w)
		_ = enc.Encode(agentproto.CommandEvent{Type: agentproto.EventStart, PID: 41})
		_ = enc.Encode(agentproto.CommandEvent{Type: agentproto.EventStdout, Data: "hi\n"})
		_ = enc.Encode(agentproto.CommandEvent{Type: agentproto.EventExit, PID: 41, ExitCode: &code})
	})
	mux.HandleFunc("GET /commands", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]agentproto.ProcessInfo{{PID: 42, Cmd: "sleep 10", Running: true}})
	})
	mux.HandleFunc("POST /commands/{pid}/attach", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("pid") == "999" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		code := 0
		enc := json.NewEncoder(w)
		_ = enc.Encode(agentproto.CommandEvent{Type: agentproto.EventStdout, Data: "attached\n"})
		_ = enc.Encode(agentproto.CommandEvent{Type: agentproto.EventExit, PID: 42, ExitCode: &code})
	})
	mux.HandleFunc("POST /commands/{pid}/stdin", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /commands/{pid}/kill", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /pty", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(agentproto.ProcessInfo{PID: 55, Cmd: "/bin/sh", Running: true})
	})
	mux.HandleFunc("GET /pty/{pid}/stream", func(w http.ResponseWriter, _ *http.Request) {
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: bowl-pty\r\n\r\n")
		_ = rw.Flush()
		buf := make([]byte, 16)
		n, _ := rw.Read(buf)
		_, _ = conn.Write(append([]byte("echo:"), buf[:n]...))
	})
	mux.HandleFunc("POST /pty/{pid}/resize", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	c := agentproto.NewClient(udsPath)
	defer c.Close()
	ctx := t.Context()

	proc, err := c.StartCommand(ctx, agentproto.CommandRequest{Cmd: "sleep 10"})
	if err != nil || proc.PID != 42 || !proc.Running {
		t.Fatalf("StartCommand = %+v err=%v", proc, err)
	}
	var events []agentproto.CommandEvent
	if err := c.StreamCommand(ctx, agentproto.CommandRequest{Cmd: "echo hi"}, func(ev agentproto.CommandEvent) error {
		events = append(events, ev)
		return nil
	}); err != nil || len(events) != 3 || events[1].Data != "hi\n" {
		t.Fatalf("StreamCommand events=%+v err=%v", events, err)
	}
	if list, err := c.ListCommands(ctx); err != nil || len(list) != 1 || list[0].PID != 42 {
		t.Fatalf("ListCommands = %+v err=%v", list, err)
	}
	var attached string
	if err := c.AttachCommand(ctx, 42, func(ev agentproto.CommandEvent) error {
		attached += ev.Data
		return nil
	}); err != nil || attached != "attached\n" {
		t.Fatalf("AttachCommand = %q err=%v", attached, err)
	}
	if err := c.AttachCommand(ctx, 999, func(agentproto.CommandEvent) error { return nil }); !errors.Is(err, agentproto.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if err := c.SendStdin(ctx, 42, agentproto.StdinRequest{Data: "x", EOF: true}); err != nil {
		t.Fatalf("SendStdin: %v", err)
	}
	if err := c.KillCommand(ctx, 42, agentproto.KillRequest{Signal: "SIGTERM"}); err != nil {
		t.Fatalf("KillCommand: %v", err)
	}
	ptyProc, err := c.CreatePTY(ctx, agentproto.PTYRequest{Cols: 80, Rows: 24})
	if err != nil || ptyProc.PID != 55 {
		t.Fatalf("CreatePTY = %+v err=%v", ptyProc, err)
	}
	if err := c.ResizePTY(ctx, 55, agentproto.PTYResizeRequest{Cols: 100, Rows: 30}); err != nil {
		t.Fatalf("ResizePTY: %v", err)
	}
	conn, err := c.AttachPTY(ctx, 55)
	if err != nil {
		t.Fatalf("AttachPTY: %v", err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatalf("write pty: %v", err)
	}
	got, err := io.ReadAll(conn)
	if err != nil || string(got) != "echo:ping" {
		t.Fatalf("read pty = %q err=%v", string(got), err)
	}
}
