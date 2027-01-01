package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func TestAgentHTTPHandlers(t *testing.T) {
	dir := t.TempDir()
	workDir := filepath.Join(dir, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("mkdir work: %v", err)
	}
	statPath := filepath.Join(dir, "stat")
	memPath := filepath.Join(dir, "meminfo")
	cgDir := filepath.Join(dir, "workload")
	if err := os.MkdirAll(cgDir, 0o755); err != nil {
		t.Fatalf("mkdir cgroup: %v", err)
	}
	if err := os.WriteFile(statPath, []byte("cpu  100 0 100 800 0 0 0 0 0 0\n"), 0o644); err != nil {
		t.Fatalf("write stat: %v", err)
	}
	memData := "MemTotal:       1000 kB\nMemAvailable:    400 kB\nBuffers:          50 kB\nCached:          150 kB\n"
	if err := os.WriteFile(memPath, []byte(memData), 0o644); err != nil {
		t.Fatalf("write meminfo: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cgDir, "memory.events"), []byte("low 0\noom_kill 3\n"), 0o644); err != nil {
		t.Fatalf("write memory.events: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cgDir, "cgroup.procs"), []byte(""), 0o644); err != nil {
		t.Fatalf("write cgroup.procs: %v", err)
	}

	var setClockArg int64
	var gotNet *agentproto.GuestNetConfig
	resolvPath := filepath.Join(dir, "resolv.conf")
	ag := newAgent()
	ag.procStatPath = statPath
	ag.procMeminfoPath = memPath
	ag.cgroupWorkload = cgDir
	ag.resolvConfPath = resolvPath
	ag.setClock = func(ns int64) error {
		setClockArg = ns
		return nil
	}
	ag.configureNet = func(cfg *agentproto.GuestNetConfig) error {
		gotNet = cfg
		return nil
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: ag.handler()}
	srvDone := make(chan error, 1)
	go func() {
		<-ag.shutdownCh
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()
	go func() { srvDone <- srv.Serve(ln) }()
	baseURL := "http://" + ln.Addr().String()

	initBody, _ := json.Marshal(agentproto.InitRequest{
		SandboxID:    "sb-test",
		UnixTimeNano: 1700000000000000000,
		Env:          map[string]string{"BASE": "from-init", "OVR": "old"},
		Workdir:      workDir,
		Network: &agentproto.GuestNetConfig{
			IP:         "169.254.0.21/30",
			Gateway:    "169.254.0.22",
			DNSServers: []string{"169.254.0.22"},
		},
	})
	resp, err := http.Post(baseURL+"/init", "application/json", bytes.NewReader(initBody))
	if err != nil {
		t.Fatalf("POST /init: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || setClockArg != 1700000000000000000 ||
		gotNet == nil || gotNet.IP != "169.254.0.21/30" || gotNet.Gateway != "169.254.0.22" {
		t.Fatalf("init failed: status=%d clock=%d net=%+v", resp.StatusCode, setClockArg, gotNet)
	}
	resolvRaw, err := os.ReadFile(resolvPath)
	if err != nil || string(resolvRaw) != "nameserver 169.254.0.22\n" {
		t.Fatalf("unexpected resolv.conf: raw=%q err=%v", string(resolvRaw), err)
	}

	execBody, _ := json.Marshal(agentproto.ExecRequest{
		Cmd: "printf '%s|%s|%s' \"$BASE\" \"$OVR\" \"$(pwd -P)\"; echo err >&2",
		Env: map[string]string{"OVR": "new"},
	})
	resp, err = http.Post(baseURL+"/exec", "application/json", bytes.NewReader(execBody))
	if err != nil {
		t.Fatalf("POST /exec cmd: %v", err)
	}
	var execResp agentproto.ExecResponse
	if err := json.NewDecoder(resp.Body).Decode(&execResp); err != nil {
		t.Fatalf("decode exec: %v", err)
	}
	resp.Body.Close()
	realWorkDir, _ := filepath.EvalSymlinks(workDir)
	if execResp.ExitCode != 0 || execResp.Stdout != "from-init|new|"+realWorkDir || strings.TrimSpace(execResp.Stderr) != "err" {
		t.Fatalf("unexpected cmd exec: %+v", execResp)
	}

	timeoutBody, _ := json.Marshal(agentproto.ExecRequest{
		Args:       []string{"/bin/sh", "-c", "sleep 10"},
		TimeoutSec: 1,
	})
	resp, err = http.Post(baseURL+"/exec", "application/json", bytes.NewReader(timeoutBody))
	if err != nil {
		t.Fatalf("POST /exec timeout: %v", err)
	}
	var timeoutResp agentproto.ExecResponse
	if err := json.NewDecoder(resp.Body).Decode(&timeoutResp); err != nil {
		t.Fatalf("decode timeout exec: %v", err)
	}
	resp.Body.Close()
	if timeoutResp.ExitCode != 137 {
		t.Fatalf("expected SIGKILL exit code 137, got %+v", timeoutResp)
	}

	resp, err = http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics #1: %v", err)
	}
	resp.Body.Close()

	if err := os.WriteFile(statPath, []byte("cpu  150 0 100 850 0 0 0 0 0 0\n"), 0o644); err != nil {
		t.Fatalf("update stat: %v", err)
	}
	resp, err = http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics #2: %v", err)
	}
	var m agentproto.GuestMetrics
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		t.Fatalf("decode metrics: %v", err)
	}
	resp.Body.Close()
	if m.CPUCount <= 0 || m.CPUUsedPct != 50 || m.MemTotal != 1000*1024 || m.MemUsed != 600*1024 || m.MemCache != 200*1024 || m.DiskTotal <= 0 || m.GuestOOMKills != 3 {
		t.Fatalf("unexpected metrics: %+v", m)
	}

	resp, err = http.Post(baseURL+"/shutdown", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /shutdown: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("shutdown status=%d", resp.StatusCode)
	}
	select {
	case err := <-srvDone:
		if err != http.ErrServerClosed {
			t.Fatalf("expected ErrServerClosed, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down")
	}
}

func TestAgentBuildModeHooks(t *testing.T) {
	dir := t.TempDir()
	var gotResolv string
	shutdownCalled := false

	ag := newAgent()
	ag.cgroupWorkload = dir
	ag.resolvConfPath = filepath.Join(dir, "unused-resolv.conf")
	ag.configureNet = func(*agentproto.GuestNetConfig) error { return nil }
	ag.writeResolvConf = func(content string) error {
		gotResolv = content
		return nil
	}
	ag.onShutdown = func() error {
		shutdownCalled = true
		return nil
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: ag.handler()}
	go func() {
		<-ag.shutdownCh
		_ = srv.Shutdown(context.Background())
	}()
	go srv.Serve(ln)
	baseURL := "http://" + ln.Addr().String()

	initBody, _ := json.Marshal(agentproto.InitRequest{
		Network: &agentproto.GuestNetConfig{
			IP:         "169.254.0.21/30",
			Gateway:    "169.254.0.22",
			DNSServers: []string{"169.254.0.22"},
		},
	})
	resp, err := http.Post(baseURL+"/init", "application/json", bytes.NewReader(initBody))
	if err != nil {
		t.Fatalf("POST /init: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || gotResolv != "nameserver 169.254.0.22\n" {
		t.Fatalf("init build resolv hook: status=%d got=%q", resp.StatusCode, gotResolv)
	}
	if _, err := os.Stat(ag.resolvConfPath); !os.IsNotExist(err) {
		t.Fatalf("expected default resolvConfPath untouched, err=%v", err)
	}

	resp, err = http.Post(baseURL+"/shutdown", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /shutdown: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !shutdownCalled {
		t.Fatalf("shutdown hook: status=%d called=%v", resp.StatusCode, shutdownCalled)
	}
}
