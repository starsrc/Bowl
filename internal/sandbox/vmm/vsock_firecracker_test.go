package vmm_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
)

func shortVsockDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-vs-*")
	if err != nil {
		t.Fatalf("os.MkdirTemp() err = %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func startFakeVsockServer(t *testing.T, srv *agentproto.Server, wantPort uint32) string {
	t.Helper()
	sockPath := filepath.Join(shortVsockDir(t), "vsock.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Listen(%q) err = %v", sockPath, err)
	}

	srvCtx, srvCancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				line, err := agentproto.ReadLineExact(conn, 128)
				if err != nil {
					_ = conn.Close()
					return
				}
				if line != fmt.Sprintf("CONNECT %d\n", wantPort) {
					_, _ = io.WriteString(conn, "ERR bad port\n")
					_ = conn.Close()
					return
				}
				_, _ = io.WriteString(conn, "OK 1073741824\n")
				_ = srv.ServeConn(srvCtx, conn)
			})
		}
	})

	t.Cleanup(func() {
		srvCancel()
		_ = ln.Close()
		_ = srv.Close()
		wg.Wait()
	})
	return sockPath
}

func TestDialFirecrackerVsockHandshake(t *testing.T) {
	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		HealthFunc: func(ctx context.Context, req agentproto.HealthRequest) (agentproto.HealthResponse, error) {
			return agentproto.HealthResponse{Ready: true, Version: "vsock-ok"}, nil
		},
		ExecFunc: func(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			return agentproto.ExecResponse{ExitCode: 0, Stdout: []byte(req.Command)}, nil
		},
	})
	sockPath := startFakeVsockServer(t, srv, agentproto.DefaultPort)

	cli := agentproto.NewClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return vmm.DialFirecrackerVsock(ctx, sockPath, agentproto.DefaultPort)
	})
	t.Cleanup(func() { _ = cli.Close() })

	t.Run("WaitReady", func(t *testing.T) {
		waitCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		got, err := cli.WaitReady(waitCtx, 5*time.Millisecond)
		if err != nil {
			t.Fatalf("WaitReady() err = %v", err)
		}
		want := agentproto.HealthResponse{Ready: true, Version: "vsock-ok"}
		if got != want {
			t.Errorf("WaitReady() = %+v, want %+v", got, want)
		}
	})

	t.Run("ConcurrentExec", func(t *testing.T) {
		var callsWG sync.WaitGroup
		for i := range 8 {
			callsWG.Go(func() {
				want := fmt.Sprintf("cmd-%d", i)
				resp, err := cli.Exec(t.Context(), agentproto.ExecRequest{Command: want})
				if err != nil {
					t.Errorf("Exec(%q) err = %v", want, err)
					return
				}
				if string(resp.Stdout) != want {
					t.Errorf("Exec(%q).Stdout = %q, want %q", want, resp.Stdout, want)
				}
			})
		}
		callsWG.Wait()
	})

	t.Run("BadPort", func(t *testing.T) {
		badCli := agentproto.NewClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
			return vmm.DialFirecrackerVsock(ctx, sockPath, agentproto.DefaultPort+1)
		})
		t.Cleanup(func() { _ = badCli.Close() })

		if _, err := badCli.Health(t.Context()); !errors.Is(err, vmm.ErrHandshakeFailed) {
			t.Errorf("Health(bad port) err = %v, want %v", err, vmm.ErrHandshakeFailed)
		}
	})

	t.Run("ValidationErrors", func(t *testing.T) {
		if _, err := vmm.DialFirecrackerVsock(nil, sockPath, agentproto.DefaultPort); !errors.Is(err, vmm.ErrNilContext) {
			t.Errorf("DialFirecrackerVsock(nil ctx) err = %v, want %v", err, vmm.ErrNilContext)
		}
		if _, err := vmm.DialFirecrackerVsock(t.Context(), "", agentproto.DefaultPort); !errors.Is(err, vmm.ErrInvalidConfig) {
			t.Errorf("DialFirecrackerVsock(empty path) err = %v, want %v", err, vmm.ErrInvalidConfig)
		}
	})
}
