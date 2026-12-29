package agentproto_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func newPipeClient(t *testing.T, srv *agentproto.Server) *agentproto.Client {
	t.Helper()
	srvCtx, srvCancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	cli := agentproto.NewClient(func(context.Context) (io.ReadWriteCloser, error) {
		clientConn, serverConn := net.Pipe()
		wg.Go(func() {
			_ = srv.ServeConn(srvCtx, serverConn)
		})
		return clientConn, nil
	})
	t.Cleanup(func() {
		_ = cli.Close()
		srvCancel()
		_ = srv.Close()
		wg.Wait()
	})
	return cli
}

func TestFrameRoundTrip(t *testing.T) {
	t.Run("Payload", func(t *testing.T) {
		var buf bytes.Buffer
		payload := []byte(`{"method":"health"}`)
		if err := agentproto.WriteFrame(&buf, payload); err != nil {
			t.Fatalf("WriteFrame() err = %v", err)
		}
		got, err := agentproto.ReadFrame(&buf)
		if err != nil {
			t.Fatalf("ReadFrame() err = %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Errorf("ReadFrame() = %q, want %q", got, payload)
		}
	})

	t.Run("EmptyFrame", func(t *testing.T) {
		var buf bytes.Buffer
		if err := agentproto.WriteFrame(&buf, nil); err != nil {
			t.Fatalf("WriteFrame(nil) err = %v", err)
		}
		got, err := agentproto.ReadFrame(&buf)
		if err != nil {
			t.Fatalf("ReadFrame() err = %v", err)
		}
		if got == nil || len(got) != 0 {
			t.Errorf("ReadFrame(empty) = %#v, want empty non-nil slice", got)
		}
	})
}

func TestFrameTooLarge(t *testing.T) {
	t.Run("ReadFrame", func(t *testing.T) {
		var buf bytes.Buffer
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], uint32(agentproto.MaxFrameSize+1))
		buf.Write(hdr[:])
		if _, err := agentproto.ReadFrame(&buf); !errors.Is(err, agentproto.ErrFrameTooLarge) {
			t.Errorf("ReadFrame(oversized) err = %v, want %v", err, agentproto.ErrFrameTooLarge)
		}
	})

	t.Run("ReadFrameHighBit", func(t *testing.T) {
		var buf bytes.Buffer
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], 0x80000001)
		buf.Write(hdr[:])
		if _, err := agentproto.ReadFrame(&buf); !errors.Is(err, agentproto.ErrFrameTooLarge) {
			t.Errorf("ReadFrame(0x80000001) err = %v, want %v", err, agentproto.ErrFrameTooLarge)
		}
	})

	t.Run("WriteFrame", func(t *testing.T) {
		var buf bytes.Buffer
		oversized := make([]byte, agentproto.MaxFrameSize+1)
		if err := agentproto.WriteFrame(&buf, oversized); !errors.Is(err, agentproto.ErrFrameTooLarge) {
			t.Errorf("WriteFrame(oversized) err = %v, want %v", err, agentproto.ErrFrameTooLarge)
		}
	})
}

func TestServerAndClient(t *testing.T) {
	var (
		freezeCalls atomic.Int32
		thawCalls   atomic.Int32
		gotBootMu   sync.Mutex
		gotBoot     agentproto.BootstrapRequest
	)

	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		HealthFunc: func(ctx context.Context, req agentproto.HealthRequest) (agentproto.HealthResponse, error) {
			return agentproto.HealthResponse{Ready: true, Version: "test-1", PID: 42}, nil
		},
		BootstrapFunc: func(ctx context.Context, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
			gotBootMu.Lock()
			gotBoot = req
			gotBootMu.Unlock()
			return agentproto.BootstrapResponse{
				CACertPath:   agentproto.DefaultCACertPath,
				ExposedPorts: req.ExposedPorts,
			}, nil
		},
		ExecFunc: func(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			if req.Command == "fail" {
				return agentproto.ExecResponse{}, errors.New("boom")
			}
			return agentproto.ExecResponse{
				ExitCode: 7,
				Stdout:   append([]byte("out:"), req.Stdin...),
				Stderr:   []byte(strings.Join(req.Args, ",")),
			}, nil
		},
		FreezeFunc: func(ctx context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			freezeCalls.Add(1)
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
		ThawFunc: func(ctx context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			thawCalls.Add(1)
			return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
		},
	})

	cli := newPipeClient(t, srv)
	ctx := t.Context()

	t.Run("Health", func(t *testing.T) {
		got, err := cli.Health(ctx)
		if err != nil {
			t.Fatalf("Health() err = %v", err)
		}
		want := agentproto.HealthResponse{Ready: true, Version: "test-1", PID: 42}
		if got != want {
			t.Errorf("Health() = %+v, want %+v", got, want)
		}
	})

	t.Run("Bootstrap", func(t *testing.T) {
		wantPorts := []uint16{8080, 3000}
		wantEnv := []string{"FOO=bar", "HELLO=world"}
		got, err := cli.Bootstrap(ctx, agentproto.BootstrapRequest{
			CACertPEM:    []byte("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"),
			ExposedPorts: wantPorts,
			Env:          wantEnv,
		})
		if err != nil {
			t.Fatalf("Bootstrap() err = %v", err)
		}
		if got.CACertPath != agentproto.DefaultCACertPath {
			t.Errorf("Bootstrap().CACertPath = %q, want %q", got.CACertPath, agentproto.DefaultCACertPath)
		}
		if !slices.Equal(got.ExposedPorts, wantPorts) {
			t.Errorf("Bootstrap().ExposedPorts = %v, want %v", got.ExposedPorts, wantPorts)
		}
		gotBootMu.Lock()
		gotEnv := slices.Clone(gotBoot.Env)
		gotBootMu.Unlock()
		if !slices.Equal(gotEnv, wantEnv) {
			t.Errorf("Bootstrap handler req.Env = %v, want %v", gotEnv, wantEnv)
		}
	})

	t.Run("Exec", func(t *testing.T) {
		got, err := cli.Exec(ctx, agentproto.ExecRequest{
			Command: "echo",
			Args:    []string{"a", "b"},
			Stdin:   []byte("hello"),
		})
		if err != nil {
			t.Fatalf("Exec(echo) err = %v", err)
		}
		if got.ExitCode != 7 {
			t.Errorf("Exec(echo).ExitCode = %d, want 7", got.ExitCode)
		}
		if string(got.Stdout) != "out:hello" {
			t.Errorf("Exec(echo).Stdout = %q, want %q", got.Stdout, "out:hello")
		}
		if string(got.Stderr) != "a,b" {
			t.Errorf("Exec(echo).Stderr = %q, want %q", got.Stderr, "a,b")
		}
	})

	t.Run("ExecError", func(t *testing.T) {
		var rpcErr *agentproto.RPCError
		if _, err := cli.Exec(ctx, agentproto.ExecRequest{Command: "fail"}); !errors.As(err, &rpcErr) {
			t.Errorf("Exec(fail) err = %v, want *agentproto.RPCError", err)
		}
	})

	t.Run("FreezeDefaultMountPath", func(t *testing.T) {
		got, err := cli.FreezeWithTimeout(ctx, "", 0)
		if err != nil {
			t.Fatalf("FreezeWithTimeout(\"\", 0) err = %v", err)
		}
		want := agentproto.FreezeResponse{Frozen: true, MountPath: "/"}
		if got != want {
			t.Errorf("FreezeWithTimeout(\"\", 0) = %+v, want %+v", got, want)
		}
		if calls := freezeCalls.Load(); calls != 1 {
			t.Errorf("freezeCalls = %d, want 1", calls)
		}
	})

	t.Run("Thaw", func(t *testing.T) {
		got, err := cli.Thaw(ctx, "/mnt/data")
		if err != nil {
			t.Fatalf("Thaw(\"/mnt/data\") err = %v", err)
		}
		want := agentproto.ThawResponse{Thawed: true, MountPath: "/mnt/data"}
		if got != want {
			t.Errorf("Thaw(\"/mnt/data\") = %+v, want %+v", got, want)
		}
		if calls := thawCalls.Load(); calls != 1 {
			t.Errorf("thawCalls = %d, want 1", calls)
		}
	})

	t.Run("CloseAfterUse", func(t *testing.T) {
		if err := cli.Close(); err != nil {
			t.Fatalf("Close() err = %v", err)
		}
		if _, err := cli.Health(ctx); !errors.Is(err, agentproto.ErrClosed) {
			t.Errorf("Health() after Close err = %v, want %v", err, agentproto.ErrClosed)
		}
	})
}

func TestClientContextCancel(t *testing.T) {
	started := make(chan struct{})
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })

	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		ExecFunc: func(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			close(started)
			select {
			case <-block:
			case <-ctx.Done():
			}
			return agentproto.ExecResponse{}, ctx.Err()
		},
	})

	cli := newPipeClient(t, srv)

	callCtx, callCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer callCancel()

	_, err := cli.Exec(callCtx, agentproto.ExecRequest{Command: "sleep"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Exec(sleep) err = %v, want %v", err, context.DeadlineExceeded)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Errorf("ExecFunc did not start before test completed")
	}
}

func TestServerServeAndCloseConcurrent(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() err = %v", err)
	}
	addr := ln.Addr().String()

	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		HealthFunc: func(ctx context.Context, req agentproto.HealthRequest) (agentproto.HealthResponse, error) {
			return agentproto.HealthResponse{Ready: true, Version: "tcp-1"}, nil
		},
	})

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(t.Context(), ln)
	}()

	cli := agentproto.NewClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp4", addr)
	})
	t.Cleanup(func() { _ = cli.Close() })

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := cli.Health(t.Context()); err != nil {
				t.Errorf("concurrent Health() err = %v", err)
			}
		})
	}
	wg.Wait()

	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close() err = %v", err)
	}
	if err := <-serveDone; err != nil {
		t.Errorf("srv.Serve() err = %v, want nil on Close", err)
	}
}

func TestReadLineExact(t *testing.T) {
	t.Run("LeavesTrailingBytesUnread", func(t *testing.T) {
		r := bytes.NewBufferString("OK\npayload-after-line")
		got, err := agentproto.ReadLineExact(r, 64)
		if err != nil {
			t.Fatalf("ReadLineExact() err = %v", err)
		}
		if got != "OK\n" {
			t.Errorf("ReadLineExact() = %q, want %q", got, "OK\n")
		}
		rest, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("ReadAll(rest) err = %v", err)
		}
		if string(rest) != "payload-after-line" {
			t.Errorf("remaining stream = %q, want %q", rest, "payload-after-line")
		}
	})

	t.Run("ExactLimitWithNewline", func(t *testing.T) {
		r := strings.NewReader("OK\n")
		got, err := agentproto.ReadLineExact(r, 3)
		if err != nil {
			t.Fatalf("ReadLineExact() err = %v", err)
		}
		if got != "OK\n" {
			t.Errorf("ReadLineExact() = %q, want %q", got, "OK\n")
		}
	})

	t.Run("ExceedsLimit", func(t *testing.T) {
		r := strings.NewReader("OPEN 8080\n")
		if _, err := agentproto.ReadLineExact(r, 4); err == nil {
			t.Errorf("ReadLineExact(limit=4) err = nil, want error")
		}
	})

	t.Run("ZeroLimit", func(t *testing.T) {
		r := strings.NewReader("OK\n")
		if _, err := agentproto.ReadLineExact(r, 0); err == nil {
			t.Errorf("ReadLineExact(limit=0) err = nil, want error")
		}
	})

	t.Run("EOFWithoutNewline", func(t *testing.T) {
		r := strings.NewReader("OK")
		if _, err := agentproto.ReadLineExact(r, 64); !errors.Is(err, io.EOF) {
			t.Errorf("ReadLineExact(no newline) err = %v, want %v", err, io.EOF)
		}
	})
}

func TestParseIngressOpen(t *testing.T) {
	tests := []struct {
		name     string
		line     string
		wantPort uint16
		wantErr  bool
	}{
		{name: "ValidLF", line: "OPEN 8080\n", wantPort: 8080},
		{name: "ValidCRLF", line: "OPEN 443\r\n", wantPort: 443},
		{name: "MaxPort", line: "OPEN 65535\n", wantPort: 65535},
		{name: "MinPort", line: "OPEN 1\n", wantPort: 1},
		{name: "MissingNewline", line: "OPEN 8080", wantErr: true},
		{name: "ZeroPort", line: "OPEN 0\n", wantErr: true},
		{name: "OverflowPort", line: "OPEN 65536\n", wantErr: true},
		{name: "NegativePort", line: "OPEN -1\n", wantErr: true},
		{name: "EmptyPort", line: "OPEN \n", wantErr: true},
		{name: "LeadingSpace", line: "OPEN  8080\n", wantErr: true},
		{name: "TrailingSpace", line: "OPEN 8080 \n", wantErr: true},
		{name: "TabInPort", line: "OPEN \t8080\n", wantErr: true},
		{name: "WrongVerb", line: "CONNECT 8080\n", wantErr: true},
		{name: "NonNumeric", line: "OPEN abc\n", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := agentproto.ParseIngressOpen(tc.line)
			if tc.wantErr {
				if !errors.Is(err, agentproto.ErrInvalidRequest) {
					t.Errorf("ParseIngressOpen(%q) err = %v, want %v", tc.line, err, agentproto.ErrInvalidRequest)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseIngressOpen(%q) err = %v", tc.line, err)
			}
			if got != tc.wantPort {
				t.Errorf("ParseIngressOpen(%q) = %d, want %d", tc.line, got, tc.wantPort)
			}
		})
	}
}

func TestHandshakeIngress(t *testing.T) {
	t.Run("SuccessPreservesStreamPayload", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		t.Cleanup(func() {
			_ = clientConn.Close()
			_ = serverConn.Close()
		})

		var wg sync.WaitGroup
		wg.Go(func() {
			line, err := agentproto.ReadLineExact(serverConn, agentproto.IngressHandshakeMaxLineBytes)
			if err != nil {
				t.Errorf("server ReadLineExact() err = %v", err)
				return
			}
			port, err := agentproto.ParseIngressOpen(line)
			if err != nil {
				t.Errorf("server ParseIngressOpen(%q) err = %v", line, err)
				return
			}
			if port != 8080 {
				t.Errorf("server parsed port = %d, want 8080", port)
			}
			if _, err := io.WriteString(serverConn, "OK\nhello-stream"); err != nil {
				t.Errorf("server write err = %v", err)
			}
			_ = serverConn.Close()
		})

		if err := agentproto.HandshakeIngress(t.Context(), clientConn, 8080); err != nil {
			t.Fatalf("HandshakeIngress(8080) err = %v", err)
		}
		got, err := io.ReadAll(clientConn)
		if err != nil {
			t.Fatalf("ReadAll(clientConn) err = %v", err)
		}
		if string(got) != "hello-stream" {
			t.Errorf("stream after handshake = %q, want %q", got, "hello-stream")
		}
		wg.Wait()
	})

	t.Run("Denied", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		t.Cleanup(func() {
			_ = clientConn.Close()
			_ = serverConn.Close()
		})

		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = agentproto.ReadLineExact(serverConn, agentproto.IngressHandshakeMaxLineBytes)
			_, _ = io.WriteString(serverConn, "ERR denied\n")
		})

		if err := agentproto.HandshakeIngress(t.Context(), clientConn, 8080); err == nil {
			t.Errorf("HandshakeIngress(denied) err = nil, want error")
		}
		wg.Wait()
	})

	t.Run("ValidationErrors", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		t.Cleanup(func() {
			_ = clientConn.Close()
			_ = serverConn.Close()
		})

		if err := agentproto.HandshakeIngress(nil, clientConn, 8080); !errors.Is(err, agentproto.ErrNilContext) {
			t.Errorf("HandshakeIngress(nil ctx) err = %v, want %v", err, agentproto.ErrNilContext)
		}
		if err := agentproto.HandshakeIngress(t.Context(), nil, 8080); !errors.Is(err, agentproto.ErrInvalidRequest) {
			t.Errorf("HandshakeIngress(nil conn) err = %v, want %v", err, agentproto.ErrInvalidRequest)
		}
		if err := agentproto.HandshakeIngress(t.Context(), clientConn, 0); !errors.Is(err, agentproto.ErrInvalidRequest) {
			t.Errorf("HandshakeIngress(port=0) err = %v, want %v", err, agentproto.ErrInvalidRequest)
		}
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		t.Cleanup(func() {
			_ = clientConn.Close()
			_ = serverConn.Close()
		})

		done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = agentproto.ReadLineExact(serverConn, agentproto.IngressHandshakeMaxLineBytes)
			<-done
		})

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()

		err := agentproto.HandshakeIngress(ctx, clientConn, 8080)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("HandshakeIngress(timeout) err = %v, want %v", err, context.DeadlineExceeded)
		}
		close(done)
		_ = clientConn.Close()
		_ = serverConn.Close()
		wg.Wait()
	})
}

func TestFreezeWithTimeoutAndAlreadyThawed(t *testing.T) {
	var (
		mu             sync.Mutex
		gotFreezeReqs  []agentproto.FreezeRequest
		thawAlready    bool
		thawedRespFlag bool
	)

	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		FreezeFunc: func(_ context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			mu.Lock()
			gotFreezeReqs = append(gotFreezeReqs, req)
			mu.Unlock()
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
		ThawFunc: func(_ context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			mu.Lock()
			already := thawAlready
			thawed := thawedRespFlag
			mu.Unlock()
			return agentproto.ThawResponse{
				Thawed:        thawed,
				AlreadyThawed: already,
				MountPath:     req.MountPath,
			}, nil
		},
	})

	cli := newPipeClient(t, srv)
	ctx := t.Context()

	if _, err := cli.FreezeWithTimeout(ctx, "/", 0); err != nil {
		t.Fatalf("FreezeWithTimeout(0) err = %v", err)
	}
	if _, err := cli.FreezeWithTimeout(ctx, "/mnt/data", 1500*time.Millisecond); err != nil {
		t.Fatalf("FreezeWithTimeout() err = %v", err)
	}
	if _, err := cli.FreezeWithTimeout(ctx, "", 500*time.Microsecond); err != nil {
		t.Fatalf("FreezeWithTimeout(sub-ms) err = %v", err)
	}

	mu.Lock()
	reqs := slices.Clone(gotFreezeReqs)
	thawAlready = true
	thawedRespFlag = false
	mu.Unlock()

	if len(reqs) != 3 {
		t.Fatalf("got %d freeze requests, want 3", len(reqs))
	}
	if reqs[0] != (agentproto.FreezeRequest{MountPath: "/", TimeoutMs: 0}) {
		t.Errorf("reqs[0] = %+v, want {MountPath:/ TimeoutMs:0}", reqs[0])
	}
	if reqs[1] != (agentproto.FreezeRequest{MountPath: "/mnt/data", TimeoutMs: 1500}) {
		t.Errorf("reqs[1] = %+v, want {MountPath:/mnt/data TimeoutMs:1500}", reqs[1])
	}
	if reqs[2] != (agentproto.FreezeRequest{MountPath: "/", TimeoutMs: 1}) {
		t.Errorf("reqs[2] = %+v, want {MountPath:/ TimeoutMs:1}", reqs[2])
	}

	thawResp, err := cli.Thaw(ctx, "/mnt/data")
	if err != nil {
		t.Fatalf("Thaw() err = %v", err)
	}
	if !thawResp.AlreadyThawed || thawResp.Thawed || thawResp.MountPath != "/mnt/data" {
		t.Errorf("Thaw() = %+v, want AlreadyThawed=true Thawed=false MountPath=/mnt/data", thawResp)
	}
}

func TestServerFreezeNormalEOFDoesNotAutoThaw(t *testing.T) {
	var thawCalls atomic.Int32
	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		FreezeFunc: func(_ context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
		ThawFunc: func(_ context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			thawCalls.Add(1)
			return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
		},
	})
	t.Cleanup(func() { _ = srv.Close() })

	serveDone := make(chan error, 1)
	cli := agentproto.NewClient(func(context.Context) (io.ReadWriteCloser, error) {
		clientConn, serverConn := net.Pipe()
		go func() {
			serveDone <- srv.ServeConn(t.Context(), serverConn)
		}()
		return clientConn, nil
	})
	t.Cleanup(func() { _ = cli.Close() })

	if _, err := cli.FreezeWithTimeout(t.Context(), "/", 2*time.Second); err != nil {
		t.Fatalf("FreezeWithTimeout() err = %v", err)
	}
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("ServeConn() err = %v, want nil on post-response EOF", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ServeConn did not exit after client closed conn")
	}
	if calls := thawCalls.Load(); calls != 0 {
		t.Errorf("thawCalls = %d after normal Freeze EOF, want 0", calls)
	}
}

func TestServerFreezeWriteFailureAutoThaws(t *testing.T) {
	freezeStarted := make(chan struct{})
	releaseFreeze := make(chan struct{})
	thawedPath := make(chan string, 1)

	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		FreezeFunc: func(_ context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			close(freezeStarted)
			<-releaseFreeze
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
		ThawFunc: func(_ context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			thawedPath <- req.MountPath
			return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
		},
	})
	t.Cleanup(func() { _ = srv.Close() })

	clientConn, serverConn := net.Pipe()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.ServeConn(t.Context(), serverConn)
	}()

	reqBytes := []byte(`{"id":1,"method":"freeze","params":{"mount_path":"/mnt/test","timeout_ms":2000}}`)
	if err := agentproto.WriteFrame(clientConn, reqBytes); err != nil {
		t.Fatalf("WriteFrame() err = %v", err)
	}

	<-freezeStarted
	_ = clientConn.Close()
	close(releaseFreeze)

	select {
	case got := <-thawedPath:
		if got != "/mnt/test" {
			t.Errorf("auto-thaw mountPath = %q, want %q", got, "/mnt/test")
		}
	case <-time.After(time.Second):
		t.Fatal("expected ServeConn to auto-thaw on WriteFrame failure")
	}

	select {
	case <-serveDone:
	case <-time.After(time.Second):
		t.Fatal("ServeConn did not return after WriteFrame failure")
	}
}

func TestServerFreezeContextCancelAutoThaws(t *testing.T) {
	srvCtx, srvCancel := context.WithCancel(t.Context())
	defer srvCancel()

	thawedPath := make(chan string, 1)
	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		FreezeFunc: func(_ context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			srvCancel()
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
		ThawFunc: func(ctx context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			if ctx.Err() != nil {
				t.Errorf("auto-thaw received canceled ctx: %v", ctx.Err())
			}
			thawedPath <- req.MountPath
			return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
		},
	})
	t.Cleanup(func() { _ = srv.Close() })

	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.ServeConn(srvCtx, serverConn)
	}()

	reqBytes := []byte(`{"id":1,"method":"freeze","params":{"mount_path":"/"}}`)
	if err := agentproto.WriteFrame(clientConn, reqBytes); err != nil {
		t.Fatalf("WriteFrame() err = %v", err)
	}

	select {
	case got := <-thawedPath:
		if got != "/" {
			t.Errorf("auto-thaw mountPath = %q, want %q", got, "/")
		}
	case <-time.After(time.Second):
		t.Fatal("expected ServeConn to auto-thaw when ctx is canceled")
	}

	select {
	case <-serveDone:
	case <-time.After(time.Second):
		t.Fatal("ServeConn did not return after ctx cancel")
	}
}

func TestServerFreezeErrorDoesNotAutoThaw(t *testing.T) {
	freezeStarted := make(chan struct{})
	releaseFreeze := make(chan struct{})
	var thawCalls atomic.Int32

	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		FreezeFunc: func(_ context.Context, _ agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			close(freezeStarted)
			<-releaseFreeze
			return agentproto.FreezeResponse{}, errors.New("ebusy")
		},
		ThawFunc: func(_ context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			thawCalls.Add(1)
			return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
		},
	})
	t.Cleanup(func() { _ = srv.Close() })

	clientConn, serverConn := net.Pipe()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.ServeConn(t.Context(), serverConn)
	}()

	if err := agentproto.WriteFrame(clientConn, []byte(`{"id":1,"method":"freeze","params":{"mount_path":"/"}}`)); err != nil {
		t.Fatalf("WriteFrame() err = %v", err)
	}
	<-freezeStarted
	_ = clientConn.Close()
	close(releaseFreeze)

	select {
	case <-serveDone:
	case <-time.After(time.Second):
		t.Fatal("ServeConn did not return")
	}
	if calls := thawCalls.Load(); calls != 0 {
		t.Errorf("thawCalls = %d after failed Freeze + WriteFrame error, want 0", calls)
	}
}
