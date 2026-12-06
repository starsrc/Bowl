package rpc

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
)

type scriptedComputeHandler struct {
	computev1connect.UnimplementedComputeServiceHandler

	getCalls    atomic.Int32
	createCalls atomic.Int32
	execCalls   atomic.Int32
	lastAuth    atomic.Value

	getFn    func(context.Context, *connect.Request[computev1.GetSandboxRequest]) (*connect.Response[computev1.GetSandboxResponse], error)
	createFn func(context.Context, *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error)
	execFn   func(context.Context, *connect.Request[computev1.ExecSandboxRequest], *connect.ServerStream[computev1.ExecSandboxResponse]) error
}

func (h *scriptedComputeHandler) GetSandbox(ctx context.Context, req *connect.Request[computev1.GetSandboxRequest]) (*connect.Response[computev1.GetSandboxResponse], error) {
	h.lastAuth.Store(req.Header().Get("Authorization"))
	h.getCalls.Add(1)
	if h.getFn != nil {
		return h.getFn(ctx, req)
	}
	return connect.NewResponse(&computev1.GetSandboxResponse{
		Sandbox: &computev1.Sandbox{SandboxId: req.Msg.GetSandboxId()},
	}), nil
}

func (h *scriptedComputeHandler) CreateSandbox(ctx context.Context, req *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error) {
	h.lastAuth.Store(req.Header().Get("Authorization"))
	h.createCalls.Add(1)
	if h.createFn != nil {
		return h.createFn(ctx, req)
	}
	return connect.NewResponse(&computev1.CreateSandboxResponse{
		Sandbox: &computev1.Sandbox{SandboxId: req.Msg.GetSandboxId()},
	}), nil
}

func (h *scriptedComputeHandler) ExecSandbox(ctx context.Context, req *connect.Request[computev1.ExecSandboxRequest], stream *connect.ServerStream[computev1.ExecSandboxResponse]) error {
	h.lastAuth.Store(req.Header().Get("Authorization"))
	h.execCalls.Add(1)
	if h.execFn != nil {
		return h.execFn(ctx, req, stream)
	}
	return stream.Send(&computev1.ExecSandboxResponse{
		Event: &computev1.ExecSandboxResponse_Stdout{Stdout: []byte("hello")},
	})
}

func newInMemoryComputeHTTPClient(handler computev1connect.ComputeServiceHandler) *http.Client {
	mux := http.NewServeMux()
	pattern, h := computev1connect.NewComputeServiceHandler(handler)
	mux.Handle(pattern, h)
	return &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			resp := rec.Result()
			resp.Request = req
			return resp, nil
		}),
	}
}

func TestStep37_ComputeClient_GivenGetSandboxTransientError_ThenRetriesAndPropagatesBearerAuth(t *testing.T) {
	clk := newAutoAdvanceClock(time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC))
	handler := &scriptedComputeHandler{}
	handler.getFn = func(_ context.Context, req *connect.Request[computev1.GetSandboxRequest]) (*connect.Response[computev1.GetSandboxResponse], error) {
		if handler.getCalls.Load() == 1 {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("transient"))
		}
		return connect.NewResponse(&computev1.GetSandboxResponse{
			Sandbox: &computev1.Sandbox{SandboxId: req.Msg.GetSandboxId()},
		}), nil
	}

	client, err := newComputeClientWithClock(ClientConfig{
		Endpoint:   "http://127.0.0.1:9000",
		Token:      "compute-secret-token",
		HTTPClient: newInMemoryComputeHTTPClient(handler),
		RetryConfig: &RetryConfig{
			InitialInterval: 50 * time.Millisecond,
			RandFloat64:     func() float64 { return 1.0 },
		},
	}, clk)
	require.NoError(t, err)
	defer CloseComputeIdleConnections(client)

	resp, err := client.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: "sb-1",
	}))
	require.NoError(t, err)
	require.Equal(t, "sb-1", resp.Msg.GetSandbox().GetSandboxId())
	require.Equal(t, int32(2), handler.getCalls.Load())
	require.Equal(t, "Bearer compute-secret-token", handler.lastAuth.Load())
	require.Equal(t, []time.Duration{50 * time.Millisecond}, clk.Sleeps())
}

func TestStep37_ComputeClient_GivenCreateSandboxSlowOrUnavailable_ThenNeverRetriesAndBypasses30sCap(t *testing.T) {
	clk := newAutoAdvanceClock(time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC))
	handler := &scriptedComputeHandler{
		createFn: func(ctx context.Context, req *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error) {
			clk.Advance(45 * time.Second)
			if err := ctx.Err(); err != nil {
				return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
			}
			return connect.NewResponse(&computev1.CreateSandboxResponse{
				Sandbox: &computev1.Sandbox{SandboxId: req.Msg.GetSandboxId()},
			}), nil
		},
	}

	client, err := newComputeClientWithClock(ClientConfig{
		Endpoint:   "http://127.0.0.1:9000",
		HTTPClient: newInMemoryComputeHTTPClient(handler),
		RetryConfig: &RetryConfig{
			MaxElapsedTime: DefaultMaxElapsedTime,
		},
	}, clk)
	require.NoError(t, err)

	resp, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
		SandboxId: "sb-slow",
	}))
	require.NoError(t, err)
	require.Equal(t, "sb-slow", resp.Msg.GetSandbox().GetSandboxId())
	require.Equal(t, int32(1), handler.createCalls.Load())
	require.Empty(t, clk.Sleeps())

	failHandler := &scriptedComputeHandler{
		createFn: func(_ context.Context, _ *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error) {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("boom"))
		},
	}
	failClient, err := newComputeClientWithClock(ClientConfig{
		Endpoint:   "http://127.0.0.1:9000",
		HTTPClient: newInMemoryComputeHTTPClient(failHandler),
	}, clk)
	require.NoError(t, err)

	_, err = failClient.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
		SandboxId: "sb-fail",
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Equal(t, int32(1), failHandler.createCalls.Load())
}

func TestStep37_ComputeClient_GivenStreamingExecAndOwnedTransport_ThenPropagatesBearerAuthAndClosesIdleConnections(t *testing.T) {
	handler := &scriptedComputeHandler{}
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	mux := http.NewServeMux()
	pattern, h := computev1connect.NewComputeServiceHandler(handler)
	mux.Handle(pattern, h)
	ts := httptest.NewUnstartedServer(mux)
	ts.Config.Protocols = &protocols
	ts.Start()
	defer ts.Close()

	client, err := NewComputeClientFromConfig(ClientConfig{
		Endpoint: ts.URL,
		Token:    "stream-token",
	})
	require.NoError(t, err)
	defer CloseComputeIdleConnections(client)

	stream, err := client.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId: "sb-stream",
		Command:   []string{"echo", "hello"},
	}))
	require.NoError(t, err)
	require.True(t, stream.Receive())
	require.Equal(t, []byte("hello"), stream.Msg().GetStdout())
	require.False(t, stream.Receive())
	require.NoError(t, stream.Err())
	require.NoError(t, stream.Close())
	require.Equal(t, "Bearer stream-token", handler.lastAuth.Load())
	require.Equal(t, int32(1), handler.execCalls.Load())
}

func TestStep37_VolumeContentClient_GivenDiskCommitSandboxRangeAndDir_ThenPropagatesAuthAndDecodesResponses(t *testing.T) {
	var (
		gotPaths  []string
		gotQuery  []string
		gotAuth   []string
		gotRanges []string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPaths = append(gotPaths, r.URL.Path)
		gotQuery = append(gotQuery, r.URL.RawQuery)
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		gotRanges = append(gotRanges, r.Header.Get("Range"))

		switch r.URL.Path {
		case "/volumecontent/disks/11111111-1111-7111-8111-111111111111/branches/main/dir/hello.txt":
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("Content-Security-Policy", "sandbox")
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Range", "bytes 0-3/11")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("hell"))
		case "/volumecontent/disks/11111111-1111-7111-8111-111111111111/branches/main/dir":
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"entries":[{"name":"hello.txt","type":"file","ino":2,"mode":33188,"size":11,"mtime":"2026-12-06T00:00:00Z"}],"next_cursor":"hello.txt","truncated":true}`))
		case "/volumecontent/sandboxes/sb-1/work/out.bin":
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("payload"))
		case "/volumecontent/sandboxes/sb-1":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"entries":[{"name":"work","type":"dir","ino":3,"mode":16877,"size":0,"mtime":"2026-12-06T00:00:00Z"}],"next_cursor":"","truncated":false}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
		}
	}))
	defer ts.Close()

	vc, err := NewVolumeContentClient(ClientConfig{
		Endpoint:   ts.URL,
		Token:      "vc-bearer-token",
		HTTPClient: ts.Client(),
	})
	require.NoError(t, err)
	defer vc.CloseIdleConnections()

	fileResp, err := vc.ReadDiskFile(
		context.Background(),
		"11111111-1111-7111-8111-111111111111",
		"main",
		"dir/hello.txt",
		VolumeContentReadOptions{
			CommitID: "22222222-2222-7222-8222-222222222222",
			Range:    "bytes=0-3",
		},
	)
	require.NoError(t, err)
	data, err := io.ReadAll(fileResp.Body)
	require.NoError(t, err)
	require.NoError(t, fileResp.Body.Close())
	require.Equal(t, http.StatusPartialContent, fileResp.StatusCode)
	require.Equal(t, "bytes 0-3/11", fileResp.ContentRange)
	require.Equal(t, "hell", string(data))

	dirPage, dirHdr, err := vc.ListDiskDir(
		context.Background(),
		"11111111-1111-7111-8111-111111111111",
		"main",
		"dir",
		VolumeContentListOptions{
			CommitID: "22222222-2222-7222-8222-222222222222",
			Cursor:   "a.txt",
			Limit:    10,
		},
	)
	require.NoError(t, err)
	require.Equal(t, "nosniff", dirHdr.Get("X-Content-Type-Options"))
	require.True(t, dirPage.Truncated)
	require.Equal(t, "hello.txt", dirPage.NextCursor)
	require.Len(t, dirPage.Entries, 1)
	require.Equal(t, "hello.txt", dirPage.Entries[0].Name)

	sbFile, err := vc.ReadSandboxFile(context.Background(), "sb-1", "/work/out.bin", VolumeContentReadOptions{})
	require.NoError(t, err)
	sbData, err := io.ReadAll(sbFile.Body)
	require.NoError(t, err)
	require.NoError(t, sbFile.Body.Close())
	require.Equal(t, "payload", string(sbData))

	sbDir, _, err := vc.ListSandboxDir(context.Background(), "sb-1", "", VolumeContentListOptions{})
	require.NoError(t, err)
	require.Len(t, sbDir.Entries, 1)
	require.Equal(t, "work", sbDir.Entries[0].Name)

	_, err = vc.ReadSandboxFile(context.Background(), "sb-missing", "secret.txt", VolumeContentReadOptions{})
	var vcErr *VolumeContentError
	require.ErrorAs(t, err, &vcErr)
	require.Equal(t, http.StatusUnauthorized, vcErr.StatusCode)
	require.Equal(t, "unauthorized", vcErr.Message)

	require.Equal(t, []string{
		"/volumecontent/disks/11111111-1111-7111-8111-111111111111/branches/main/dir/hello.txt",
		"/volumecontent/disks/11111111-1111-7111-8111-111111111111/branches/main/dir",
		"/volumecontent/sandboxes/sb-1/work/out.bin",
		"/volumecontent/sandboxes/sb-1",
		"/volumecontent/sandboxes/sb-missing/secret.txt",
	}, gotPaths)
	require.Equal(t, []string{
		"commit=22222222-2222-7222-8222-222222222222",
		"commit=22222222-2222-7222-8222-222222222222&cursor=a.txt&limit=10",
		"",
		"",
		"",
	}, gotQuery)
	require.Equal(t, []string{
		"Bearer vc-bearer-token",
		"Bearer vc-bearer-token",
		"Bearer vc-bearer-token",
		"Bearer vc-bearer-token",
		"Bearer vc-bearer-token",
	}, gotAuth)
	require.Equal(t, []string{"bytes=0-3", "", "", "", ""}, gotRanges)
}

func TestStep37_VolumeContentClient_GivenTraversalOrNoToken_ThenRejectsTraversalAndOmitsAuthHeader(t *testing.T) {
	t.Setenv(EnvToken, "")

	var sawAuthHeader bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, sawAuthHeader = r.Header["Authorization"]
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"entries":[],"next_cursor":"","truncated":false}`))
	}))
	defer ts.Close()

	vc, err := NewVolumeContentClient(ClientConfig{
		Endpoint:   ts.URL,
		HTTPClient: ts.Client(),
	})
	require.NoError(t, err)

	_, err = vc.ReadSandboxFile(context.Background(), "sb-1", "../etc/passwd", VolumeContentReadOptions{})
	require.Error(t, err)

	_, err = vc.ReadDiskFile(context.Background(), "11111111-1111-7111-8111-111111111111", "main", "a//b", VolumeContentReadOptions{})
	require.Error(t, err)

	page, _, err := vc.ListSandboxDir(context.Background(), "sb-1", "", VolumeContentListOptions{})
	require.NoError(t, err)
	require.Empty(t, page.Entries)
	require.False(t, sawAuthHeader)

	CloseComputeIdleConnections(nil)
}
