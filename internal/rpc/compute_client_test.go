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
	c7Calls     atomic.Int32
	lastAuth    atomic.Value

	getFn        func(context.Context, *connect.Request[computev1.GetSandboxRequest]) (*connect.Response[computev1.GetSandboxResponse], error)
	createFn     func(context.Context, *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error)
	execFn       func(context.Context, *connect.Request[computev1.ExecSandboxRequest], *connect.ServerStream[computev1.ExecSandboxResponse]) error
	listSnapsFn  func(context.Context, *connect.Request[computev1.ListSnapshotsRequest]) (*connect.Response[computev1.ListSnapshotsResponse], error)
	checkpointFn func(context.Context, *connect.Request[computev1.CheckpointSandboxRequest]) (*connect.Response[computev1.CheckpointSandboxResponse], error)
	delSnapFn    func(context.Context, *connect.Request[computev1.DeleteSnapshotRequest]) (*connect.Response[computev1.DeleteSnapshotResponse], error)
	forkFn       func(context.Context, *connect.Request[computev1.ForkSandboxRequest]) (*connect.Response[computev1.ForkSandboxResponse], error)
	rewindFn     func(context.Context, *connect.Request[computev1.RewindSandboxRequest]) (*connect.Response[computev1.RewindSandboxResponse], error)
	mergeFn      func(context.Context, *connect.Request[computev1.MergeSandboxRequest]) (*connect.Response[computev1.MergeSandboxResponse], error)
	hibernateFn  func(context.Context, *connect.Request[computev1.HibernateSandboxRequest]) (*connect.Response[computev1.HibernateSandboxResponse], error)
	wakeFn       func(context.Context, *connect.Request[computev1.WakeSandboxRequest]) (*connect.Response[computev1.WakeSandboxResponse], error)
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

func (h *scriptedComputeHandler) ListSnapshots(ctx context.Context, req *connect.Request[computev1.ListSnapshotsRequest]) (*connect.Response[computev1.ListSnapshotsResponse], error) {
	h.lastAuth.Store(req.Header().Get("Authorization"))
	h.c7Calls.Add(1)
	if h.listSnapsFn != nil {
		return h.listSnapsFn(ctx, req)
	}
	return connect.NewResponse(&computev1.ListSnapshotsResponse{}), nil
}

func (h *scriptedComputeHandler) CheckpointSandbox(ctx context.Context, req *connect.Request[computev1.CheckpointSandboxRequest]) (*connect.Response[computev1.CheckpointSandboxResponse], error) {
	h.c7Calls.Add(1)
	if h.checkpointFn != nil {
		return h.checkpointFn(ctx, req)
	}
	return connect.NewResponse(&computev1.CheckpointSandboxResponse{Snapshot: &computev1.Snapshot{SnapshotId: "snap-1"}}), nil
}

func (h *scriptedComputeHandler) DeleteSnapshot(ctx context.Context, req *connect.Request[computev1.DeleteSnapshotRequest]) (*connect.Response[computev1.DeleteSnapshotResponse], error) {
	h.c7Calls.Add(1)
	if h.delSnapFn != nil {
		return h.delSnapFn(ctx, req)
	}
	return connect.NewResponse(&computev1.DeleteSnapshotResponse{}), nil
}

func (h *scriptedComputeHandler) ForkSandbox(ctx context.Context, req *connect.Request[computev1.ForkSandboxRequest]) (*connect.Response[computev1.ForkSandboxResponse], error) {
	h.c7Calls.Add(1)
	if h.forkFn != nil {
		return h.forkFn(ctx, req)
	}
	return connect.NewResponse(&computev1.ForkSandboxResponse{SnapshotId: "snap-fork"}), nil
}

func (h *scriptedComputeHandler) RewindSandbox(ctx context.Context, req *connect.Request[computev1.RewindSandboxRequest]) (*connect.Response[computev1.RewindSandboxResponse], error) {
	h.c7Calls.Add(1)
	if h.rewindFn != nil {
		return h.rewindFn(ctx, req)
	}
	return connect.NewResponse(&computev1.RewindSandboxResponse{ModeUsed: "fs"}), nil
}

func (h *scriptedComputeHandler) MergeSandbox(ctx context.Context, req *connect.Request[computev1.MergeSandboxRequest]) (*connect.Response[computev1.MergeSandboxResponse], error) {
	h.c7Calls.Add(1)
	if h.mergeFn != nil {
		return h.mergeFn(ctx, req)
	}
	return connect.NewResponse(&computev1.MergeSandboxResponse{FastForward: true}), nil
}

func (h *scriptedComputeHandler) HibernateSandbox(ctx context.Context, req *connect.Request[computev1.HibernateSandboxRequest]) (*connect.Response[computev1.HibernateSandboxResponse], error) {
	h.c7Calls.Add(1)
	if h.hibernateFn != nil {
		return h.hibernateFn(ctx, req)
	}
	return connect.NewResponse(&computev1.HibernateSandboxResponse{Sandbox: &computev1.Sandbox{SandboxId: req.Msg.GetSandboxId()}}), nil
}

func (h *scriptedComputeHandler) WakeSandbox(ctx context.Context, req *connect.Request[computev1.WakeSandboxRequest]) (*connect.Response[computev1.WakeSandboxResponse], error) {
	h.c7Calls.Add(1)
	if h.wakeFn != nil {
		return h.wakeFn(ctx, req)
	}
	return connect.NewResponse(&computev1.WakeSandboxResponse{Sandbox: &computev1.Sandbox{SandboxId: req.Msg.GetSandboxId()}}), nil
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

func TestStep54_ComputeClient_GivenListSnapshotsTransientError_ThenRetriesAndPropagatesBearerAuth(t *testing.T) {
	clk := newAutoAdvanceClock(time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC))
	handler := &scriptedComputeHandler{}
	handler.listSnapsFn = func(_ context.Context, _ *connect.Request[computev1.ListSnapshotsRequest]) (*connect.Response[computev1.ListSnapshotsResponse], error) {
		if handler.c7Calls.Load() == 1 {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("transient"))
		}
		return connect.NewResponse(&computev1.ListSnapshotsResponse{
			Snapshots: []*computev1.Snapshot{{SnapshotId: "snap-retry-1"}},
		}), nil
	}

	client, err := newComputeClientWithClock(ClientConfig{
		Endpoint:   "http://127.0.0.1:9000",
		Token:      "snap-secret-token",
		HTTPClient: newInMemoryComputeHTTPClient(handler),
		RetryConfig: &RetryConfig{
			InitialInterval: 50 * time.Millisecond,
			RandFloat64:     func() float64 { return 1.0 },
		},
	}, clk)
	require.NoError(t, err)
	defer CloseComputeIdleConnections(client)

	resp, err := client.ListSnapshots(context.Background(), connect.NewRequest(&computev1.ListSnapshotsRequest{}))
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetSnapshots(), 1)
	require.Equal(t, "snap-retry-1", resp.Msg.GetSnapshots()[0].GetSnapshotId())
	require.Equal(t, int32(2), handler.c7Calls.Load())
	require.Equal(t, "Bearer snap-secret-token", handler.lastAuth.Load())
	require.Equal(t, []time.Duration{50 * time.Millisecond}, clk.Sleeps())
}

func TestStep54_ComputeClient_GivenC7MutatingRPCsSlowOrUnavailable_ThenNeverRetryAndBypass30sCap(t *testing.T) {
	cases := []struct {
		name      string
		setupSlow func(h *scriptedComputeHandler, clk *fakeClock)
		setupFail func(h *scriptedComputeHandler)
		call      func(ctx context.Context, c computev1connect.ComputeServiceClient) error
	}{
		{
			name: "CheckpointSandbox",
			setupSlow: func(h *scriptedComputeHandler, clk *fakeClock) {
				h.checkpointFn = func(ctx context.Context, _ *connect.Request[computev1.CheckpointSandboxRequest]) (*connect.Response[computev1.CheckpointSandboxResponse], error) {
					clk.Advance(45 * time.Second)
					if err := ctx.Err(); err != nil {
						return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
					}
					return connect.NewResponse(&computev1.CheckpointSandboxResponse{Snapshot: &computev1.Snapshot{SnapshotId: "snap-slow"}}), nil
				}
			},
			setupFail: func(h *scriptedComputeHandler) {
				h.checkpointFn = func(_ context.Context, _ *connect.Request[computev1.CheckpointSandboxRequest]) (*connect.Response[computev1.CheckpointSandboxResponse], error) {
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("boom"))
				}
			},
			call: func(ctx context.Context, c computev1connect.ComputeServiceClient) error {
				_, err := c.CheckpointSandbox(ctx, connect.NewRequest(&computev1.CheckpointSandboxRequest{SandboxId: "sb-1"}))
				return err
			},
		},
		{
			name: "DeleteSnapshot",
			setupSlow: func(h *scriptedComputeHandler, clk *fakeClock) {
				h.delSnapFn = func(ctx context.Context, _ *connect.Request[computev1.DeleteSnapshotRequest]) (*connect.Response[computev1.DeleteSnapshotResponse], error) {
					clk.Advance(45 * time.Second)
					if err := ctx.Err(); err != nil {
						return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
					}
					return connect.NewResponse(&computev1.DeleteSnapshotResponse{}), nil
				}
			},
			setupFail: func(h *scriptedComputeHandler) {
				h.delSnapFn = func(_ context.Context, _ *connect.Request[computev1.DeleteSnapshotRequest]) (*connect.Response[computev1.DeleteSnapshotResponse], error) {
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("boom"))
				}
			},
			call: func(ctx context.Context, c computev1connect.ComputeServiceClient) error {
				_, err := c.DeleteSnapshot(ctx, connect.NewRequest(&computev1.DeleteSnapshotRequest{SnapshotId: "snap-1"}))
				return err
			},
		},
		{
			name: "ForkSandbox",
			setupSlow: func(h *scriptedComputeHandler, clk *fakeClock) {
				h.forkFn = func(ctx context.Context, _ *connect.Request[computev1.ForkSandboxRequest]) (*connect.Response[computev1.ForkSandboxResponse], error) {
					clk.Advance(45 * time.Second)
					if err := ctx.Err(); err != nil {
						return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
					}
					return connect.NewResponse(&computev1.ForkSandboxResponse{SnapshotId: "snap-1"}), nil
				}
			},
			setupFail: func(h *scriptedComputeHandler) {
				h.forkFn = func(_ context.Context, _ *connect.Request[computev1.ForkSandboxRequest]) (*connect.Response[computev1.ForkSandboxResponse], error) {
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("boom"))
				}
			},
			call: func(ctx context.Context, c computev1connect.ComputeServiceClient) error {
				_, err := c.ForkSandbox(ctx, connect.NewRequest(&computev1.ForkSandboxRequest{SourceSandboxId: "sb-1", Count: 1}))
				return err
			},
		},
		{
			name: "RewindSandbox",
			setupSlow: func(h *scriptedComputeHandler, clk *fakeClock) {
				h.rewindFn = func(ctx context.Context, _ *connect.Request[computev1.RewindSandboxRequest]) (*connect.Response[computev1.RewindSandboxResponse], error) {
					clk.Advance(45 * time.Second)
					if err := ctx.Err(); err != nil {
						return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
					}
					return connect.NewResponse(&computev1.RewindSandboxResponse{ModeUsed: "vm"}), nil
				}
			},
			setupFail: func(h *scriptedComputeHandler) {
				h.rewindFn = func(_ context.Context, _ *connect.Request[computev1.RewindSandboxRequest]) (*connect.Response[computev1.RewindSandboxResponse], error) {
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("boom"))
				}
			},
			call: func(ctx context.Context, c computev1connect.ComputeServiceClient) error {
				_, err := c.RewindSandbox(ctx, connect.NewRequest(&computev1.RewindSandboxRequest{SandboxId: "sb-1", TargetSnapshotId: "snap-1"}))
				return err
			},
		},
		{
			name: "MergeSandbox",
			setupSlow: func(h *scriptedComputeHandler, clk *fakeClock) {
				h.mergeFn = func(ctx context.Context, _ *connect.Request[computev1.MergeSandboxRequest]) (*connect.Response[computev1.MergeSandboxResponse], error) {
					clk.Advance(45 * time.Second)
					if err := ctx.Err(); err != nil {
						return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
					}
					return connect.NewResponse(&computev1.MergeSandboxResponse{FastForward: true}), nil
				}
			},
			setupFail: func(h *scriptedComputeHandler) {
				h.mergeFn = func(_ context.Context, _ *connect.Request[computev1.MergeSandboxRequest]) (*connect.Response[computev1.MergeSandboxResponse], error) {
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("boom"))
				}
			},
			call: func(ctx context.Context, c computev1connect.ComputeServiceClient) error {
				_, err := c.MergeSandbox(ctx, connect.NewRequest(&computev1.MergeSandboxRequest{SourceSandboxId: "sb-2", TargetSandboxId: "sb-1"}))
				return err
			},
		},
		{
			name: "HibernateSandbox",
			setupSlow: func(h *scriptedComputeHandler, clk *fakeClock) {
				h.hibernateFn = func(ctx context.Context, _ *connect.Request[computev1.HibernateSandboxRequest]) (*connect.Response[computev1.HibernateSandboxResponse], error) {
					clk.Advance(45 * time.Second)
					if err := ctx.Err(); err != nil {
						return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
					}
					return connect.NewResponse(&computev1.HibernateSandboxResponse{}), nil
				}
			},
			setupFail: func(h *scriptedComputeHandler) {
				h.hibernateFn = func(_ context.Context, _ *connect.Request[computev1.HibernateSandboxRequest]) (*connect.Response[computev1.HibernateSandboxResponse], error) {
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("boom"))
				}
			},
			call: func(ctx context.Context, c computev1connect.ComputeServiceClient) error {
				_, err := c.HibernateSandbox(ctx, connect.NewRequest(&computev1.HibernateSandboxRequest{SandboxId: "sb-1"}))
				return err
			},
		},
		{
			name: "WakeSandbox",
			setupSlow: func(h *scriptedComputeHandler, clk *fakeClock) {
				h.wakeFn = func(ctx context.Context, _ *connect.Request[computev1.WakeSandboxRequest]) (*connect.Response[computev1.WakeSandboxResponse], error) {
					clk.Advance(45 * time.Second)
					if err := ctx.Err(); err != nil {
						return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
					}
					return connect.NewResponse(&computev1.WakeSandboxResponse{}), nil
				}
			},
			setupFail: func(h *scriptedComputeHandler) {
				h.wakeFn = func(_ context.Context, _ *connect.Request[computev1.WakeSandboxRequest]) (*connect.Response[computev1.WakeSandboxResponse], error) {
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("boom"))
				}
			},
			call: func(ctx context.Context, c computev1connect.ComputeServiceClient) error {
				_, err := c.WakeSandbox(ctx, connect.NewRequest(&computev1.WakeSandboxRequest{SandboxId: "sb-1"}))
				return err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newAutoAdvanceClock(time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC))
			slowHandler := &scriptedComputeHandler{}
			tc.setupSlow(slowHandler, clk)

			slowClient, err := newComputeClientWithClock(ClientConfig{
				Endpoint:   "http://127.0.0.1:9000",
				HTTPClient: newInMemoryComputeHTTPClient(slowHandler),
				RetryConfig: &RetryConfig{
					MaxElapsedTime: DefaultMaxElapsedTime,
				},
			}, clk)
			require.NoError(t, err)
			require.NoError(t, tc.call(context.Background(), slowClient))
			require.Equal(t, int32(1), slowHandler.c7Calls.Load())
			require.Empty(t, clk.Sleeps())

			failHandler := &scriptedComputeHandler{}
			tc.setupFail(failHandler)
			failClient, err := newComputeClientWithClock(ClientConfig{
				Endpoint:   "http://127.0.0.1:9000",
				HTTPClient: newInMemoryComputeHTTPClient(failHandler),
			}, clk)
			require.NoError(t, err)
			err = tc.call(context.Background(), failClient)
			require.Error(t, err)
			require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
			require.Equal(t, int32(1), failHandler.c7Calls.Load())
		})
	}
}
