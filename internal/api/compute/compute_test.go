package compute

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/sandbox"
)

type fakeComputeBackend struct {
	mu          sync.Mutex
	sandboxes   []sandbox.Info
	procs       map[string][]guestproto.ProcessInfo
	stdinWrites []sandbox.ProcStdinRequest
	killed      []guestproto.ProcKillRequest
	resized     []guestproto.PTYResizeRequest
	detached    []guestproto.PTYDetachRequest
	unsubbed    []string

	execOut       []byte
	execErr       []byte
	execExit      guestproto.ProcWaitResponse
	bgOut         []byte
	bgErr         []byte
	bgExit        guestproto.ProcWaitResponse
	watchEvents   []guestproto.WatchEvent
	ptyEcho       bool
	ptyInBytes    atomic.Int64
	ptyAttachSeq  atomic.Int32
	ptySessionsMu sync.Mutex
	ptyGuestOut   map[string]*guestproto.Stream
	ptyGuestIn    map[string]*guestproto.Stream

	createErr error
	execError error
	stdinErr  error
}

func newFakeComputeBackend() *fakeComputeBackend {
	return &fakeComputeBackend{
		procs:       make(map[string][]guestproto.ProcessInfo),
		ptyGuestOut: make(map[string]*guestproto.Stream),
		ptyGuestIn:  make(map[string]*guestproto.Stream),
	}
}

func (f *fakeComputeBackend) CreateSandbox(_ context.Context, req sandbox.CreateSandboxRequest) (sandbox.Info, error) {
	if f.createErr != nil {
		return sandbox.Info{}, f.createErr
	}
	now := time.Now().UTC()
	info := sandbox.Info{
		SandboxID:          req.SandboxID,
		SandboxInstanceUID: uuid.New(),
		State:              computestore.StateRunning,
		RootFSDiskID:       req.RootFSDiskID,
		RootFSBranch:       "main",
		WorkspaceDiskID:    req.WorkspaceDiskID,
		WorkspaceBranch:    "main",
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	f.mu.Lock()
	f.sandboxes = append(f.sandboxes, info)
	f.mu.Unlock()
	return info, nil
}

func (f *fakeComputeBackend) GetSandbox(_ context.Context, sandboxID string) (sandbox.Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range slices.Backward(f.sandboxes) {
		if f.sandboxes[i].SandboxID == sandboxID {
			return f.sandboxes[i], nil
		}
	}
	return sandbox.Info{}, sandbox.ErrNotFound
}

func (f *fakeComputeBackend) ListSandboxes(_ context.Context) ([]sandbox.Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]sandbox.Info, len(f.sandboxes))
	copy(out, f.sandboxes)
	return out, nil
}

func (f *fakeComputeBackend) StopSandbox(_ context.Context, sandboxID string) (sandbox.Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.sandboxes) - 1; i >= 0; i-- {
		if f.sandboxes[i].SandboxID == sandboxID {
			f.sandboxes[i].State = computestore.StateStopped
			return f.sandboxes[i], nil
		}
	}
	return sandbox.Info{}, sandbox.ErrNotFound
}

func (f *fakeComputeBackend) DeleteSandbox(_ context.Context, req sandbox.DeleteSandboxRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range slices.Backward(f.sandboxes) {
		if f.sandboxes[i].SandboxID == req.SandboxID {
			f.sandboxes = append(f.sandboxes[:i], f.sandboxes[i+1:]...)
			return nil
		}
	}
	return sandbox.ErrNotFound
}

func (f *fakeComputeBackend) ExecStart(_ context.Context, _ string, _ sandbox.ExecRequest) (guestproto.ExecStartResponse, error) {
	if f.execError != nil {
		return guestproto.ExecStartResponse{}, f.execError
	}
	return guestproto.ExecStartResponse{
		ProcID: "proc-bg-1",
		PID:    4242,
	}, nil
}

func (f *fakeComputeBackend) ExecStream(ctx context.Context, _ string, _ sandbox.ExecRequest) (*sandbox.ExecSession, error) {
	if f.execError != nil {
		return nil, f.execError
	}
	c1, c2 := net.Pipe()
	hostMux := guestproto.NewDataMux(c1, guestproto.DataMuxOptions{})
	guestMux := guestproto.NewDataMux(c2, guestproto.DataMuxOptions{})

	hostOut := hostMux.OpenStream(1)
	hostErr := hostMux.OpenStream(2)
	guestOut := guestMux.OpenStream(1)
	guestErr := guestMux.OpenStream(2)

	outPayload := append([]byte(nil), f.execOut...)
	errPayload := append([]byte(nil), f.execErr...)
	go func() {
		if len(outPayload) > 0 {
			_, _ = guestOut.WriteContext(context.Background(), outPayload)
		}
		_ = guestOut.CloseWrite()
		if len(errPayload) > 0 {
			_, _ = guestErr.WriteContext(context.Background(), errPayload)
		}
		_ = guestErr.CloseWrite()
	}()

	return &sandbox.ExecSession{
		ProcID: "proc-fg-1",
		PID:    1001,
		Stdout: sandbox.NewStreamReader(ctx, hostOut),
		Stderr: sandbox.NewStreamReader(ctx, hostErr),
	}, nil
}

func (f *fakeComputeBackend) ProcList(_ context.Context, sandboxID string) (guestproto.ProcListResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return guestproto.ProcListResponse{Processes: append([]guestproto.ProcessInfo(nil), f.procs[sandboxID]...)}, nil
}

func (f *fakeComputeBackend) ProcKill(_ context.Context, _ string, req guestproto.ProcKillRequest) error {
	f.mu.Lock()
	f.killed = append(f.killed, req)
	f.mu.Unlock()
	return nil
}

func (f *fakeComputeBackend) ProcStdin(_ context.Context, _ string, req sandbox.ProcStdinRequest) error {
	if f.stdinErr != nil {
		return f.stdinErr
	}
	f.mu.Lock()
	f.stdinWrites = append(f.stdinWrites, req)
	f.mu.Unlock()
	return nil
}

func (f *fakeComputeBackend) ProcConnect(ctx context.Context, _, procID string) (*sandbox.ProcStreamSession, error) {
	c1, c2 := net.Pipe()
	hostMux := guestproto.NewDataMux(c1, guestproto.DataMuxOptions{})
	guestMux := guestproto.NewDataMux(c2, guestproto.DataMuxOptions{})

	hostOut := hostMux.OpenStream(11)
	hostErr := hostMux.OpenStream(12)
	guestOut := guestMux.OpenStream(11)
	guestErr := guestMux.OpenStream(12)

	outPayload := append([]byte(nil), f.bgOut...)
	errPayload := append([]byte(nil), f.bgErr...)
	go func() {
		if len(outPayload) > 0 {
			_, _ = guestOut.WriteContext(context.Background(), outPayload)
		}
		_ = guestOut.CloseWrite()
		if len(errPayload) > 0 {
			_, _ = guestErr.WriteContext(context.Background(), errPayload)
		}
		_ = guestErr.CloseWrite()
	}()

	return &sandbox.ProcStreamSession{
		ProcID: procID,
		Stdout: sandbox.NewStreamReader(ctx, hostOut),
		Stderr: sandbox.NewStreamReader(ctx, hostErr),
	}, nil
}

func (f *fakeComputeBackend) ProcWait(_ context.Context, _, procID string) (guestproto.ProcWaitResponse, error) {
	if procID == "proc-bg-1" {
		return f.bgExit, nil
	}
	return f.execExit, nil
}

func (f *fakeComputeBackend) PTYSpawn(_ context.Context, _ string, _ sandbox.PTYSpawnRequest) (guestproto.PTYSpawnResponse, error) {
	return guestproto.PTYSpawnResponse{
		PTYID: "pty-1",
		PID:   7001,
	}, nil
}

func (f *fakeComputeBackend) PTYAttach(ctx context.Context, _ string, req guestproto.PTYAttachRequest) (*sandbox.PTYSession, error) {
	seq := f.ptyAttachSeq.Add(1)
	sessID := "att-" + strconv.Itoa(int(seq))
	c1, c2 := net.Pipe()
	hostMux := guestproto.NewDataMux(c1, guestproto.DataMuxOptions{})
	guestMux := guestproto.NewDataMux(c2, guestproto.DataMuxOptions{})

	hostOut := hostMux.OpenStream(21)
	hostIn := hostMux.OpenStream(22)
	guestOut := guestMux.OpenStream(21)
	guestIn := guestMux.OpenStream(22)

	f.ptySessionsMu.Lock()
	f.ptyGuestOut[sessID] = guestOut
	f.ptyGuestIn[sessID] = guestIn
	f.ptySessionsMu.Unlock()

	echo := f.ptyEcho
	go func() {
		defer func() { _ = guestOut.CloseWrite() }()
		buf := make([]byte, 8192)
		for {
			n, err := guestIn.ReadContext(context.Background(), buf)
			if n > 0 {
				f.ptyInBytes.Add(int64(n))
				if echo {
					_, _ = guestOut.WriteContext(context.Background(), buf[:n])
				}
			}
			if err != nil {
				return
			}
		}
	}()

	return sandbox.NewPTYSession(ctx, req.PTYID, &guestproto.PTYAttachment{
		SessionID: sessID,
		Output:    hostOut,
		Input:     hostIn,
	}), nil
}

func (f *fakeComputeBackend) PTYDetach(_ context.Context, _ string, req guestproto.PTYDetachRequest) error {
	f.mu.Lock()
	f.detached = append(f.detached, req)
	f.mu.Unlock()
	return nil
}

func (f *fakeComputeBackend) PTYResize(_ context.Context, _ string, req guestproto.PTYResizeRequest) error {
	f.mu.Lock()
	f.resized = append(f.resized, req)
	f.mu.Unlock()
	return nil
}

func (f *fakeComputeBackend) WatchSubscribe(ctx context.Context, _ string, _ guestproto.WatchSubscribeRequest) (*sandbox.WatchSession, error) {
	c1, c2 := net.Pipe()
	hostMux := guestproto.NewDataMux(c1, guestproto.DataMuxOptions{})
	guestMux := guestproto.NewDataMux(c2, guestproto.DataMuxOptions{})

	hostStream := hostMux.OpenStream(31)
	guestStream := guestMux.OpenStream(31)

	events := append([]guestproto.WatchEvent(nil), f.watchEvents...)
	go func() {
		for _, ev := range events {
			raw, _ := json.Marshal(ev)
			raw = append(raw, '\n')
			_, _ = guestStream.WriteContext(context.Background(), raw)
		}
		_ = guestStream.CloseWrite()
	}()

	return &sandbox.WatchSession{
		WatchID: "watch-1",
		Stream:  sandbox.NewStreamReader(ctx, hostStream),
	}, nil
}

func (f *fakeComputeBackend) WatchUnsubscribe(_ context.Context, _, watchID string) error {
	f.mu.Lock()
	f.unsubbed = append(f.unsubbed, watchID)
	f.mu.Unlock()
	return nil
}

func newH2CTestServer(t *testing.T, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	ts := httptest.NewUnstartedServer(handler)
	ts.Config.Protocols = &protocols
	ts.Start()
	t.Cleanup(ts.Close)

	var clientProtocols http.Protocols
	clientProtocols.SetUnencryptedHTTP2(true)
	cli := &http.Client{
		Transport: &http.Transport{
			Protocols: &clientProtocols,
		},
	}
	t.Cleanup(cli.CloseIdleConnections)
	return ts, cli
}

func TestC5Step35_ComputeService_GivenDisabledBackend_ThenReturnsFailedPreconditionMentioningEnvVar(t *testing.T) {
	t.Parallel()
	const token = "compute-disabled-token"

	srv, err := New(Params{
		Backend: nil,
		Auth:    config.AuthConfig{TokenVal: token},
	})
	require.NoError(t, err)

	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	ts, httpCli := newH2CTestServer(t, mux)

	client := computev1connect.NewComputeServiceClient(httpCli, ts.URL)

	_, unauthErr := client.ListSandboxes(context.Background(), connect.NewRequest(&computev1.ListSandboxesRequest{}))
	require.Error(t, unauthErr)
	require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(unauthErr))

	req := connect.NewRequest(&computev1.ListSandboxesRequest{})
	req.Header().Set("Authorization", "Bearer "+token)
	_, disabledErr := client.ListSandboxes(context.Background(), req)
	require.Error(t, disabledErr)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(disabledErr))
	require.Contains(t, disabledErr.Error(), "BOWL_COMPUTE_ENABLED")
}

func TestC5Step35_ComputeService_GivenUnaryAndServerStreams_ThenHandlesLifecycleExecConnectAndWatch(t *testing.T) {
	t.Parallel()

	backend := newFakeComputeBackend()
	backend.execOut = []byte("hello stdout\n")
	backend.execErr = []byte("hello stderr\n")
	backend.execExit = guestproto.ProcWaitResponse{ProcID: "proc-fg-1", PID: 1001, ExitCode: 0, Exited: true}
	backend.bgOut = []byte("bg-log-line\n")
	backend.bgExit = guestproto.ProcWaitResponse{ProcID: "proc-bg-1", PID: 4242, ExitCode: 7, Exited: true}
	backend.procs["sb-1"] = []guestproto.ProcessInfo{
		{ProcID: "proc-bg-1", PID: 4242, Command: []string{"sleep", "10"}, State: "running", Background: true, IsPTY: false},
		{ProcID: "pty-1", PID: 7001, Command: []string{"/bin/sh"}, State: "running", Background: false, IsPTY: true},
		{ProcID: "proc-fg-1", PID: 1001, Command: []string{"echo", "hi"}, State: "running", Background: false, IsPTY: false},
	}
	backend.watchEvents = []guestproto.WatchEvent{
		{Path: "/workspace/a.txt", Op: "create"},
		{Path: "/workspace/a.txt", Op: "write"},
	}

	srv, err := New(Params{
		Backend: backend,
		Auth:    config.AuthConfig{AllowInsecureLoopbackDevVal: true},
	})
	require.NoError(t, err)

	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	ts, httpCli := newH2CTestServer(t, mux)
	client := computev1connect.NewComputeServiceClient(httpCli, ts.URL)

	created, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
		SandboxId: "sb-1",
	}))
	require.NoError(t, err)
	require.Equal(t, "sb-1", created.Msg.GetSandbox().GetSandboxId())
	require.Equal(t, computev1.SandboxState_SANDBOX_STATE_RUNNING, created.Msg.GetSandbox().GetState())

	got, err := client.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: "sb-1"}))
	require.NoError(t, err)
	require.Equal(t, created.Msg.GetSandbox().GetSandboxInstanceUid(), got.Msg.GetSandbox().GetSandboxInstanceUid())

	fgStream, err := client.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId: "sb-1",
		Command:   []string{"echo", "hi"},
	}))
	require.NoError(t, err)
	var gotOut, gotErr bytes.Buffer
	var gotStarted *computev1.ExecStarted
	var gotExit *computev1.ProcessExit
	for fgStream.Receive() {
		msg := fgStream.Msg()
		switch ev := msg.GetEvent().(type) {
		case *computev1.ExecSandboxResponse_Started:
			gotStarted = ev.Started
		case *computev1.ExecSandboxResponse_Stdout:
			gotOut.Write(ev.Stdout)
		case *computev1.ExecSandboxResponse_Stderr:
			gotErr.Write(ev.Stderr)
		case *computev1.ExecSandboxResponse_Exit:
			gotExit = ev.Exit
		}
	}
	require.NoError(t, fgStream.Err())
	require.NoError(t, fgStream.Close())
	require.NotNil(t, gotStarted)
	require.Equal(t, "proc-fg-1", gotStarted.GetProcId())
	require.Equal(t, "hello stdout\n", gotOut.String())
	require.Equal(t, "hello stderr\n", gotErr.String())
	require.NotNil(t, gotExit)
	require.True(t, gotExit.GetExited())

	bgStartStream, err := client.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId:  "sb-1",
		Command:    []string{"sleep", "10"},
		Background: true,
	}))
	require.NoError(t, err)
	require.True(t, bgStartStream.Receive())
	require.Equal(t, "proc-bg-1", bgStartStream.Msg().GetStarted().GetProcId())
	require.Equal(t, int32(4242), bgStartStream.Msg().GetStarted().GetPid())
	require.False(t, bgStartStream.Receive())
	require.NoError(t, bgStartStream.Err())
	require.NoError(t, bgStartStream.Close())

	ptyConnStream, err := client.ConnectSandboxProcess(context.Background(), connect.NewRequest(&computev1.ConnectSandboxProcessRequest{
		SandboxId: "sb-1",
		ProcId:    "pty-1",
	}))
	require.NoError(t, err)
	require.False(t, ptyConnStream.Receive())
	require.Error(t, ptyConnStream.Err())
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(ptyConnStream.Err()))
	require.Contains(t, ptyConnStream.Err().Error(), "PTYSandbox")
	require.NoError(t, ptyConnStream.Close())

	fgConnStream, err := client.ConnectSandboxProcess(context.Background(), connect.NewRequest(&computev1.ConnectSandboxProcessRequest{
		SandboxId: "sb-1",
		ProcId:    "proc-fg-1",
	}))
	require.NoError(t, err)
	require.False(t, fgConnStream.Receive())
	require.Error(t, fgConnStream.Err())
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(fgConnStream.Err()))
	require.Contains(t, fgConnStream.Err().Error(), "background=true")
	require.NoError(t, fgConnStream.Close())

	bgConnStream, err := client.ConnectSandboxProcess(context.Background(), connect.NewRequest(&computev1.ConnectSandboxProcessRequest{
		SandboxId: "sb-1",
		ProcId:    "proc-bg-1",
	}))
	require.NoError(t, err)
	var bgLogs bytes.Buffer
	var bgExit *computev1.ProcessExit
	for bgConnStream.Receive() {
		switch ev := bgConnStream.Msg().GetEvent().(type) {
		case *computev1.ConnectSandboxProcessResponse_Stdout:
			bgLogs.Write(ev.Stdout)
		case *computev1.ConnectSandboxProcessResponse_Exit:
			bgExit = ev.Exit
		}
	}
	require.NoError(t, bgConnStream.Err())
	require.NoError(t, bgConnStream.Close())
	require.Equal(t, "bg-log-line\n", bgLogs.String())
	require.NotNil(t, bgExit)
	require.Equal(t, int32(7), bgExit.GetExitCode())

	watchStream, err := client.WatchSandboxFiles(context.Background(), connect.NewRequest(&computev1.WatchSandboxFilesRequest{
		SandboxId: "sb-1",
		Path:      "/workspace",
		MaxQueue:  64,
	}))
	require.NoError(t, err)
	var watchOps []string
	for watchStream.Receive() {
		watchOps = append(watchOps, watchStream.Msg().GetOp())
	}
	require.NoError(t, watchStream.Err())
	require.NoError(t, watchStream.Close())
	require.Equal(t, []string{"create", "write"}, watchOps)

	_, err = client.WriteSandboxProcessStdin(context.Background(), connect.NewRequest(&computev1.WriteSandboxProcessStdinRequest{
		SandboxId: "sb-1",
		ProcId:    "proc-bg-1",
		Data:      []byte("input-bytes"),
		CloseEof:  true,
	}))
	require.NoError(t, err)

	_, err = client.KillSandboxProcess(context.Background(), connect.NewRequest(&computev1.KillSandboxProcessRequest{
		SandboxId: "sb-1",
		ProcId:    "proc-bg-1",
		Signal:    15,
	}))
	require.NoError(t, err)

	procsResp, err := client.ListSandboxProcesses(context.Background(), connect.NewRequest(&computev1.ListSandboxProcessesRequest{
		SandboxId: "sb-1",
	}))
	require.NoError(t, err)
	require.Len(t, procsResp.Msg.GetProcesses(), 3)

	stopped, err := client.StopSandbox(context.Background(), connect.NewRequest(&computev1.StopSandboxRequest{SandboxId: "sb-1"}))
	require.NoError(t, err)
	require.Equal(t, computev1.SandboxState_SANDBOX_STATE_STOPPED, stopped.Msg.GetSandbox().GetState())

	_, err = client.DeleteSandbox(context.Background(), connect.NewRequest(&computev1.DeleteSandboxRequest{SandboxId: "sb-1"}))
	require.NoError(t, err)
}

func TestC5Step35_PTYSandbox_GivenOver128KiBInputAndSecondClientTakeover_ThenStaysOpenAndEmitsTakeoverNotice(t *testing.T) {
	t.Parallel()

	backend := newFakeComputeBackend()
	backend.ptyEcho = true

	srv, err := New(Params{
		Backend:      backend,
		Auth:         config.AuthConfig{AllowInsecureLoopbackDevVal: true},
		ReadMaxBytes: 128 << 10,
	})
	require.NoError(t, err)

	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	ts, httpCli := newH2CTestServer(t, mux)
	client := computev1connect.NewComputeServiceClient(httpCli, ts.URL)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()
	stream1 := client.PTYSandbox(ctx1)
	require.NoError(t, stream1.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Spawn{
			Spawn: &computev1.PTYSpawnInit{
				SandboxId: "sb-pty",
				Command:   []string{"/bin/sh"},
				Cols:      80,
				Rows:      24,
			},
		},
	}))

	ready1, err := stream1.Receive()
	require.NoError(t, err)
	require.NotNil(t, ready1.GetReady())
	ptyID := ready1.GetReady().GetPtyId()
	sess1ID := ready1.GetReady().GetSessionId()
	require.Equal(t, "pty-1", ptyID)

	chunk := bytes.Repeat([]byte("X"), 8192)
	const totalChunks = 24
	const totalBytes = totalChunks * 8192

	recvDone := make(chan int, 1)
	go func() {
		total := 0
		for total < totalBytes {
			msg, rErr := stream1.Receive()
			if rErr != nil {
				recvDone <- total
				return
			}
			total += len(msg.GetOutput())
		}
		recvDone <- total
	}()

	for range totalChunks {
		require.NoError(t, stream1.Send(&computev1.PTYSandboxRequest{
			Event: &computev1.PTYSandboxRequest_Stdin{Stdin: chunk},
		}))
	}

	select {
	case gotBytes := <-recvDone:
		require.Equal(t, totalBytes, gotBytes, "PTYSandbox must stream >128KiB cumulative input without MaxBytesHandler abort")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for >128KiB PTY echo")
	}

	require.NoError(t, stream1.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Resize{
			Resize: &computev1.PTYResize{Cols: 120, Rows: 40},
		},
	}))

	takeoverCh := make(chan *computev1.PTYTakeoverNotice, 1)
	stream1End := make(chan error, 1)
	go func() {
		for {
			msg, rErr := stream1.Receive()
			if rErr != nil {
				stream1End <- rErr
				return
			}
			if notice := msg.GetTakeover(); notice != nil {
				takeoverCh <- notice
			}
		}
	}()

	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	stream2 := client.PTYSandbox(ctx2)
	require.NoError(t, stream2.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Attach{
			Attach: &computev1.PTYAttachInit{
				SandboxId:        "sb-pty",
				PtyId:            ptyID,
				ReplayScrollback: true,
			},
		},
	}))

	select {
	case notice := <-takeoverCh:
		require.Equal(t, ptyID, notice.GetPtyId())
		require.Equal(t, sess1ID, notice.GetPreviousSessionId())
		require.NotEmpty(t, notice.GetReason())
	case <-time.After(5 * time.Second):
		t.Fatal("prior PTY client did not receive explicit takeover notice")
	}

	select {
	case endErr := <-stream1End:
		require.ErrorIs(t, endErr, io.EOF)
	case <-time.After(5 * time.Second):
		t.Fatal("prior PTY client stream did not close cleanly after takeover notice")
	}

	ready2, err := stream2.Receive()
	require.NoError(t, err)
	require.Equal(t, ptyID, ready2.GetReady().GetPtyId())
	require.NotEqual(t, sess1ID, ready2.GetReady().GetSessionId())

	require.NoError(t, stream2.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Detach{Detach: &computev1.PTYDetach{}},
	}))
	require.NoError(t, stream2.CloseRequest())
	_, end2Err := stream2.Receive()
	require.ErrorIs(t, end2Err, io.EOF)
}

func TestC5Step35_PTYSandbox_GivenActiveStreamingOutputDuringTakeover_ThenDrainsOutputBeforeTakeoverAsFinalFrame(t *testing.T) {
	t.Parallel()

	backend := newFakeComputeBackend()
	srv, err := New(Params{
		Backend: backend,
		Auth:    config.AuthConfig{AllowInsecureLoopbackDevVal: true},
	})
	require.NoError(t, err)

	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	ts, httpCli := newH2CTestServer(t, mux)
	client := computev1connect.NewComputeServiceClient(httpCli, ts.URL)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()
	stream1 := client.PTYSandbox(ctx1)
	require.NoError(t, stream1.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Spawn{
			Spawn: &computev1.PTYSpawnInit{
				SandboxId: "sb-pty-active",
				Command:   []string{"yes"},
				Cols:      80,
				Rows:      24,
			},
		},
	}))

	ready1, err := stream1.Receive()
	require.NoError(t, err)
	ptyID := ready1.GetReady().GetPtyId()
	sess1ID := ready1.GetReady().GetSessionId()

	backend.ptySessionsMu.Lock()
	guestOut := backend.ptyGuestOut[sess1ID]
	backend.ptySessionsMu.Unlock()
	require.NotNil(t, guestOut)

	stopFlood := make(chan struct{})
	floodDone := make(chan struct{})
	go func() {
		defer close(floodDone)
		payload := bytes.Repeat([]byte("A"), 1024)
		for {
			select {
			case <-stopFlood:
				return
			default:
			}
			if _, wErr := guestOut.WriteContext(ctx1, payload); wErr != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(stopFlood)
		<-floodDone
	})

	firstOutSeen := make(chan struct{}, 1)
	type streamResult struct {
		sawTakeover      bool
		framesAfterTake  int
		outputBeforeTake int
		finalErr         error
	}
	resCh := make(chan streamResult, 1)
	go func() {
		var res streamResult
		for {
			msg, rErr := stream1.Receive()
			if rErr != nil {
				res.finalErr = rErr
				resCh <- res
				return
			}
			if res.sawTakeover {
				res.framesAfterTake++
				continue
			}
			if msg.GetTakeover() != nil {
				res.sawTakeover = true
				continue
			}
			if len(msg.GetOutput()) > 0 {
				res.outputBeforeTake++
				select {
				case firstOutSeen <- struct{}{}:
				default:
				}
			}
		}
	}()

	select {
	case <-firstOutSeen:
	case <-time.After(3 * time.Second):
		t.Fatal("did not observe active PTY output before takeover")
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	stream2 := client.PTYSandbox(ctx2)
	require.NoError(t, stream2.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Attach{
			Attach: &computev1.PTYAttachInit{
				SandboxId: "sb-pty-active",
				PtyId:     ptyID,
			},
		},
	}))

	ready2, err := stream2.Receive()
	require.NoError(t, err)
	require.Equal(t, ptyID, ready2.GetReady().GetPtyId())

	select {
	case res := <-resCh:
		require.True(t, res.sawTakeover, "prior client must receive PTYTakeoverNotice")
		require.Positive(t, res.outputBeforeTake, "prior client must have observed active output before takeover")
		require.Equal(t, 0, res.framesAfterTake, "PTYTakeoverNotice must be the final frame before EOF")
		require.ErrorIs(t, res.finalErr, io.EOF)
	case <-time.After(5 * time.Second):
		t.Fatal("prior client stream did not finish cleanly after takeover")
	}

	require.NoError(t, stream2.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Detach{Detach: &computev1.PTYDetach{}},
	}))
	require.NoError(t, stream2.CloseRequest())
	_, end2Err := stream2.Receive()
	require.ErrorIs(t, end2Err, io.EOF)
}
