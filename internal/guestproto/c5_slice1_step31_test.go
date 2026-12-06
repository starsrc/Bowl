package guestproto

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestC5Step31_Client_GivenBurstProcWaitAtCap_WhenAdditionalWaitsAndControlArrive_ThenRejectsExcessAndControlRespondsUnder100ms(t *testing.T) {
	ctrlClientConn, ctrlServerConn := net.Pipe()
	dataClientConn, dataServerConn := net.Pipe()
	t.Cleanup(func() {
		_ = ctrlClientConn.Close()
		_ = ctrlServerConn.Close()
		_ = dataClientConn.Close()
		_ = dataServerConn.Close()
	})

	releaseWaits := make(chan struct{})
	var activeWaits atomic.Int32
	ctrlSrv := NewControlServer(func(ctx context.Context, method string, _ json.RawMessage) (any, error) {
		switch method {
		case MethodProcWait:
			activeWaits.Add(1)
			defer activeWaits.Add(-1)
			select {
			case <-releaseWaits:
				return ProcWaitResponse{ProcID: "p", Exited: true}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case MethodProcKill:
			return ProcKillResponse{Signaled: true}, nil
		case MethodShutdown:
			return ShutdownResponse{Accepted: true}, nil
		default:
			return nil, ErrMethodNotFound
		}
	}, ControlServerOptions{})

	srvCtx := t.Context()
	go func() {
		_ = ctrlSrv.ServeConn(srvCtx, ctrlServerConn)
	}()

	client := NewClient(ctrlClientConn, dataClientConn, ClientOptions{
		MaxConcurrentProcWaits: 64,
	})
	defer func() { _ = client.Close() }()

	capLimit := client.MaxConcurrentProcWaits()
	require.Positive(t, capLimit)
	require.Less(t, capLimit, 32)

	var wg sync.WaitGroup
	for range capLimit {
		wg.Go(func() {
			_, _ = client.ProcWait(srvCtx, ProcWaitRequest{ProcID: "p"})
		})
	}

	require.Eventually(t, func() bool {
		return int(activeWaits.Load()) == capLimit
	}, 2*time.Second, 5*time.Millisecond)

	_, err := client.ProcWait(srvCtx, ProcWaitRequest{ProcID: "overflow"})
	require.ErrorIs(t, err, ErrProcWaitLimitReached)

	startKill := time.Now()
	require.NoError(t, client.ProcKill(srvCtx, ProcKillRequest{ProcID: "p", Signal: 9}))
	require.Less(t, time.Since(startKill), 100*time.Millisecond)

	startShut := time.Now()
	shutResp, err := client.Shutdown(srvCtx, ShutdownRequest{TimeoutMillis: 100})
	require.NoError(t, err)
	require.True(t, shutResp.Accepted)
	require.Less(t, time.Since(startShut), 100*time.Millisecond)

	close(releaseWaits)
	wg.Wait()
}

func TestC5Step31_Client_GivenExecCanceledOnFullWindow_WhenHostCancels_ThenSendsStreamResetToUnblockGuestWriter(t *testing.T) {
	ctrlClientConn, ctrlServerConn := net.Pipe()
	dataClientConn, dataServerConn := net.Pipe()
	t.Cleanup(func() {
		_ = ctrlClientConn.Close()
		_ = ctrlServerConn.Close()
		_ = dataClientConn.Close()
		_ = dataServerConn.Close()
	})

	windowBytes := 2048
	serverData := NewDataMux(dataServerConn, DataMuxOptions{
		MaxFrameBytes:   1024,
		InitialWindow:   windowBytes,
		MaxStreamBuffer: windowBytes,
	})
	defer func() { _ = serverData.Close() }()

	writerErrCh := make(chan error, 1)
	writerBlocked := make(chan struct{})
	ctrlSrv := NewControlServer(func(ctx context.Context, method string, _ json.RawMessage) (any, error) {
		switch method {
		case MethodExecStart:
			outStream := serverData.OpenStream(101)
			go func() {
				payload := bytes.Repeat([]byte("Z"), windowBytes*8)
				close(writerBlocked)
				_, wErr := outStream.WriteContext(ctx, payload)
				writerErrCh <- wErr
			}()
			return ExecStartResponse{
				ProcID:         "proc-flood",
				PID:            42,
				StdoutStreamID: 101,
			}, nil
		case MethodProcWait:
			<-ctx.Done()
			return nil, ctx.Err()
		default:
			return nil, ErrMethodNotFound
		}
	}, ControlServerOptions{})

	srvCtx := t.Context()
	go func() {
		_ = ctrlSrv.ServeConn(srvCtx, ctrlServerConn)
	}()

	client := NewClient(ctrlClientConn, dataClientConn, ClientOptions{
		Data: DataMuxOptions{
			MaxFrameBytes:   1024,
			InitialWindow:   windowBytes,
			MaxStreamBuffer: windowBytes,
		},
	})
	defer func() { _ = client.Close() }()

	execCtx, cancelExec := context.WithCancel(context.Background())
	slowWriter := &blockingWriter{
		started: make(chan struct{}),
		unblock: make(chan struct{}),
	}
	execDone := make(chan error, 1)
	go func() {
		_, err := client.Exec(execCtx, ExecStartRequest{Command: []string{"yes"}}, slowWriter, io.Discard)
		execDone <- err
	}()

	<-writerBlocked
	<-slowWriter.started
	require.Eventually(t, func() bool {
		return serverData.OpenStream(101).AvailableWindow() == 0
	}, 2*time.Second, 5*time.Millisecond)

	cancelExec()
	close(slowWriter.unblock)

	select {
	case err := <-execDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("host Exec did not return after cancel")
	}

	select {
	case wErr := <-writerErrCh:
		require.ErrorIs(t, wErr, ErrStreamReset)
	case <-time.After(2 * time.Second):
		t.Fatal("guest writer stayed stalled instead of unblocking with ErrStreamReset")
	}
}

type blockingWriter struct {
	once    sync.Once
	started chan struct{}
	unblock chan struct{}
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	w.once.Do(func() {
		close(w.started)
	})
	<-w.unblock
	return len(p), nil
}
