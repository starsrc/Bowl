package guestproto

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestStreamConnPair(t *testing.T, opts DataMuxOptions) (*StreamConn, *Stream, func()) {
	t.Helper()
	clientPipe, serverPipe := net.Pipe()
	clientMux := NewDataMux(clientPipe, opts)
	serverMux := NewDataMux(serverPipe, opts)
	clientStream := clientMux.OpenStream(11)
	serverStream := serverMux.OpenStream(11)
	conn := NewStreamConn(clientStream, nil, nil)
	cleanup := func() {
		_ = conn.Close()
		_ = serverStream.Close()
		_ = clientMux.Close()
		_ = serverMux.Close()
		_ = clientPipe.Close()
		_ = serverPipe.Close()
	}
	return conn, serverStream, cleanup
}

func TestC9Slice2Step68_GuestProto_GivenPreviewDial_WhenRoundTrippingEchoAndHalfClose_ThenTransfersFullDuplexAndPropagatesEOF(t *testing.T) {
	ctrlCli, ctrlSrv := net.Pipe()
	dataCli, dataSrv := net.Pipe()
	t.Cleanup(func() {
		_ = ctrlCli.Close()
		_ = ctrlSrv.Close()
		_ = dataCli.Close()
		_ = dataSrv.Close()
	})

	serverMux := NewDataMux(dataSrv, DataMuxOptions{})
	defer func() { _ = serverMux.Close() }()

	var gotReq PreviewDialRequest
	echoDone := make(chan error, 1)
	ctrlServer := NewControlServer(func(_ context.Context, method string, params json.RawMessage) (any, error) {
		if method != MethodPreviewDial {
			return nil, ErrMethodNotFound
		}
		if err := json.Unmarshal(params, &gotReq); err != nil {
			return nil, err
		}
		const streamID uint64 = 77
		s := serverMux.OpenStream(streamID)
		go func() {
			defer func() { _ = s.CloseWrite() }()
			payload, rErr := io.ReadAll(s)
			if rErr != nil {
				echoDone <- rErr
				return
			}
			_, wErr := s.Write(append([]byte("echo:"), payload...))
			echoDone <- wErr
		}()
		return PreviewDialResponse{StreamID: streamID}, nil
	}, ControlServerOptions{})

	srvCtx := t.Context()
	go func() {
		_ = ctrlServer.ServeConn(srvCtx, ctrlSrv)
	}()

	client := NewClient(ctrlCli, dataCli, ClientOptions{})
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := client.PreviewDial(ctx, 0)
	require.ErrorIs(t, err, ErrInvalidPreviewPort)

	conn, err := client.PreviewDial(ctx, 8080)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	sc, ok := conn.(*StreamConn)
	require.True(t, ok)
	require.Equal(t, uint16(8080), gotReq.Port)
	require.NotNil(t, sc.LocalAddr())
	require.NotNil(t, sc.RemoteAddr())
	require.Equal(t, "127.0.0.1:8080", sc.RemoteAddr().String())

	n, err := sc.Write([]byte("hello-preview"))
	require.NoError(t, err)
	require.Equal(t, len("hello-preview"), n)
	require.NoError(t, sc.CloseWrite())

	got, err := io.ReadAll(sc)
	require.NoError(t, err)
	require.Equal(t, "echo:hello-preview", string(got))

	select {
	case echoErr := <-echoDone:
		require.NoError(t, echoErr)
	case <-time.After(2 * time.Second):
		t.Fatal("server echo goroutine did not finish after half-close")
	}
}

func TestC9Slice2Step68_GuestProto_GivenStreamConn_WhenPeerOrLocalResets_ThenReturnsStreamResetError(t *testing.T) {
	conn, serverStream, cleanup := newTestStreamConnPair(t, DataMuxOptions{})
	defer cleanup()

	require.NoError(t, serverStream.Reset("upstream_down"))

	buf := make([]byte, 64)
	_, err := conn.Read(buf)
	require.ErrorIs(t, err, ErrStreamReset)

	conn2, serverStream2, cleanup2 := newTestStreamConnPair(t, DataMuxOptions{})
	defer cleanup2()

	require.NoError(t, conn2.Reset("client_abort"))

	_, err = serverStream2.Read(buf)
	require.ErrorIs(t, err, ErrStreamReset)
}

func TestC9Slice2Step68_GuestProto_GivenStreamConn_WhenReadDeadlineExpiresOrUpdated_ThenEnforcesTimeoutAndClearsCleanly(t *testing.T) {
	conn, serverStream, cleanup := newTestStreamConnPair(t, DataMuxOptions{})
	defer cleanup()

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(-10*time.Millisecond)))
	buf := make([]byte, 32)
	_, err := conn.Read(buf)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	netErr, ok := errors.AsType[net.Error](err)
	require.True(t, ok)
	require.True(t, netErr.Timeout())

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(40*time.Millisecond)))
	_, err = conn.Read(buf)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)

	require.NoError(t, conn.SetReadDeadline(time.Time{}))
	readErrCh := make(chan error, 1)
	go func() {
		_, rErr := conn.Read(buf)
		readErrCh <- rErr
	}()
	time.Sleep(15 * time.Millisecond)
	require.NoError(t, conn.SetReadDeadline(time.Now()))

	select {
	case rErr := <-readErrCh:
		require.ErrorIs(t, rErr, os.ErrDeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("blocked Read did not unblock when SetReadDeadline(now) was called")
	}

	require.NoError(t, conn.SetReadDeadline(time.Time{}))
	_, err = serverStream.Write([]byte("after-clear"))
	require.NoError(t, err)
	n, err := conn.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "after-clear", string(buf[:n]))
}

func TestC9Slice2Step68_GuestProto_GivenStreamConnWithSaturatedWindow_WhenWriteDeadlineExpires_ThenReturnsDeadlineExceeded(t *testing.T) {
	const window = 1024
	conn, serverStream, cleanup := newTestStreamConnPair(t, DataMuxOptions{
		MaxFrameBytes:   512,
		InitialWindow:   window,
		MaxStreamBuffer: window,
	})
	defer cleanup()

	fill := bytes.Repeat([]byte("W"), window)
	n, err := conn.Write(fill)
	require.NoError(t, err)
	require.Equal(t, window, n)

	require.NoError(t, conn.SetWriteDeadline(time.Now().Add(40*time.Millisecond)))
	_, err = conn.Write([]byte("blocked"))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	netErr, ok := errors.AsType[net.Error](err)
	require.True(t, ok)
	require.True(t, netErr.Timeout())

	require.NoError(t, conn.SetDeadline(time.Time{}))
	drained := make([]byte, window)
	_, err = io.ReadFull(serverStream, drained)
	require.NoError(t, err)

	n, err = conn.Write([]byte("resumed"))
	require.NoError(t, err)
	require.Equal(t, len("resumed"), n)

	got := make([]byte, len("resumed"))
	_, err = io.ReadFull(serverStream, got)
	require.NoError(t, err)
	require.Equal(t, "resumed", string(got))
}
