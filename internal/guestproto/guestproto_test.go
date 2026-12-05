package guestproto

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestC4Step27_GuestProto_GivenVsockPorts_WhenValidated_ThenEnforcesPrivilegedRangeBelow1024(t *testing.T) {
	require.Less(t, DefaultControlPort, uint32(1024))
	require.Less(t, DefaultDataPort, uint32(1024))
	require.NotEqual(t, DefaultControlPort, DefaultDataPort)

	require.NoError(t, ValidatePrivilegedPort(1))
	require.NoError(t, ValidatePrivilegedPort(DefaultControlPort))
	require.NoError(t, ValidatePrivilegedPort(DefaultDataPort))
	require.NoError(t, ValidatePrivilegedPort(1023))

	require.ErrorIs(t, ValidatePrivilegedPort(0), ErrUnprivilegedPort)
	require.ErrorIs(t, ValidatePrivilegedPort(1024), ErrUnprivilegedPort)
	require.ErrorIs(t, ValidatePrivilegedPort(5000), ErrUnprivilegedPort)
}

func TestC4Step27_GuestProto_GivenCodec_WhenEncodingDecodingAndExceedingCap_ThenEnforcesHardFrameLimit(t *testing.T) {
	codec := NewCodec(MaxFrameBytes)

	var buf bytes.Buffer
	want := Frame{
		Version:  ProtocolVersion,
		Type:     FrameData,
		Flags:    7,
		StreamID: 42,
		Payload:  []byte("hello-guestproto"),
	}
	require.NoError(t, codec.WriteFrame(&buf, want))

	got, err := codec.ReadFrame(&buf)
	require.NoError(t, err)
	require.Equal(t, want, got)

	oversized := Frame{
		Version:  ProtocolVersion,
		Type:     FrameData,
		StreamID: 99,
		Payload:  make([]byte, MaxFrameBytes+1),
	}
	require.ErrorIs(t, codec.WriteFrame(&buf, oversized), ErrFrameTooLarge)

	var fakeHeader [HeaderSize]byte
	fakeHeader[0] = 'B'
	fakeHeader[1] = 'G'
	fakeHeader[2] = ProtocolVersion
	fakeHeader[3] = byte(FrameData)
	binary.BigEndian.PutUint64(fakeHeader[8:16], 100)
	binary.BigEndian.PutUint32(fakeHeader[16:20], uint32(MaxFrameBytes+1))

	_, err = codec.ReadFrame(bytes.NewReader(fakeHeader[:]))
	require.ErrorIs(t, err, ErrFrameTooLarge)
}

func shortUnixDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "gp-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestC4Step27_GuestProto_GivenFirecrackerHybridVsock_WhenHandshaking_ThenConnectsPrivilegedPortAndRejectsUnprivileged(t *testing.T) {
	sockPath := filepath.Join(shortUnixDir(t), "v.sock")
	ln, err := net.Listen("unix", sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	acceptedPort := make(chan uint32, 1)
	go func() {
		conn, aErr := ln.Accept()
		if aErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		port, hErr := AcceptHybridVsock(conn)
		if hErr == nil {
			acceptedPort <- port
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = DialHybridVsock(ctx, sockPath, 1024)
	require.ErrorIs(t, err, ErrUnprivilegedPort)

	conn, err := DialHybridVsock(ctx, sockPath, DefaultControlPort)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	select {
	case port := <-acceptedPort:
		require.Equal(t, DefaultControlPort, port)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for hybrid vsock accept")
	}
}

func TestC4Step29_DepGuard_GuestProtoIsPureStdlibWithZeroForbiddenDependencies(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "github.com/starsrc/bowl/internal/guestproto")
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOOS=linux", "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go list failed: %s", string(out))

	var nonStdlib []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" || pkg == "github.com/starsrc/bowl/internal/guestproto" {
			continue
		}
		nonStdlib = append(nonStdlib, pkg)
	}
	require.Empty(t, nonStdlib, "internal/guestproto must be pure stdlib with zero third-party or internal module dependencies")
}

func TestC4Step27_GuestProto_GivenSaturatedDataStream_WhenPriorityControlRPCsRun_ThenNeverHOLBlocksAndEnforcesFlowControlWindow(t *testing.T) {
	ctrlClientConn, ctrlServerConn := net.Pipe()
	dataClientConn, dataServerConn := net.Pipe()
	t.Cleanup(func() {
		_ = ctrlClientConn.Close()
		_ = ctrlServerConn.Close()
		_ = dataClientConn.Close()
		_ = dataServerConn.Close()
	})

	ctrlSrv := NewControlServer(func(_ context.Context, method string, _ json.RawMessage) (any, error) {
		switch method {
		case MethodPing:
			return PingResponse{PID: 1, Ready: true}, nil
		case MethodProcKill:
			return ProcKillResponse{Signaled: true}, nil
		case MethodPTYResize:
			return PTYResizeResponse{Resized: true}, nil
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

	windowBytes := 4096
	serverData := NewDataMux(dataServerConn, DataMuxOptions{
		MaxFrameBytes:   1024,
		InitialWindow:   windowBytes,
		MaxStreamBuffer: windowBytes,
	})
	defer func() { _ = serverData.Close() }()

	client := NewClient(ctrlClientConn, dataClientConn, ClientOptions{
		Data: DataMuxOptions{
			MaxFrameBytes:   1024,
			InitialWindow:   windowBytes,
			MaxStreamBuffer: windowBytes,
		},
	})
	defer func() { _ = client.Close() }()

	floodStreamSrv := serverData.OpenStream(1)
	floodStreamCli := client.OpenDataStream(1)

	totalFlood := bytes.Repeat([]byte("A"), windowBytes*4)
	writeDone := make(chan error, 1)
	go func() {
		_, wErr := floodStreamSrv.WriteContext(srvCtx, totalFlood)
		if wErr != nil {
			writeDone <- wErr
			return
		}
		writeDone <- floodStreamSrv.CloseWrite()
	}()

	require.Eventually(t, func() bool {
		return floodStreamCli.BufferedBytes() == windowBytes && floodStreamSrv.AvailableWindow() == 0
	}, 2*time.Second, 10*time.Millisecond, "sender must block at bounded window without OOMing receiver")

	select {
	case err := <-writeDone:
		t.Fatalf("flood writer unexpectedly completed before consumer drained buffer: %v", err)
	case <-time.After(40 * time.Millisecond):
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	pong, err := client.Ping(ctx)
	require.NoError(t, err)
	require.True(t, pong.Ready)
	require.Equal(t, 1, pong.PID)

	require.NoError(t, client.ProcKill(ctx, ProcKillRequest{ProcID: "proc-1", Signal: 9}))
	require.NoError(t, client.PTYResize(ctx, PTYResizeRequest{PTYID: "pty-1", Cols: 120, Rows: 40}))

	otherSrv := serverData.OpenStream(2)
	otherCli := client.OpenDataStream(2)
	_, err = otherSrv.WriteContext(ctx, []byte("stream-2-unblocked"))
	require.NoError(t, err)
	require.NoError(t, otherSrv.CloseWrite())
	gotOther, err := io.ReadAll(otherCli)
	require.NoError(t, err)
	require.Equal(t, "stream-2-unblocked", string(gotOther))

	gotFlood, err := io.ReadAll(floodStreamCli)
	require.NoError(t, err)
	require.Equal(t, totalFlood, gotFlood)

	select {
	case wErr := <-writeDone:
		require.NoError(t, wErr)
	case <-time.After(2 * time.Second):
		t.Fatal("flood writer did not complete after consumer drained stream")
	}

	shutResp, err := client.Shutdown(ctx, ShutdownRequest{TimeoutMillis: 500})
	require.NoError(t, err)
	require.True(t, shutResp.Accepted)
}

func TestC4Step27_GuestProto_GivenPeerExceedingStreamBufferCap_WhenSendingUncreditedData_ThenResetsStreamWithoutOOM(t *testing.T) {
	peerConn, muxConn := net.Pipe()
	t.Cleanup(func() {
		_ = peerConn.Close()
		_ = muxConn.Close()
	})

	maxBuf := 2048
	mux := NewDataMux(muxConn, DataMuxOptions{
		MaxFrameBytes:   1024,
		InitialWindow:   maxBuf,
		MaxStreamBuffer: maxBuf,
	})
	defer func() { _ = mux.Close() }()

	stream := mux.OpenStream(7)
	codec := NewCodec(1024)

	chunk := bytes.Repeat([]byte("X"), 1024)
	require.NoError(t, codec.WriteFrame(peerConn, Frame{Type: FrameData, StreamID: 7, Payload: chunk}))
	require.NoError(t, codec.WriteFrame(peerConn, Frame{Type: FrameData, StreamID: 7, Payload: chunk}))
	require.NoError(t, codec.WriteFrame(peerConn, Frame{Type: FrameData, StreamID: 7, Payload: []byte("overflow")}))

	_ = peerConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resetFrame, err := codec.ReadFrame(peerConn)
	require.NoError(t, err)
	require.Equal(t, FrameStreamReset, resetFrame.Type)
	require.Equal(t, uint64(7), resetFrame.StreamID)
	require.LessOrEqual(t, stream.BufferedBytes(), maxBuf)

	buf := make([]byte, 4096)
	_, readErr := stream.Read(buf)
	require.ErrorIs(t, readErr, ErrStreamReset)
}
