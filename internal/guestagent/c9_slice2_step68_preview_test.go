package guestagent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/guestproto"
)

func TestC9Slice2Step68_GuestAgent_GivenInvalidPortZero_WhenPreviewDialRPCInvoked_ThenRejectsWithInvalidArgument(t *testing.T) {
	agent, err := NewAgent(AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    newFakeSysOps(),
	})
	require.NoError(t, err)
	defer func() { _ = agent.Shutdown(context.Background()) }()

	raw, err := json.Marshal(guestproto.PreviewDialRequest{Port: 0})
	require.NoError(t, err)

	_, err = agent.HandleRPC(context.Background(), guestproto.MethodPreviewDial, raw)
	require.ErrorIs(t, err, ErrInvalidArgument)
}

func TestC9Slice2Step68_GuestAgent_GivenLoopbackTCPServer_WhenPreviewDialing_ThenDialsStrictLoopbackAndBridgesFullDuplexEOFAndReset(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	_, portStr, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	portNum, err := strconv.Atoi(portStr)
	require.NoError(t, err)
	port := uint16(portNum)

	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				payload, rErr := io.ReadAll(c)
				if rErr != nil {
					return
				}
				_, _ = c.Write(append([]byte("guest-echo:"), payload...))
			}(conn)
		}
	}()

	var (
		mu         sync.Mutex
		dialedNet  string
		dialedAddr string
	)
	_, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    newFakeSysOps(),
		PreviewDialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			mu.Lock()
			dialedNet = network
			dialedAddr = addr
			mu.Unlock()
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := client.PreviewDial(ctx, port)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	mu.Lock()
	require.Equal(t, "tcp", dialedNet)
	require.Equal(t, "127.0.0.1:"+portStr, dialedAddr)
	mu.Unlock()

	sc, ok := conn.(*guestproto.StreamConn)
	require.True(t, ok)

	_, err = sc.Write([]byte("hello-loopback"))
	require.NoError(t, err)
	require.NoError(t, sc.CloseWrite())

	got, err := io.ReadAll(sc)
	require.NoError(t, err)
	require.Equal(t, "guest-echo:hello-loopback", string(got))
}

func TestC9Slice2Step68_GuestAgent_GivenMaxPreviewStreamsCap_WhenExceeded_ThenRejectsExcessAndReclaimsClosedSlots(t *testing.T) {
	require.Equal(t, 32, DefaultMaxPreviewStreams)

	var (
		mu        sync.Mutex
		peerConns []net.Conn
	)
	_, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap:         BootstrapConfig{SkipPseudoFS: true},
		SysOps:            newFakeSysOps(),
		MaxPreviewStreams: 2,
		PreviewDialer: func(_ context.Context, network, addr string) (net.Conn, error) {
			require.Equal(t, "tcp", network)
			require.Equal(t, "127.0.0.1:9090", addr)
			c1, c2 := net.Pipe()
			mu.Lock()
			peerConns = append(peerConns, c2)
			mu.Unlock()
			return c1, nil
		},
	})
	defer func() {
		mu.Lock()
		for _, pc := range peerConns {
			_ = pc.Close()
		}
		mu.Unlock()
		cleanup()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn1, err := client.PreviewDial(ctx, 9090)
	require.NoError(t, err)
	defer func() { _ = conn1.Close() }()

	conn2, err := client.PreviewDial(ctx, 9090)
	require.NoError(t, err)
	defer func() { _ = conn2.Close() }()

	_, err = client.PreviewDial(ctx, 9090)
	require.Error(t, err)
	require.Contains(t, err.Error(), ErrPreviewStreamLimitReached.Error())

	require.NoError(t, conn1.Close())
	mu.Lock()
	firstPeer := peerConns[0]
	mu.Unlock()
	_ = firstPeer.Close()

	require.Eventually(t, func() bool {
		c3, dErr := client.PreviewDial(ctx, 9090)
		if dErr != nil {
			return false
		}
		_ = c3.Close()
		return true
	}, 2*time.Second, 20*time.Millisecond)
}

func TestC9Slice2Step68_GuestAgent_GivenActivePreviewTunnels_WhenAgentShutsDown_ThenTearsDownBackendAndClientCleanly(t *testing.T) {
	var (
		backendReadErr = make(chan error, 1)
		dialed         atomic.Int32
	)
	agent, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    newFakeSysOps(),
		PreviewDialer: func(_ context.Context, _ string, _ string) (net.Conn, error) {
			dialed.Add(1)
			c1, c2 := net.Pipe()
			go func() {
				defer func() { _ = c2.Close() }()
				buf := make([]byte, 32)
				_, rErr := c2.Read(buf)
				backendReadErr <- rErr
			}()
			return c1, nil
		},
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := client.PreviewDial(ctx, 3000)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.Equal(t, int32(1), dialed.Load())

	clientReadErr := make(chan error, 1)
	go func() {
		buf := make([]byte, 32)
		_, rErr := conn.Read(buf)
		clientReadErr <- rErr
	}()

	shutResp, err := client.Shutdown(ctx, guestproto.ShutdownRequest{TimeoutMillis: 1500})
	require.NoError(t, err)
	require.True(t, shutResp.Accepted)

	select {
	case <-agent.ShutdownDone():
	case <-time.After(3 * time.Second):
		t.Fatal("agent shutdown did not complete with active preview tunnel")
	}

	select {
	case bErr := <-backendReadErr:
		require.Error(t, bErr)
	case <-time.After(time.Second):
		t.Fatal("backend loopback conn was not closed on agent shutdown")
	}

	select {
	case cErr := <-clientReadErr:
		require.Error(t, cErr)
	case <-time.After(time.Second):
		t.Fatal("client preview conn did not unblock on agent shutdown")
	}
}

type failingReadConn struct {
	net.Conn
	readErr error
}

func (c *failingReadConn) Read(_ []byte) (int, error) {
	return 0, c.readErr
}

func TestC9Slice2Step68_GuestAgent_GivenDefaultDialerAndResettingPeers_WhenBridging_ThenConnectsLoopbackAndPropagatesReset(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	_, portStr, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	portNum, err := strconv.Atoi(portStr)
	require.NoError(t, err)
	port := uint16(portNum)

	go func() {
		conn, aErr := ln.Accept()
		if aErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = io.Copy(conn, conn)
	}()

	_, defaultClient, defaultCleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    newFakeSysOps(),
	})
	defer defaultCleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	defaultConn, err := defaultClient.PreviewDial(ctx, port)
	require.NoError(t, err)
	defer func() { _ = defaultConn.Close() }()

	defaultSC, ok := defaultConn.(*guestproto.StreamConn)
	require.True(t, ok)
	_, err = defaultSC.Write([]byte("ping-default"))
	require.NoError(t, err)
	require.NoError(t, defaultSC.CloseWrite())
	gotDefault, err := io.ReadAll(defaultSC)
	require.NoError(t, err)
	require.Equal(t, "ping-default", string(gotDefault))

	var (
		backendClosed = make(chan error, 1)
		dialCount     atomic.Int32
	)
	_, resetClient, resetCleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap:         BootstrapConfig{SkipPseudoFS: true},
		SysOps:            newFakeSysOps(),
		MaxPreviewStreams: 1,
		PreviewDialer: func(_ context.Context, _ string, _ string) (net.Conn, error) {
			if dialCount.Add(1) == 1 {
				c1, c2 := net.Pipe()
				go func() {
					defer func() { _ = c2.Close() }()
					buf := make([]byte, 16)
					_, rErr := c2.Read(buf)
					backendClosed <- rErr
				}()
				return c1, nil
			}
			c1, c2 := net.Pipe()
			_ = c2.Close()
			return &failingReadConn{Conn: c1, readErr: errors.New("backend_reset")}, nil
		},
	})
	defer resetCleanup()

	c1, err := resetClient.PreviewDial(ctx, 4000)
	require.NoError(t, err)
	sc1, ok := c1.(*guestproto.StreamConn)
	require.True(t, ok)
	require.NoError(t, sc1.Reset("client_abort"))

	select {
	case bErr := <-backendClosed:
		require.Error(t, bErr)
	case <-time.After(time.Second):
		t.Fatal("backend conn was not closed after client stream reset")
	}

	var c2 net.Conn
	require.Eventually(t, func() bool {
		var dErr error
		c2, dErr = resetClient.PreviewDial(ctx, 4001)
		return dErr == nil
	}, 2*time.Second, 20*time.Millisecond)
	defer func() { _ = c2.Close() }()

	buf := make([]byte, 32)
	_, err = c2.Read(buf)
	require.ErrorIs(t, err, guestproto.ErrStreamReset)
}
