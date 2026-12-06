package egress_test

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/egress"
)

func TestC9Step67_EventChannel_GivenBidirectionalCanaryAndHITL_ThenRoutesAlertsApprovalsDenialsAndTimeouts(t *testing.T) {
	require.Equal(t, 8, egress.ChildFDEvent)

	childConn, parentConn := net.Pipe()
	canaryCh := make(chan egress.CanaryLeakEvent, 4)
	var hitlMode atomic.Value
	hitlMode.Store("approve")

	srv := egress.NewEventServer(egress.EventServerOptions{
		OnCanaryLeak: func(ev egress.CanaryLeakEvent) {
			canaryCh <- ev
		},
		OnHITLRequest: func(ctx context.Context, req egress.HITLRequest) (egress.HITLDecision, error) {
			mode, _ := hitlMode.Load().(string)
			switch mode {
			case "approve":
				return egress.HITLDecision{Approved: true, Reason: "operator approved " + req.TargetHost}, nil
			case "deny":
				return egress.HITLDecision{Approved: false, Reason: "operator denied"}, nil
			case "hang":
				<-ctx.Done()
				return egress.HITLDecision{}, ctx.Err()
			default:
				return egress.HITLDecision{Approved: false}, nil
			}
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- srv.ServeConn(ctx, parentConn)
	}()

	client := egress.NewEventClient(childConn)
	defer func() {
		_ = client.Close()
		cancel()
		_ = parentConn.Close()
		require.NoError(t, <-srvDone)
	}()

	client.EmitCanaryLeak(egress.CanaryLeakEvent{
		SandboxInstanceUID: "sb-ev-1",
		Generation:         3,
		SecretName:         "tripwire",
		TargetHost:         "exfil.example.com",
		Timestamp:          time.Now().UTC(),
	})

	select {
	case got := <-canaryCh:
		require.Equal(t, "sb-ev-1", got.SandboxInstanceUID)
		require.Equal(t, uint64(3), got.Generation)
		require.Equal(t, "tripwire", got.SecretName)
		require.Equal(t, "exfil.example.com", got.TargetHost)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canary leak event")
	}

	decApprove, err := client.RequestHITL(ctx, egress.HITLRequest{
		SandboxInstanceUID: "sb-ev-1",
		Generation:         3,
		TargetHost:         "api.stripe.com",
		Port:               443,
		Method:             http.MethodPost,
		Path:               "/v1/charges",
	})
	require.NoError(t, err)
	require.True(t, decApprove.Approved)
	require.Contains(t, decApprove.Reason, "api.stripe.com")

	hitlMode.Store("deny")
	decDeny, err := client.RequestHITL(ctx, egress.HITLRequest{
		SandboxInstanceUID: "sb-ev-1",
		Generation:         3,
		TargetHost:         "api.stripe.com",
	})
	require.NoError(t, err)
	require.False(t, decDeny.Approved)
	require.Equal(t, "operator denied", decDeny.Reason)

	hitlMode.Store("hang")
	shortCtx, shortCancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer shortCancel()
	_, err = client.RequestHITL(shortCtx, egress.HITLRequest{
		SandboxInstanceUID: "sb-ev-1",
		Generation:         3,
		TargetHost:         "slow.example.com",
	})
	require.ErrorIs(t, err, egress.ErrHITLTimeout)
}

func TestC9Step67_EventServer_GivenNilHITLCallback_ThenFailsClosedWithDefaultDeny(t *testing.T) {
	childConn, parentConn := net.Pipe()
	srv := egress.NewEventServer(egress.EventServerOptions{})

	ctx, cancel := context.WithCancel(context.Background())
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- srv.ServeConn(ctx, parentConn)
	}()

	client := egress.NewEventClient(childConn)
	defer func() {
		_ = client.Close()
		cancel()
		_ = parentConn.Close()
		require.NoError(t, <-srvDone)
	}()

	dec, err := client.RequestHITL(ctx, egress.HITLRequest{
		SandboxInstanceUID: "sb-default-deny",
		Generation:         1,
		TargetHost:         "payments.example.com",
	})
	require.NoError(t, err)
	require.False(t, dec.Approved)
}

func TestC9Step67_MITMAndSupervisor_GivenCanaryAndHITLDenyWaitApproveTimeout_ThenEnforcesEndToEnd(t *testing.T) {
	mitmCA, err := egress.NewEphemeralCA()
	require.NoError(t, err)
	upstreamCA, err := egress.NewEphemeralCA()
	require.NoError(t, err)

	upstreamAddr, stopUpstream := startMockHTTPSUpstream(t, upstreamCA, "pay.example.com", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("payment-accepted"))
	}))
	defer stopUpstream()

	canaryCh := make(chan egress.CanaryLeakEvent, 4)
	var hitlBehavior atomic.Value
	hitlBehavior.Store("approve")

	type wiredChild struct {
		proc        *fakeChildProc
		eventClient *egress.EventClient
		eventParent net.Conn
	}
	var (
		mu       sync.Mutex
		children []*wiredChild
		nextPID  atomic.Int32
	)
	nextPID.Store(6000)

	sup, err := egress.NewSupervisor(egress.SupervisorConfig{
		EgressUID:       65532,
		EgressGID:       65532,
		InitialBackoff:  15 * time.Millisecond,
		MaxBackoff:      60 * time.Millisecond,
		ShutdownTimeout: 2 * time.Second,
		CA:              mitmCA,
		OnCanaryLeak: func(ev egress.CanaryLeakEvent) {
			canaryCh <- ev
		},
		OnHITLRequest: func(ctx context.Context, _ egress.HITLRequest) (egress.HITLDecision, error) {
			mode, _ := hitlBehavior.Load().(string)
			switch mode {
			case "approve":
				return egress.HITLDecision{Approved: true, Reason: "approved"}, nil
			case "deny":
				return egress.HITLDecision{Approved: false, Reason: "rejected"}, nil
			case "timeout":
				<-ctx.Done()
				return egress.HITLDecision{}, ctx.Err()
			default:
				return egress.HITLDecision{Approved: false}, nil
			}
		},
		SpawnWithEventsFunc: func(_ context.Context) (egress.ChildProcess, net.Conn, net.Conn, error) {
			ipcParent, ipcChild := net.Pipe()
			evParent, evChild := net.Pipe()
			table := egress.NewSlotTable(egress.SlotTableOptions{})
			ipcCtx, ipcCancel := context.WithCancel(context.Background())
			srv := egress.NewIPCServer(table)
			go func() {
				_ = srv.ServeConn(ipcCtx, ipcChild)
			}()
			evClient := egress.NewEventClient(evChild)
			proc := &fakeChildProc{
				pid:        int(nextPID.Add(1)),
				table:      table,
				ipcCancel:  ipcCancel,
				serverConn: ipcChild,
				exitCh:     make(chan error, 1),
			}
			mu.Lock()
			children = append(children, &wiredChild{
				proc:        proc,
				eventClient: evClient,
				eventParent: evParent,
			})
			mu.Unlock()
			return proc, ipcParent, evParent, nil
		},
	})
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, sup.Start(ctx))
	defer func() {
		mu.Lock()
		for _, ch := range children {
			_ = ch.eventClient.Close()
		}
		mu.Unlock()
		closeCtx, closeCancel := context.WithTimeout(ctx, 2*time.Second)
		defer closeCancel()
		require.NoError(t, sup.Close(closeCtx))
	}()

	require.NoError(t, sup.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           "100.64.0.30",
		SandboxInstanceUID: "sb-hitl-wait",
		Generation:         1,
		MITMEnabled:        true,
		Secrets: []egress.SlotSecretBinding{
			{
				Name:        "canary_token",
				Placeholder: "bowl_canary_e2e_alert",
				IsCanary:    true,
			},
		},
		HITLRules: []egress.HITLRule{
			{
				DomainPatterns: []string{"pay.example.com"},
				Action:         egress.HITLActionWait,
				Timeout:        120 * time.Millisecond,
			},
		},
	}))
	require.NoError(t, sup.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           "100.64.0.31",
		SandboxInstanceUID: "sb-hitl-deny",
		Generation:         1,
		MITMEnabled:        true,
		HITLRules: []egress.HITLRule{
			{
				DomainPatterns: []string{"pay.example.com"},
				Action:         egress.HITLActionDeny,
			},
		},
	}))

	mu.Lock()
	child0 := children[0]
	mu.Unlock()

	handler := egress.NewMITMConnHandler(egress.MITMHandlerOptions{
		CASource:          child0.proc.table.CA,
		UpstreamTLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: upstreamCA.CertPool()},
		Events:            child0.eventClient,
	})
	dialer := egress.UpstreamDialerFunc(func(dCtx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(dCtx, network, upstreamAddr)
	})

	var peerSlot atomic.Value
	peerSlot.Store(netip.MustParseAddrPort("100.64.0.30:55000"))

	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = proxyLn.Close() }()

	proxy := egress.NewTCPProxy(egress.TCPProxyOptions{
		Slots:       child0.proc.table,
		Dialer:      dialer,
		ConnHandler: handler,
		PeerAddrFunc: func(_ net.Conn) (netip.AddrPort, error) {
			v, _ := peerSlot.Load().(netip.AddrPort)
			return v, nil
		},
		OrigDstFunc: func(_ net.Conn) (netip.AddrPort, error) {
			return netip.MustParseAddrPort("198.51.100.60:443"), nil
		},
		SniffTimeout: 100 * time.Millisecond,
	})

	proxyCtx, proxyCancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- proxy.Serve(proxyCtx, proxyLn)
	}()
	defer func() {
		proxyCancel()
		_ = proxyLn.Close()
		require.NoError(t, <-serveDone)
	}()

	doReq := func(extraHeader string) *http.Response {
		c := &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion: tls.VersionTLS12,
					RootCAs:    mitmCA.CertPool(),
					ServerName: "pay.example.com",
				},
				DialContext: func(dCtx context.Context, network, _ string) (net.Conn, error) {
					var d net.Dialer
					return d.DialContext(dCtx, network, proxyLn.Addr().String())
				},
			},
		}
		defer c.CloseIdleConnections()
		req, rErr := http.NewRequestWithContext(ctx, http.MethodPost, "https://pay.example.com/charge", http.NoBody)
		require.NoError(t, rErr)
		if extraHeader != "" {
			req.Header.Set("X-Token", extraHeader)
		}
		resp, dErr := c.Do(req)
		require.NoError(t, dErr)
		return resp
	}

	respApproved := doReq("")
	body, err := io.ReadAll(respApproved.Body)
	require.NoError(t, err)
	_ = respApproved.Body.Close()
	require.Equal(t, http.StatusOK, respApproved.StatusCode)
	require.Equal(t, "payment-accepted", string(body))

	respCanary := doReq("bowl_canary_e2e_alert")
	require.Equal(t, http.StatusForbidden, respCanary.StatusCode)
	_ = respCanary.Body.Close()
	select {
	case ev := <-canaryCh:
		require.Equal(t, "sb-hitl-wait", ev.SandboxInstanceUID)
		require.Equal(t, "canary_token", ev.SecretName)
		require.Equal(t, "pay.example.com", ev.TargetHost)
	case <-time.After(2 * time.Second):
		t.Fatal("expected canary event on supervisor callback")
	}

	hitlBehavior.Store("deny")
	respDenied := doReq("")
	require.Equal(t, http.StatusForbidden, respDenied.StatusCode)
	_ = respDenied.Body.Close()

	hitlBehavior.Store("timeout")
	respTimeout := doReq("")
	require.Equal(t, http.StatusForbidden, respTimeout.StatusCode)
	_ = respTimeout.Body.Close()

	peerSlot.Store(netip.MustParseAddrPort("100.64.0.31:55001"))
	respImmediateDeny := doReq("")
	require.Equal(t, http.StatusForbidden, respImmediateDeny.StatusCode)
	_ = respImmediateDeny.Body.Close()

	statsWait, err := sup.GetDenialStats(ctx, "sb-hitl-wait")
	require.NoError(t, err)
	require.Len(t, statsWait, 1)
	require.Equal(t, uint64(1), statsWait[0].Counts[egress.DenialCanaryLeak])
	require.Equal(t, uint64(1), statsWait[0].Counts[egress.DenialHITLDenied])
	require.Equal(t, uint64(1), statsWait[0].Counts[egress.DenialHITLTimeout])

	statsDeny, err := sup.GetDenialStats(ctx, "sb-hitl-deny")
	require.NoError(t, err)
	require.Len(t, statsDeny, 1)
	require.Equal(t, uint64(1), statsDeny[0].Counts[egress.DenialHITLDenied])

	child0.proc.crash(os.ErrClosed)
	require.Eventually(t, func() bool {
		return sup.RestartCount() >= 1
	}, 2*time.Second, 10*time.Millisecond)

	mu.Lock()
	require.GreaterOrEqual(t, len(children), 2)
	child1 := children[1]
	mu.Unlock()

	child1.eventClient.EmitCanaryLeak(egress.CanaryLeakEvent{
		SandboxInstanceUID: "sb-after-restart",
		Generation:         2,
		SecretName:         "post_restart_canary",
		TargetHost:         "leak.example.com",
		Timestamp:          time.Now().UTC(),
	})
	select {
	case ev := <-canaryCh:
		require.Equal(t, "sb-after-restart", ev.SandboxInstanceUID)
		require.Equal(t, "post_restart_canary", ev.SecretName)
	case <-time.After(2 * time.Second):
		t.Fatal("expected canary event after child restart")
	}
}
