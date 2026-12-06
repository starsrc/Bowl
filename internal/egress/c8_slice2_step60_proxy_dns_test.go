package egress_test

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/egress"
)

func TestC8Step60_TCPProxy_GivenSlotsPoliciesSSRFStratumAndDeregister_ThenEnforcesAllControls(t *testing.T) {
	table := egress.NewSlotTable(egress.SlotTableOptions{})
	require.NoError(t, table.UpsertSlot(egress.SlotBinding{
		SlotIPv4:           "100.64.0.2",
		SandboxInstanceUID: "sb-tcp-1",
		Generation:         1,
		Policy: egress.Policy{
			DeniedPorts: []uint16{25},
			MaxConns:    4,
		},
	}))

	upstreamLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = upstreamLn.Close() }()

	go func() {
		for {
			c, aErr := upstreamLn.Accept()
			if aErr != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	var upstreamDialCount atomic.Int32
	dialer := egress.NewSmokescreenDialer(egress.SmokescreenDialerOptions{
		BaseDialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			upstreamDialCount.Add(1)
			var d net.Dialer
			return d.DialContext(ctx, network, upstreamLn.Addr().String())
		},
	})

	var (
		peerSlot atomic.Value
		origDst  atomic.Value
	)
	peerSlot.Store(netip.MustParseAddrPort("100.64.0.2:40000"))
	origDst.Store(netip.MustParseAddrPort("198.51.100.10:8080"))

	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = proxyLn.Close() }()

	proxy := egress.NewTCPProxy(egress.TCPProxyOptions{
		Slots:  table,
		Dialer: dialer,
		PeerAddrFunc: func(_ net.Conn) (netip.AddrPort, error) {
			v, _ := peerSlot.Load().(netip.AddrPort)
			return v, nil
		},
		OrigDstFunc: func(_ net.Conn) (netip.AddrPort, error) {
			v, _ := origDst.Load().(netip.AddrPort)
			return v, nil
		},
		SniffTimeout: 100 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- proxy.Serve(ctx, proxyLn)
	}()
	defer func() {
		cancel()
		_ = proxyLn.Close()
		require.NoError(t, <-serveDone)
	}()

	dialProxy := func() net.Conn {
		c, dErr := net.DialTimeout("tcp", proxyLn.Addr().String(), 2*time.Second)
		require.NoError(t, dErr)
		return c
	}

	cAllowed := dialProxy()
	_, err = cAllowed.Write([]byte("hello-bowl-egress"))
	require.NoError(t, err)
	buf := make([]byte, 64)
	_ = cAllowed.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := cAllowed.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "hello-bowl-egress", string(buf[:n]))
	require.NoError(t, cAllowed.Close())
	require.Equal(t, int32(1), upstreamDialCount.Load())

	cStratum := dialProxy()
	_, err = cStratum.Write([]byte(`{"id":1,"method":"mining.subscribe","params":["cpuminer"]}` + "\n"))
	require.NoError(t, err)
	_ = cStratum.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = cStratum.Read(buf)
	require.Error(t, err)
	_ = cStratum.Close()
	require.Equal(t, int32(1), upstreamDialCount.Load())

	origDst.Store(netip.MustParseAddrPort("169.254.169.254:80"))
	cSSRF := dialProxy()
	_ = cSSRF.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = cSSRF.Read(buf)
	require.Error(t, err)
	_ = cSSRF.Close()
	require.Equal(t, int32(1), upstreamDialCount.Load())

	origDst.Store(netip.MustParseAddrPort("198.51.100.10:25"))
	cDeniedPort := dialProxy()
	_ = cDeniedPort.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = cDeniedPort.Read(buf)
	require.Error(t, err)
	_ = cDeniedPort.Close()

	peerSlot.Store(netip.MustParseAddrPort("100.64.0.99:40001"))
	origDst.Store(netip.MustParseAddrPort("198.51.100.10:8080"))
	cUnknown := dialProxy()
	_ = cUnknown.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = cUnknown.Read(buf)
	require.Error(t, err)
	_ = cUnknown.Close()

	peerSlot.Store(netip.MustParseAddrPort("100.64.0.2:40002"))
	cLive := dialProxy()
	_, err = cLive.Write([]byte("ping"))
	require.NoError(t, err)
	_ = cLive.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err = cLive.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "ping", string(buf[:n]))

	require.NoError(t, table.DeregisterSlot(egress.DeregisterSlotRequest{
		SlotIPv4:   "100.64.0.2",
		Generation: 1,
	}))
	_ = cLive.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = cLive.Read(buf)
	require.Error(t, err)
	_ = cLive.Close()

	stats := table.GetDenialStats("sb-tcp-1")
	require.Len(t, stats, 1)
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialStratumMining])
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialSSRF])
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialPolicyDenied])
}

type stubConnHandler struct {
	gotMeta atomic.Value
}

func (h *stubConnHandler) HandleTCP(_ context.Context, meta egress.ConnMeta, clientConn net.Conn, _ egress.UpstreamDialer) error {
	h.gotMeta.Store(meta)
	_, err := clientConn.Write([]byte("c9-hook-handled"))
	return err
}

func TestC8Step60_TCPProxy_GivenCustomC9ConnHandler_ThenDelegatesWithMetadata(t *testing.T) {
	table := egress.NewSlotTable(egress.SlotTableOptions{})
	require.NoError(t, table.UpsertSlot(egress.SlotBinding{
		SlotIPv4:           "100.64.0.5",
		SandboxInstanceUID: "sb-c9-seam",
		Generation:         7,
	}))

	handler := &stubConnHandler{}
	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = proxyLn.Close() }()

	proxy := egress.NewTCPProxy(egress.TCPProxyOptions{
		Slots:       table,
		ConnHandler: handler,
		PeerAddrFunc: func(_ net.Conn) (netip.AddrPort, error) {
			return netip.MustParseAddrPort("100.64.0.5:51000"), nil
		},
		OrigDstFunc: func(_ net.Conn) (netip.AddrPort, error) {
			return netip.MustParseAddrPort("198.51.100.50:443"), nil
		},
		SniffTimeout: 20 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- proxy.Serve(ctx, proxyLn)
	}()
	defer func() {
		cancel()
		_ = proxyLn.Close()
		require.NoError(t, <-serveDone)
	}()

	conn, err := net.DialTimeout("tcp", proxyLn.Addr().String(), 2*time.Second)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	_, err = conn.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
	require.NoError(t, err)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	got, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, "c9-hook-handled", string(got))

	meta, ok := handler.gotMeta.Load().(egress.ConnMeta)
	require.True(t, ok)
	require.Equal(t, "sb-c9-seam", meta.SandboxInstanceUID)
	require.Equal(t, uint64(7), meta.Generation)
	require.Equal(t, netip.MustParseAddr("100.64.0.5"), meta.SlotIP)
	require.Equal(t, netip.MustParseAddrPort("198.51.100.50:443"), meta.OriginalDst)
}

func TestC8Step60_BowlDNS_GivenAllowedTunnelSSRFPolicyAndQPSQueries_ThenEnforcesAndRepliesOnSameSocket(t *testing.T) {
	var nowUnix atomic.Int64
	nowUnix.Store(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC).UnixNano())
	table := egress.NewSlotTable(egress.SlotTableOptions{
		Now: func() time.Time { return time.Unix(0, nowUnix.Load()).UTC() },
	})
	require.NoError(t, table.UpsertSlot(egress.SlotBinding{
		SlotIPv4:           "100.64.0.2",
		SandboxInstanceUID: "sb-dns-1",
		Generation:         3,
		Policy: egress.Policy{
			DeniedDomains: []string{"blocked.example.com"},
			MaxDNSQPS:     4,
		},
	}))

	var upstreamLookups atomic.Int32
	resolver := stubResolver{
		records: map[string][]netip.Addr{
			"api.example.com":     {netip.MustParseAddr("198.51.100.20")},
			"ipv6.example.com":    {netip.MustParseAddr("2001:db8::20")},
			"rebind.example.com":  {netip.MustParseAddr("169.254.169.254")},
			"mapped.example.com":  {netip.MustParseAddr("::ffff:127.0.0.1")},
			"blocked.example.com": {netip.MustParseAddr("198.51.100.21")},
		},
	}

	udpSrvConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	require.NoError(t, err)
	defer func() { _ = udpSrvConn.Close() }()

	var peerOverride atomic.Value
	peerOverride.Store(netip.MustParseAddr("100.64.0.2"))

	dnsSrv := egress.NewDNSServer(egress.DNSServerOptions{
		Slots: table,
		Resolver: resolverFunc(func(ctx context.Context, network, host string) ([]netip.Addr, error) {
			upstreamLookups.Add(1)
			return resolver.LookupNetIP(ctx, network, host)
		}),
		PeerIPFunc: func(_ netip.AddrPort) netip.Addr {
			v, _ := peerOverride.Load().(netip.Addr)
			return v
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- dnsSrv.ServeUDP(ctx, udpSrvConn)
	}()
	defer func() {
		cancel()
		_ = udpSrvConn.Close()
		require.NoError(t, <-serveDone)
	}()

	srvUDPAddr, ok := udpSrvConn.LocalAddr().(*net.UDPAddr)
	require.True(t, ok)
	clientConn, err := net.DialUDP("udp4", nil, srvUDPAddr)
	require.NoError(t, err)
	defer func() { _ = clientConn.Close() }()

	sendQuery := func(id uint16, name string, qtype uint16) egress.DNSMessage {
		wire, encErr := egress.BuildDNSQuery(id, name, qtype)
		require.NoError(t, encErr)
		_, wErr := clientConn.Write(wire)
		require.NoError(t, wErr)
		_ = clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 2048)
		n, rErr := clientConn.Read(buf)
		require.NoError(t, rErr)
		msg, decErr := egress.ParseDNSMessage(buf[:n])
		require.NoError(t, decErr)
		return msg
	}

	respA := sendQuery(1001, "api.example.com", egress.DNSTypeA)
	require.Equal(t, uint16(1001), respA.ID)
	require.Equal(t, egress.DNSRcodeNoError, respA.Rcode)
	require.Equal(t, []netip.Addr{netip.MustParseAddr("198.51.100.20")}, respA.AnswerAddrs)
	require.Equal(t, "api.example.com", table.LookupResolvedDomain(netip.MustParseAddr("100.64.0.2"), 3, netip.MustParseAddr("198.51.100.20")))

	respAAAA := sendQuery(1002, "ipv6.example.com", egress.DNSTypeAAAA)
	require.Equal(t, egress.DNSRcodeNoError, respAAAA.Rcode)
	require.Equal(t, []netip.Addr{netip.MustParseAddr("2001:db8::20")}, respAAAA.AnswerAddrs)

	lookupsBeforeTunnel := upstreamLookups.Load()
	respTunnel := sendQuery(1003, "a8f9k2m7p4x1q6w3z9b5c8v2n0d4e7r1.tunnel.example.com", egress.DNSTypeA)
	require.Equal(t, egress.DNSRcodeRefused, respTunnel.Rcode)
	require.Equal(t, lookupsBeforeTunnel, upstreamLookups.Load())

	respSSRF := sendQuery(1004, "rebind.example.com", egress.DNSTypeA)
	require.Equal(t, egress.DNSRcodeRefused, respSSRF.Rcode)
	require.Empty(t, respSSRF.AnswerAddrs)

	respRateLimited := sendQuery(1005, "api.example.com", egress.DNSTypeA)
	require.Equal(t, egress.DNSRcodeRefused, respRateLimited.Rcode)

	nowUnix.Add(int64(time.Second))
	respDenied := sendQuery(1006, "blocked.example.com", egress.DNSTypeA)
	require.Equal(t, egress.DNSRcodeRefused, respDenied.Rcode)

	peerOverride.Store(netip.MustParseAddr("100.64.0.88"))
	respUnknown := sendQuery(1007, "api.example.com", egress.DNSTypeA)
	require.Equal(t, egress.DNSRcodeRefused, respUnknown.Rcode)

	stats := table.GetDenialStats("sb-dns-1")
	require.Len(t, stats, 1)
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialBowlDNSTunnel])
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialSSRF])
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialRateLimited])
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialPolicyDenied])
}

type resolverFunc func(ctx context.Context, network, host string) ([]netip.Addr, error)

func (f resolverFunc) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}
