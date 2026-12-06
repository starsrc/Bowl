package egress_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/egress"
)

type trackingCloser struct {
	closed atomic.Bool
}

func (c *trackingCloser) Close() error {
	c.closed.Store(true)
	return nil
}

func startTestIPC(t *testing.T, table *egress.SlotTable) (client *egress.IPCClient, cleanup func()) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	srv := egress.NewIPCServer(table)
	done := make(chan error, 1)
	go func() {
		done <- srv.ServeConn(ctx, serverConn)
	}()
	client = egress.NewIPCClient(clientConn)
	cleanup = func() {
		cancel()
		_ = client.Close()
		_ = serverConn.Close()
		require.NoError(t, <-done)
	}
	return client, cleanup
}

func TestC8Step60_SlotTableAndIPC_GivenUpsertStaleGenAndSyncDeregister_ThenEnforcesGenerationAndClosesActiveFlows(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	table := egress.NewSlotTable(egress.SlotTableOptions{
		Now: func() time.Time { return now },
	})
	client, cleanup := startTestIPC(t, table)
	defer cleanup()

	ctx := context.Background()
	slotIP := netip.MustParseAddr("100.64.0.2")
	slotIPv6 := netip.MustParseAddr("fd00:b001:64::2")

	_, ok := table.Lookup(slotIP)
	require.False(t, ok)

	err := client.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           slotIP.String(),
		SlotIPv6:           slotIPv6.String(),
		SandboxInstanceUID: "sb-uid-1",
		Generation:         2,
		Policy: egress.Policy{
			MaxConns:  2,
			MaxDNSQPS: 5,
		},
	})
	require.NoError(t, err)

	entry, ok := table.Lookup(slotIP)
	require.True(t, ok)
	require.Equal(t, "sb-uid-1", entry.SandboxInstanceUID)
	require.Equal(t, uint64(2), entry.Generation)

	entry6, ok := table.Lookup(slotIPv6)
	require.True(t, ok)
	require.Equal(t, "sb-uid-1", entry6.SandboxInstanceUID)

	err = client.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           slotIP.String(),
		SandboxInstanceUID: "sb-uid-stale",
		Generation:         1,
	})
	require.ErrorIs(t, err, egress.ErrStaleGeneration)

	flowCtx, flowCancel := context.WithCancel(context.Background())
	closer := &trackingCloser{}
	releaseFlow, err := table.AcquireConn(slotIP, 2, flowCancel, closer)
	require.NoError(t, err)
	defer releaseFlow()

	err = client.DeregisterSlot(ctx, egress.DeregisterSlotRequest{
		SlotIPv4:           slotIP.String(),
		SlotIPv6:           slotIPv6.String(),
		SandboxInstanceUID: "sb-uid-1",
		Generation:         2,
	})
	require.NoError(t, err)

	require.ErrorIs(t, flowCtx.Err(), context.Canceled)
	require.True(t, closer.closed.Load())
	_, ok = table.Lookup(slotIP)
	require.False(t, ok)
	_, ok = table.Lookup(slotIPv6)
	require.False(t, ok)
}

func TestC8Step60_SlotTableAndIPC_GivenBatchUpsertResyncAndDenialStats_ThenReplacesActiveSetAndReportsTelemetry(t *testing.T) {
	currentTime := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	table := egress.NewSlotTable(egress.SlotTableOptions{
		Now: func() time.Time { return currentTime },
	})
	client, cleanup := startTestIPC(t, table)
	defer cleanup()

	ctx := context.Background()
	err := client.BatchUpsertSlots(ctx, []egress.SlotBinding{
		{
			SlotIPv4:           "100.64.0.2",
			SandboxInstanceUID: "sb-a",
			Generation:         1,
			Policy: egress.Policy{
				MaxConns:  1,
				MaxDNSQPS: 2,
			},
		},
		{
			SlotIPv4:           "100.64.0.3",
			SandboxInstanceUID: "sb-b",
			Generation:         1,
			Policy: egress.Policy{
				MaxConns:  4,
				MaxDNSQPS: 10,
			},
		},
	})
	require.NoError(t, err)

	_, okA := table.Lookup(netip.MustParseAddr("100.64.0.2"))
	require.True(t, okA)
	_, okB := table.Lookup(netip.MustParseAddr("100.64.0.3"))
	require.True(t, okB)

	flow1Closer := &trackingCloser{}
	rel1, err := table.AcquireConn(netip.MustParseAddr("100.64.0.2"), 1, func() {}, flow1Closer)
	require.NoError(t, err)
	defer rel1()

	_, err = table.AcquireConn(netip.MustParseAddr("100.64.0.2"), 1, func() {}, &trackingCloser{})
	require.ErrorIs(t, err, egress.ErrRateLimited)

	require.True(t, table.AllowDNS(netip.MustParseAddr("100.64.0.2"), 1))
	require.True(t, table.AllowDNS(netip.MustParseAddr("100.64.0.2"), 1))
	require.False(t, table.AllowDNS(netip.MustParseAddr("100.64.0.2"), 1))

	currentTime = currentTime.Add(time.Second)
	require.True(t, table.AllowDNS(netip.MustParseAddr("100.64.0.2"), 1))

	table.RecordDenial("sb-a", 1, egress.DenialRateLimited, "example.com")
	table.RecordDenial("sb-a", 1, egress.DenialSSRF, "169.254.169.254:80")
	table.RecordDenial("sb-a", 1, egress.DenialStratumMining, "198.51.100.10:3333")

	stats, err := client.GetDenialStats(ctx, "sb-a")
	require.NoError(t, err)
	require.Len(t, stats, 1)
	require.Equal(t, "sb-a", stats[0].SandboxInstanceUID)
	require.Equal(t, egress.DenialStratumMining, stats[0].LastReason)
	require.Equal(t, "198.51.100.10:3333", stats[0].LastTarget)
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialSSRF])
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialStratumMining])
	require.Equal(t, uint64(1), stats[0].Counts[egress.DenialRateLimited])

	err = client.ResyncSlots(ctx, []egress.SlotBinding{
		{
			SlotIPv4:           "100.64.0.3",
			SandboxInstanceUID: "sb-b",
			Generation:         2,
			Policy: egress.Policy{
				MaxConns:  4,
				MaxDNSQPS: 10,
			},
		},
	})
	require.NoError(t, err)

	require.True(t, flow1Closer.closed.Load())
	_, okA = table.Lookup(netip.MustParseAddr("100.64.0.2"))
	require.False(t, okA)
	entryB, okB := table.Lookup(netip.MustParseAddr("100.64.0.3"))
	require.True(t, okB)
	require.Equal(t, uint64(2), entryB.Generation)
}

func TestC8Step60_IPC_GivenUnsupportedVersionOrUnknownType_ThenFailsClosed(t *testing.T) {
	table := egress.NewSlotTable(egress.SlotTableOptions{})
	clientConn, serverConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	srv := egress.NewIPCServer(table)
	done := make(chan error, 1)
	go func() {
		done <- srv.ServeConn(ctx, serverConn)
	}()
	defer func() {
		cancel()
		_ = clientConn.Close()
		_ = serverConn.Close()
	}()

	badVersionReq := egress.IPCRequest{
		Version: 99,
		ID:      1,
		Type:    egress.IPCGetDenialStats,
	}
	require.NoError(t, egress.WriteIPCFrame(clientConn, badVersionReq))
	var resp egress.IPCResponse
	require.NoError(t, egress.ReadIPCFrame(clientConn, &resp))
	require.False(t, resp.OK)
	require.Contains(t, resp.Error, "version")

	badTypeReq := egress.IPCRequest{
		Version: egress.ProtocolVersion,
		ID:      2,
		Type:    egress.IPCMessageType("bogus_cmd"),
		Payload: json.RawMessage(`{}`),
	}
	require.NoError(t, egress.WriteIPCFrame(clientConn, badTypeReq))
	resp = egress.IPCResponse{}
	require.NoError(t, egress.ReadIPCFrame(clientConn, &resp))
	require.False(t, resp.OK)
	require.Contains(t, resp.Error, "unknown")

	_ = clientConn.Close()
	err := <-done
	require.True(t, err == nil || errors.Is(err, io.EOF))
}

func TestC8Step60_Policy_GivenCIDRDomainAndPortRules_ThenEvaluatesFailClosed(t *testing.T) {
	policy := egress.Policy{
		DefaultDeny:    true,
		AllowedCIDRs:   []string{"198.51.100.0/24"},
		DeniedCIDRs:    []string{"198.51.100.99/32"},
		AllowedDomains: []string{"api.example.com", "*.github.com"},
		DeniedDomains:  []string{"blocked.github.com"},
		AllowedPorts:   []uint16{80, 443},
		DeniedPorts:    []uint16{25},
	}

	compiled, err := policy.Compile()
	require.NoError(t, err)

	require.NoError(t, compiled.AllowTCP(netip.MustParseAddrPort("198.51.100.10:443"), ""))
	require.ErrorIs(t, compiled.AllowTCP(netip.MustParseAddrPort("198.51.100.99:443"), ""), egress.ErrPolicyDenied)
	require.ErrorIs(t, compiled.AllowTCP(netip.MustParseAddrPort("203.0.113.10:443"), ""), egress.ErrPolicyDenied)
	require.ErrorIs(t, compiled.AllowTCP(netip.MustParseAddrPort("198.51.100.10:8080"), ""), egress.ErrPolicyDenied)
	require.ErrorIs(t, compiled.AllowTCP(netip.MustParseAddrPort("198.51.100.10:25"), ""), egress.ErrPolicyDenied)

	require.NoError(t, compiled.AllowDomain("api.example.com."))
	require.NoError(t, compiled.AllowDomain("raw.github.com"))
	require.NoError(t, compiled.AllowDomain("a.b.github.com"))
	require.ErrorIs(t, compiled.AllowDomain("blocked.github.com"), egress.ErrPolicyDenied)
	require.ErrorIs(t, compiled.AllowDomain("evil-github.com"), egress.ErrPolicyDenied)
	require.ErrorIs(t, compiled.AllowDomain("other.org"), egress.ErrPolicyDenied)

	require.NoError(t, compiled.AllowTCP(netip.MustParseAddrPort("203.0.113.5:443"), "api.example.com"))
}
