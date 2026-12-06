package compute

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/sandbox"
)

type c8RoundTripperFunc func(*http.Request) (*http.Response, error)

func (f c8RoundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type c8FakeBackend struct {
	*c7FakeBackend
	c8Mu          sync.Mutex
	lastCreateReq sandbox.CreateSandboxRequest
	createResp    sandbox.Info
	getResp       sandbox.Info
}

func newC8FakeBackend() *c8FakeBackend {
	return &c8FakeBackend{c7FakeBackend: newC7FakeBackend()}
}

func (f *c8FakeBackend) CreateSandbox(_ context.Context, req sandbox.CreateSandboxRequest) (sandbox.Info, error) {
	f.c8Mu.Lock()
	f.lastCreateReq = req
	resp := f.createResp
	f.c8Mu.Unlock()
	if f.createErr != nil {
		return sandbox.Info{}, f.createErr
	}
	return resp, nil
}

func (f *c8FakeBackend) GetSandbox(_ context.Context, _ string) (sandbox.Info, error) {
	f.c8Mu.Lock()
	defer f.c8Mu.Unlock()
	return f.getResp, nil
}

func newC8TestClient(t *testing.T, backend Backend) computev1connect.ComputeServiceClient {
	t.Helper()
	srv, err := New(Params{Backend: backend})
	require.NoError(t, err)
	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	return computev1connect.NewComputeServiceClient(
		&http.Client{
			Transport: c8RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				resp := rec.Result()
				resp.Request = req
				return resp, nil
			}),
		},
		"http://compute.local",
	)
}

func TestC8Step64_API_GivenCreateAndGetSandboxWithEgressPolicyAndDenials_ThenMapsAllNetworkFields(t *testing.T) {
	fb := newC8FakeBackend()
	now := time.Date(2026, 12, 6, 15, 0, 0, 0, time.UTC)
	uid := uuid.MustParse("11111111-2222-7333-8444-555555555555")
	fb.createResp = sandbox.Info{
		SandboxID:          "sb-egress-api",
		SandboxInstanceUID: uid,
		State:              computestore.StateRunning,
		NetworkMode:        sandbox.NetworkModeEgress,
		SlotIPv4:           "100.64.0.2",
		SlotIPv6:           "fd00:b001:64::2",
		TapName:            "btap0002",
		EgressPolicy: &sandbox.EgressPolicy{
			DefaultDeny:     true,
			AllowedCIDRs:    []string{"203.0.113.0/24"},
			DeniedCIDRs:     []string{"198.51.100.0/24"},
			AllowedDomains:  []string{"api.github.com"},
			DeniedDomains:   []string{"bad.example"},
			AllowedPorts:    []uint16{80, 443},
			DeniedPorts:     []uint16{25},
			RateBytesPerSec: 12500000,
			MaxConns:        128,
			MaxDNSQPS:       40,
		},
	}
	fb.getResp = fb.createResp
	fb.getResp.NetworkDenials = &sandbox.NetworkDenialStats{
		LastReason: "ssrf",
		LastTarget: "169.254.169.254:80",
		LastAt:     now,
		Counts: map[string]uint64{
			"ssrf":           4,
			"bowldns_tunnel": 1,
		},
	}

	client := newC8TestClient(t, fb)

	createResp, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
		SandboxId:   "sb-egress-api",
		NetworkMode: computev1.NetworkMode_NETWORK_MODE_EGRESS,
		EgressPolicy: &computev1.EgressPolicy{
			DefaultDeny:     true,
			AllowCidrs:      []string{"203.0.113.0/24"},
			DenyCidrs:       []string{"198.51.100.0/24"},
			AllowDomains:    []string{"api.github.com"},
			DenyDomains:     []string{"bad.example"},
			AllowPorts:      []uint32{80, 443},
			DenyPorts:       []uint32{25},
			RateBytesPerSec: 12500000,
			MaxConns:        128,
			MaxDnsQps:       40,
		},
	}))
	require.NoError(t, err)

	fb.c8Mu.Lock()
	gotCreate := fb.lastCreateReq
	fb.c8Mu.Unlock()
	require.Equal(t, sandbox.NetworkModeEgress, gotCreate.NetworkMode)
	require.NotNil(t, gotCreate.EgressPolicy)
	require.True(t, gotCreate.EgressPolicy.DefaultDeny)
	require.Equal(t, []string{"api.github.com"}, gotCreate.EgressPolicy.AllowedDomains)
	require.Equal(t, []uint16{80, 443}, gotCreate.EgressPolicy.AllowedPorts)
	require.Equal(t, []uint16{25}, gotCreate.EgressPolicy.DeniedPorts)
	require.Equal(t, uint64(12500000), gotCreate.EgressPolicy.RateBytesPerSec)
	require.Equal(t, 128, gotCreate.EgressPolicy.MaxConns)
	require.Equal(t, 40, gotCreate.EgressPolicy.MaxDNSQPS)

	netStatus := createResp.Msg.GetSandbox().GetNetwork()
	require.NotNil(t, netStatus)
	require.Equal(t, computev1.NetworkMode_NETWORK_MODE_EGRESS, netStatus.GetMode())
	require.Equal(t, "100.64.0.2", netStatus.GetSlotIpv4())
	require.Equal(t, "fd00:b001:64::2", netStatus.GetSlotIpv6())
	require.Equal(t, "btap0002", netStatus.GetTapName())
	require.Equal(t, []uint32{80, 443}, netStatus.GetPolicy().GetAllowPorts())

	getResp, err := client.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: "sb-egress-api",
	}))
	require.NoError(t, err)
	denials := getResp.Msg.GetSandbox().GetNetwork().GetDenials()
	require.NotNil(t, denials)
	require.Equal(t, "ssrf", denials.GetLastReason())
	require.Equal(t, "169.254.169.254:80", denials.GetLastTarget())
	require.Equal(t, now, denials.GetLastAt().AsTime().UTC())
	require.Equal(t, uint64(4), denials.GetCounts()["ssrf"])
	require.Equal(t, uint64(1), denials.GetCounts()["bowldns_tunnel"])
}

func TestC8Step64_API_GivenForkAndSnapshotNetworkFields_ThenMapsOverridesAndSnapshotPolicy(t *testing.T) {
	fb := newC8FakeBackend()
	fb.checkpointResp = sandbox.SnapshotInfo{
		SnapshotID:  "snap-net-1",
		SandboxID:   "sb-parent",
		Kind:        computestore.SnapshotKindCheckpoint,
		MemMode:     computestore.SnapshotMemModeFull,
		State:       computestore.SnapshotStateReady,
		NetworkMode: sandbox.NetworkModeEgress,
		EgressPolicy: &sandbox.EgressPolicy{
			DefaultDeny:    true,
			AllowedDomains: []string{"api.github.com"},
		},
	}
	fb.forkResp = sandbox.ForkSandboxResult{
		SourceSnapshotID: "snap-net-1",
		Sandboxes: []sandbox.Info{
			{
				SandboxID:   "sb-child-1",
				State:       computestore.StateRunning,
				NetworkMode: sandbox.NetworkModeEgress,
				SlotIPv4:    "100.64.0.3",
				TapName:     "btap0003",
				EgressPolicy: &sandbox.EgressPolicy{
					DefaultDeny:  true,
					AllowedPorts: []uint16{443},
				},
			},
		},
	}

	client := newC8TestClient(t, fb)

	cpResp, err := client.CheckpointSandbox(context.Background(), connect.NewRequest(&computev1.CheckpointSandboxRequest{
		SandboxId: "sb-parent",
	}))
	require.NoError(t, err)
	require.Equal(t, computev1.NetworkMode_NETWORK_MODE_EGRESS, cpResp.Msg.GetSnapshot().GetNetworkMode())
	require.True(t, cpResp.Msg.GetSnapshot().GetEgressPolicy().GetDefaultDeny())
	require.Equal(t, []string{"api.github.com"}, cpResp.Msg.GetSnapshot().GetEgressPolicy().GetAllowDomains())

	forkResp, err := client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
		FromSnapshotId:   "snap-net-1",
		TargetSandboxIds: []string{"sb-child-1"},
		NetworkMode:      computev1.NetworkMode_NETWORK_MODE_EGRESS,
		EgressPolicy: &computev1.EgressPolicy{
			DefaultDeny: true,
			AllowPorts:  []uint32{443},
		},
	}))
	require.NoError(t, err)

	fb.c7Mu.Lock()
	gotFork := fb.lastForkReq
	fb.c7Mu.Unlock()
	require.Equal(t, sandbox.NetworkModeEgress, gotFork.NetworkMode)
	require.NotNil(t, gotFork.EgressPolicy)
	require.Equal(t, []uint16{443}, gotFork.EgressPolicy.AllowedPorts)
	require.Equal(t, "100.64.0.3", forkResp.Msg.GetSandboxes()[0].GetNetwork().GetSlotIpv4())
}

func TestC8Step64_API_GivenNetworkErrorsAndInvalidPolicyRequests_ThenMapsExactConnectCodesAndActionableHints(t *testing.T) {
	t.Run("ErrNetworkDisabled maps to FailedPrecondition with BOWL_COMPUTE_NETWORK_ENABLED hint", func(t *testing.T) {
		fb := newC8FakeBackend()
		fb.createErr = sandbox.ErrNetworkDisabled
		client := newC8TestClient(t, fb)

		_, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
			SandboxId:   "sb-disabled",
			NetworkMode: computev1.NetworkMode_NETWORK_MODE_EGRESS,
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
		require.Contains(t, err.Error(), "BOWL_COMPUTE_NETWORK_ENABLED=true")
		require.Contains(t, err.Error(), "bowld egress")
	})

	t.Run("ErrNetworkUnavailable maps to FailedPrecondition with bowld egress health hint", func(t *testing.T) {
		fb := newC8FakeBackend()
		fb.createErr = fmt.Errorf("%w: ipc down", sandbox.ErrNetworkUnavailable)
		client := newC8TestClient(t, fb)

		_, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
			SandboxId:   "sb-unhealthy",
			NetworkMode: computev1.NetworkMode_NETWORK_MODE_EGRESS,
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
		require.Contains(t, err.Error(), "bowld egress")
		require.Contains(t, err.Error(), "ipc down")
	})

	t.Run("ErrInvalidNetworkMode maps to InvalidArgument", func(t *testing.T) {
		fb := newC8FakeBackend()
		fb.createErr = fmt.Errorf("%w: host", sandbox.ErrInvalidNetworkMode)
		client := newC8TestClient(t, fb)

		_, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
			SandboxId: "sb-bad-mode",
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
	})

	t.Run("ErrNetworkModeToggleForbidden maps to FailedPrecondition", func(t *testing.T) {
		fb := newC8FakeBackend()
		fb.forkErr = fmt.Errorf("%w: snapshot uses none, cannot fork as egress", sandbox.ErrNetworkModeToggleForbidden)
		client := newC8TestClient(t, fb)

		_, err := client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
			FromSnapshotId:   "snap-1",
			TargetSandboxIds: []string{"sb-child"},
			NetworkMode:      computev1.NetworkMode_NETWORK_MODE_EGRESS,
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
		require.Contains(t, err.Error(), "cannot fork as egress")
	})

	t.Run("egress policy on none mode rejected with InvalidArgument", func(t *testing.T) {
		fb := newC8FakeBackend()
		fb.createErr = errors.New("should not reach backend")
		client := newC8TestClient(t, fb)

		_, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
			SandboxId:   "sb-none-policy",
			NetworkMode: computev1.NetworkMode_NETWORK_MODE_NONE,
			EgressPolicy: &computev1.EgressPolicy{
				DefaultDeny: true,
			},
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
		require.Contains(t, err.Error(), "egress_policy")
	})

	t.Run("out-of-range port rejected with InvalidArgument by protovalidate", func(t *testing.T) {
		fb := newC8FakeBackend()
		fb.createErr = errors.New("should not reach backend")
		client := newC8TestClient(t, fb)

		_, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
			SandboxId:   "sb-bad-port",
			NetworkMode: computev1.NetworkMode_NETWORK_MODE_EGRESS,
			EgressPolicy: &computev1.EgressPolicy{
				AllowPorts: []uint32{70000},
			},
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
	})
}
