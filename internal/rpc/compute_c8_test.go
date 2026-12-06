package rpc

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
)

func TestC8Step64_ComputeClient_GivenEgressPolicyAndDenialStatus_ThenRoundTripsNetworkFieldsAndPreservesErrorDetails(t *testing.T) {
	now := timestamppb.New(time.Date(2026, 12, 6, 14, 0, 0, 0, time.UTC))
	var gotCreate *computev1.CreateSandboxRequest
	var gotFork *computev1.ForkSandboxRequest

	handler := &scriptedComputeHandler{
		createFn: func(_ context.Context, req *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error) {
			gotCreate = req.Msg
			return connect.NewResponse(&computev1.CreateSandboxResponse{
				Sandbox: &computev1.Sandbox{
					SandboxId: req.Msg.GetSandboxId(),
					State:     computev1.SandboxState_SANDBOX_STATE_RUNNING,
					Network: &computev1.NetworkStatus{
						Mode:     computev1.NetworkMode_NETWORK_MODE_EGRESS,
						SlotIpv4: "100.64.0.2",
						SlotIpv6: "fd00:b001:64::2",
						TapName:  "btap0001",
						Policy:   req.Msg.GetEgressPolicy(),
					},
				},
			}), nil
		},
		getFn: func(_ context.Context, req *connect.Request[computev1.GetSandboxRequest]) (*connect.Response[computev1.GetSandboxResponse], error) {
			return connect.NewResponse(&computev1.GetSandboxResponse{
				Sandbox: &computev1.Sandbox{
					SandboxId: req.Msg.GetSandboxId(),
					State:     computev1.SandboxState_SANDBOX_STATE_RUNNING,
					Network: &computev1.NetworkStatus{
						Mode:     computev1.NetworkMode_NETWORK_MODE_EGRESS,
						SlotIpv4: "100.64.0.2",
						SlotIpv6: "fd00:b001:64::2",
						TapName:  "btap0001",
						Denials: &computev1.NetworkDenialStats{
							LastReason: "ssrf",
							LastTarget: "169.254.169.254:80",
							LastAt:     now,
							Counts: map[string]uint64{
								"ssrf":          3,
								"policy_denied": 1,
							},
						},
					},
				},
			}), nil
		},
		forkFn: func(_ context.Context, req *connect.Request[computev1.ForkSandboxRequest]) (*connect.Response[computev1.ForkSandboxResponse], error) {
			gotFork = req.Msg
			return connect.NewResponse(&computev1.ForkSandboxResponse{
				SnapshotId: "snap-egress-1",
				Sandboxes: []*computev1.Sandbox{
					{
						SandboxId: "sb-child-1",
						State:     computev1.SandboxState_SANDBOX_STATE_RUNNING,
						Network: &computev1.NetworkStatus{
							Mode:     computev1.NetworkMode_NETWORK_MODE_EGRESS,
							SlotIpv4: "100.64.0.3",
							TapName:  "btap0002",
							Policy:   req.Msg.GetEgressPolicy(),
						},
					},
				},
			}), nil
		},
		checkpointFn: func(_ context.Context, _ *connect.Request[computev1.CheckpointSandboxRequest]) (*connect.Response[computev1.CheckpointSandboxResponse], error) {
			return connect.NewResponse(&computev1.CheckpointSandboxResponse{
				Snapshot: &computev1.Snapshot{
					SnapshotId:  "snap-egress-1",
					NetworkMode: computev1.NetworkMode_NETWORK_MODE_EGRESS,
					EgressPolicy: &computev1.EgressPolicy{
						DefaultDeny:  true,
						AllowDomains: []string{"api.github.com"},
					},
				},
			}), nil
		},
	}

	client, err := NewComputeClientFromConfig(ClientConfig{
		Endpoint:   "http://127.0.0.1:9000",
		HTTPClient: newInMemoryComputeHTTPClient(handler),
	})
	require.NoError(t, err)

	policy := &computev1.EgressPolicy{
		DefaultDeny:     true,
		AllowCidrs:      []string{"203.0.113.0/24"},
		DenyCidrs:       []string{"198.51.100.0/24"},
		AllowDomains:    []string{"api.github.com", "*.pypi.org"},
		DenyDomains:     []string{"evil.example"},
		AllowPorts:      []uint32{80, 443},
		DenyPorts:       []uint32{25},
		RateBytesPerSec: 12500000,
		MaxConns:        128,
		MaxDnsQps:       40,
	}

	createResp, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
		SandboxId:    "sb-egress",
		NetworkMode:  computev1.NetworkMode_NETWORK_MODE_EGRESS,
		EgressPolicy: policy,
	}))
	require.NoError(t, err)
	require.Equal(t, computev1.NetworkMode_NETWORK_MODE_EGRESS, gotCreate.GetNetworkMode())
	require.True(t, gotCreate.GetEgressPolicy().GetDefaultDeny())
	require.Equal(t, []string{"api.github.com", "*.pypi.org"}, gotCreate.GetEgressPolicy().GetAllowDomains())
	require.Equal(t, "100.64.0.2", createResp.Msg.GetSandbox().GetNetwork().GetSlotIpv4())
	require.Equal(t, "btap0001", createResp.Msg.GetSandbox().GetNetwork().GetTapName())

	getResp, err := client.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: "sb-egress",
	}))
	require.NoError(t, err)
	denials := getResp.Msg.GetSandbox().GetNetwork().GetDenials()
	require.NotNil(t, denials)
	require.Equal(t, "ssrf", denials.GetLastReason())
	require.Equal(t, "169.254.169.254:80", denials.GetLastTarget())
	require.Equal(t, uint64(3), denials.GetCounts()["ssrf"])

	cpResp, err := client.CheckpointSandbox(context.Background(), connect.NewRequest(&computev1.CheckpointSandboxRequest{
		SandboxId: "sb-egress",
	}))
	require.NoError(t, err)
	require.Equal(t, computev1.NetworkMode_NETWORK_MODE_EGRESS, cpResp.Msg.GetSnapshot().GetNetworkMode())
	require.True(t, cpResp.Msg.GetSnapshot().GetEgressPolicy().GetDefaultDeny())

	forkResp, err := client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
		FromSnapshotId:   "snap-egress-1",
		TargetSandboxIds: []string{"sb-child-1"},
		NetworkMode:      computev1.NetworkMode_NETWORK_MODE_EGRESS,
		EgressPolicy: &computev1.EgressPolicy{
			DefaultDeny: true,
			AllowPorts:  []uint32{443},
		},
	}))
	require.NoError(t, err)
	require.Equal(t, computev1.NetworkMode_NETWORK_MODE_EGRESS, gotFork.GetNetworkMode())
	require.Equal(t, []uint32{443}, gotFork.GetEgressPolicy().GetAllowPorts())
	require.Equal(t, "100.64.0.3", forkResp.Msg.GetSandboxes()[0].GetNetwork().GetSlotIpv4())
}

func TestC8Step64_ComputeClient_GivenNetworkPreconditionOrInvalidArgument_ThenDoesNotRetryAndPreservesDetails(t *testing.T) {
	t.Run("network disabled FailedPrecondition is not retried", func(t *testing.T) {
		clk := newAutoAdvanceClock(time.Date(2026, 12, 6, 14, 10, 0, 0, time.UTC))
		handler := &scriptedComputeHandler{
			createFn: func(_ context.Context, _ *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error) {
				return nil, connect.NewError(
					connect.CodeFailedPrecondition,
					errors.New("sandbox egress network is disabled; set BOWL_COMPUTE_NETWORK_ENABLED=true and verify bowld egress health"),
				)
			},
		}
		client, err := newComputeClientWithClock(ClientConfig{
			Endpoint:   "http://127.0.0.1:9000",
			HTTPClient: newInMemoryComputeHTTPClient(handler),
		}, clk)
		require.NoError(t, err)

		_, err = client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
			SandboxId:   "sb-net-disabled",
			NetworkMode: computev1.NetworkMode_NETWORK_MODE_EGRESS,
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
		require.Contains(t, err.Error(), "BOWL_COMPUTE_NETWORK_ENABLED=true")
		require.Contains(t, err.Error(), "bowld egress")
		require.Equal(t, int32(1), handler.createCalls.Load())
		require.Empty(t, clk.Sleeps())
	})

	t.Run("invalid egress policy on none mode InvalidArgument is not retried", func(t *testing.T) {
		clk := newAutoAdvanceClock(time.Date(2026, 12, 6, 14, 15, 0, 0, time.UTC))
		handler := &scriptedComputeHandler{
			forkFn: func(_ context.Context, _ *connect.Request[computev1.ForkSandboxRequest]) (*connect.Response[computev1.ForkSandboxResponse], error) {
				return nil, connect.NewError(
					connect.CodeInvalidArgument,
					errors.New("cannot toggle network_mode between none and egress during fork"),
				)
			},
		}
		client, err := newComputeClientWithClock(ClientConfig{
			Endpoint:   "http://127.0.0.1:9000",
			HTTPClient: newInMemoryComputeHTTPClient(handler),
		}, clk)
		require.NoError(t, err)

		_, err = client.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
			FromSnapshotId: "snap-1",
			Count:          1,
			NetworkMode:    computev1.NetworkMode_NETWORK_MODE_EGRESS,
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
		require.Contains(t, err.Error(), "network_mode")
		require.Equal(t, int32(1), handler.c7Calls.Load())
		require.Empty(t, clk.Sleeps())
	})
}
