package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
)

func TestC8Step64_SandboxCreateCLI_GivenDefaultAndEgressFlags_ThenValidatesLocallyAndForwardsPolicy(t *testing.T) {
	t.Run("default network mode is none with nil egress policy", func(t *testing.T) {
		svc := newStubComputeService()
		endpoint := startStubComputeH2CServer(t, svc)

		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--endpoint", endpoint, "sandbox", "create", "sb-airgap"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.NotNil(t, svc.lastCreateReq)
		require.Equal(t, computev1.NetworkMode_NETWORK_MODE_NONE, svc.lastCreateReq.GetNetworkMode())
		require.Nil(t, svc.lastCreateReq.GetEgressPolicy())
	})

	t.Run("egress flags rejected locally unless --network egress", func(t *testing.T) {
		svc := newStubComputeService()
		endpoint := startStubComputeH2CServer(t, svc)

		cases := [][]string{
			{"--endpoint", endpoint, "sandbox", "create", "sb-bad-1", "--egress-default-deny"},
			{"--endpoint", endpoint, "sandbox", "create", "sb-bad-2", "--network", "none", "--egress-allow-domain", "api.github.com"},
			{"--endpoint", endpoint, "sandbox", "create", "sb-bad-3", "--egress-allow-port", "443"},
			{"--endpoint", endpoint, "sandbox", "create", "sb-bad-4", "--egress-bps", "1048576"},
			{"--endpoint", endpoint, "sandbox", "create", "sb-bad-5", "--network", "host"},
		}
		for _, args := range cases {
			var stdout, stderr bytes.Buffer
			code := Execute(args, &stdout, &stderr)
			require.Equal(t, 2, code, "args=%v stdout=%s stderr=%s", args, stdout.String(), stderr.String())
			require.Nil(t, svc.lastCreateReq, "args=%v should fail locally without RPC", args)
		}
	})

	t.Run("invalid cidr or port rejected locally", func(t *testing.T) {
		svc := newStubComputeService()
		endpoint := startStubComputeH2CServer(t, svc)

		cases := [][]string{
			{"--endpoint", endpoint, "sandbox", "create", "sb-bad-cidr", "--network", "egress", "--egress-allow-cidr", "not-a-cidr"},
			{"--endpoint", endpoint, "sandbox", "create", "sb-bad-port-0", "--network", "egress", "--egress-allow-port", "0"},
			{"--endpoint", endpoint, "sandbox", "create", "sb-bad-port-hi", "--network", "egress", "--egress-deny-port", "70000"},
		}
		for _, args := range cases {
			var stdout, stderr bytes.Buffer
			code := Execute(args, &stdout, &stderr)
			require.Equal(t, 2, code, "args=%v stderr=%s", args, stderr.String())
			require.Nil(t, svc.lastCreateReq)
		}
	})

	t.Run("egress mode forwards all policy flags", func(t *testing.T) {
		svc := newStubComputeService()
		endpoint := startStubComputeH2CServer(t, svc)

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "create", "sb-egress",
			"--network", "egress",
			"--egress-default-deny",
			"--egress-allow-cidr", "203.0.113.0/24",
			"--egress-deny-cidr", "198.51.100.0/24",
			"--egress-allow-domain", "api.github.com",
			"--egress-allow-domain", "*.pypi.org",
			"--egress-deny-domain", "evil.example",
			"--egress-allow-port", "80,443",
			"--egress-deny-port", "25",
			"--egress-bps", "5000000",
			"--egress-max-conns", "64",
			"--egress-max-dns-qps", "20",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.NotNil(t, svc.lastCreateReq)
		require.Equal(t, computev1.NetworkMode_NETWORK_MODE_EGRESS, svc.lastCreateReq.GetNetworkMode())
		pol := svc.lastCreateReq.GetEgressPolicy()
		require.NotNil(t, pol)
		require.True(t, pol.GetDefaultDeny())
		require.Equal(t, []string{"203.0.113.0/24"}, pol.GetAllowCidrs())
		require.Equal(t, []string{"198.51.100.0/24"}, pol.GetDenyCidrs())
		require.Equal(t, []string{"api.github.com", "*.pypi.org"}, pol.GetAllowDomains())
		require.Equal(t, []string{"evil.example"}, pol.GetDenyDomains())
		require.Equal(t, []uint32{80, 443}, pol.GetAllowPorts())
		require.Equal(t, []uint32{25}, pol.GetDenyPorts())
		require.Equal(t, uint64(5000000), pol.GetRateBytesPerSec())
		require.Equal(t, uint32(64), pol.GetMaxConns())
		require.Equal(t, uint32(20), pol.GetMaxDnsQps())
	})
}

func TestC8Step64_SandboxForkCLI_GivenOptionalNetworkAndEgressOverrides_ThenForwardsAndRejectsInvalidCombinations(t *testing.T) {
	t.Run("fork forwards network and egress overrides", func(t *testing.T) {
		svc := newStubComputeService()
		endpoint := startStubComputeH2CServer(t, svc)

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "fork",
			"--from-snapshot", "snap-1",
			"--as", "sb-child",
			"--network", "egress",
			"--egress-default-deny",
			"--egress-allow-domain", "api.openai.com",
			"--egress-allow-port", "443",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.NotNil(t, svc.lastForkReq)
		require.Equal(t, computev1.NetworkMode_NETWORK_MODE_EGRESS, svc.lastForkReq.GetNetworkMode())
		require.NotNil(t, svc.lastForkReq.GetEgressPolicy())
		require.True(t, svc.lastForkReq.GetEgressPolicy().GetDefaultDeny())
		require.Equal(t, []string{"api.openai.com"}, svc.lastForkReq.GetEgressPolicy().GetAllowDomains())
		require.Equal(t, []uint32{443}, svc.lastForkReq.GetEgressPolicy().GetAllowPorts())
	})

	t.Run("fork-many forwards egress overrides without explicit network mode", func(t *testing.T) {
		svc := newStubComputeService()
		endpoint := startStubComputeH2CServer(t, svc)

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "fork-many",
			"--from-snapshot", "snap-1",
			"--count", "2",
			"--egress-max-conns", "32",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.NotNil(t, svc.lastForkReq)
		require.Equal(t, computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, svc.lastForkReq.GetNetworkMode())
		require.NotNil(t, svc.lastForkReq.GetEgressPolicy())
		require.Equal(t, uint32(32), svc.lastForkReq.GetEgressPolicy().GetMaxConns())
	})

	t.Run("fork rejects --network none combined with --egress-* locally", func(t *testing.T) {
		svc := newStubComputeService()
		endpoint := startStubComputeH2CServer(t, svc)

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "fork",
			"--from-snapshot", "snap-1",
			"--as", "sb-child",
			"--network", "none",
			"--egress-allow-port", "443",
		}, &stdout, &stderr)
		require.Equal(t, 2, code, "stderr=%s", stderr.String())
		require.Nil(t, svc.lastForkReq)
	})
}

func TestC8Step64_SandboxGetAndLsCLI_GivenNetworkAndDenialStats_ThenDisplaysHumanAndJSON(t *testing.T) {
	svc := newStubComputeService()
	now := timestamppb.New(time.Date(2026, 12, 6, 14, 30, 0, 0, time.UTC))
	sbEgress := &computev1.Sandbox{
		SandboxId:          "sb-net",
		SandboxInstanceUid: "55555555-5555-7555-8555-555555555555",
		State:              computev1.SandboxState_SANDBOX_STATE_RUNNING,
		RootfsDiskId:       "22222222-2222-7222-8222-222222222222",
		RootfsBranch:       "sb-net",
		WorkspaceDiskId:    "33333333-3333-7333-8333-333333333333",
		WorkspaceBranch:    "sb-net",
		VmPid:              7777,
		CreatedAt:          now,
		UpdatedAt:          now,
		Network: &computev1.NetworkStatus{
			Mode:     computev1.NetworkMode_NETWORK_MODE_EGRESS,
			SlotIpv4: "100.64.0.2",
			SlotIpv6: "fd00:b001:64::2",
			TapName:  "btap0002",
			Policy: &computev1.EgressPolicy{
				DefaultDeny:  true,
				AllowDomains: []string{"api.github.com"},
				AllowPorts:   []uint32{443},
			},
			Denials: &computev1.NetworkDenialStats{
				LastReason: "ssrf",
				LastTarget: "169.254.169.254:80",
				LastAt:     now,
				Counts: map[string]uint64{
					"ssrf":          2,
					"policy_denied": 1,
				},
			},
		},
	}
	sbNone := &computev1.Sandbox{
		SandboxId:          "sb-none",
		SandboxInstanceUid: "66666666-6666-7666-8666-666666666666",
		State:              computev1.SandboxState_SANDBOX_STATE_RUNNING,
		RootfsDiskId:       "22222222-2222-7222-8222-222222222222",
		WorkspaceDiskId:    "33333333-3333-7333-8333-333333333333",
		VmPid:              7778,
		CreatedAt:          now,
		UpdatedAt:          now,
		Network: &computev1.NetworkStatus{
			Mode: computev1.NetworkMode_NETWORK_MODE_NONE,
		},
	}
	svc.sandboxes["sb-net"] = sbEgress
	svc.sandboxes["sb-none"] = sbNone
	svc.listSandboxes = []*computev1.Sandbox{sbEgress, sbNone}
	endpoint := startStubComputeH2CServer(t, svc)

	var stdout, stderr bytes.Buffer
	code := Execute([]string{"--endpoint", endpoint, "sandbox", "get", "sb-net"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	humanOut := stdout.String()
	require.Contains(t, humanOut, "Network:")
	require.Contains(t, humanOut, "egress")
	require.Contains(t, humanOut, "100.64.0.2")
	require.Contains(t, humanOut, "fd00:b001:64::2")
	require.Contains(t, humanOut, "btap0002")
	require.Contains(t, humanOut, "ssrf")
	require.Contains(t, humanOut, "169.254.169.254:80")
	require.Contains(t, humanOut, "policy_denied=1")

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "get", "sb-net"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	var payload map[string]any
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
	netObj, ok := payload["network"].(map[string]any)
	require.True(t, ok, "expected network JSON object")
	require.Equal(t, "egress", netObj["mode"])
	require.Equal(t, "100.64.0.2", netObj["slot_ipv4"])
	require.Equal(t, "fd00:b001:64::2", netObj["slot_ipv6"])
	require.Equal(t, "btap0002", netObj["tap_name"])
	denialsObj, ok := netObj["denials"].(map[string]any)
	require.True(t, ok, "expected denials JSON object")
	require.Equal(t, "ssrf", denialsObj["last_reason"])
	require.Equal(t, "169.254.169.254:80", denialsObj["last_target"])

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "ls"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	lsOut := stdout.String()
	require.Contains(t, lsOut, "NETWORK")
	require.Contains(t, lsOut, "egress")
	require.Contains(t, lsOut, "100.64.0.2")
	require.Contains(t, lsOut, "none")

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "ls"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	var listPayload struct {
		Sandboxes []map[string]any `json:"sandboxes"`
	}
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &listPayload))
	require.Len(t, listPayload.Sandboxes, 2)
	net0, ok := listPayload.Sandboxes[0]["network"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "egress", net0["mode"])
	net1, ok := listPayload.Sandboxes[1]["network"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "none", net1["mode"])
}

func TestC8Step64_MapComputeRPCError_GivenNetworkDisabledPrecondition_ThenPreservesActionableHint(t *testing.T) {
	err := mapComputeRPCError(
		connect.NewError(
			connect.CodeFailedPrecondition,
			errors.New("sandbox egress network is disabled; set BOWL_COMPUTE_NETWORK_ENABLED=true and verify bowld egress health"),
		),
		"create sandbox failed",
		"sb-egress",
	)
	require.Equal(t, 1, err.code)
	require.Contains(t, err.Error(), "BOWL_COMPUTE_NETWORK_ENABLED=true")
	require.Contains(t, err.Error(), "bowld egress")
}
