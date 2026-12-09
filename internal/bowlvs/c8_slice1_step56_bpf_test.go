package bowlvs_test

import (
	"net/netip"
	"testing"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/bowlvs"
)

func TestC8Step56_BPFSpec_MapsProgramsHelpersAndMarshalIntegrity(t *testing.T) {
	proxyCfg := bowlvs.DefaultProxyConfig()
	spec, err := bowlvs.BuildCollectionSpec(proxyCfg)
	require.NoError(t, err)
	require.NotNil(t, spec)
	require.NoError(t, bowlvs.ValidateCollectionSpec(spec))

	expectedMaps := map[string]struct {
		typ       ebpf.MapType
		keySize   uint32
		valueSize uint32
	}{
		bowlvs.MapTapConfig:   {typ: ebpf.Hash, keySize: 4, valueSize: bowlvs.TapConfigSize},
		bowlvs.MapNAT4ToTap:   {typ: ebpf.Hash, keySize: 4, valueSize: 4},
		bowlvs.MapNAT6ToTap:   {typ: ebpf.Hash, keySize: 16, valueSize: 4},
		bowlvs.MapSSRFDenyV4:  {typ: ebpf.LPMTrie, keySize: 8, valueSize: 1},
		bowlvs.MapSSRFDenyV6:  {typ: ebpf.LPMTrie, keySize: 20, valueSize: 1},
		bowlvs.MapRateState:   {typ: ebpf.Hash, keySize: 4, valueSize: bowlvs.RateStateSize},
		bowlvs.MapProxyConfig: {typ: ebpf.Array, keySize: 4, valueSize: bowlvs.ProxyConfigSize},
		bowlvs.MapStats:       {typ: ebpf.Array, keySize: 4, valueSize: 8},
	}

	for name, want := range expectedMaps {
		m, ok := spec.Maps[name]
		require.True(t, ok, "missing map %s", name)
		require.Equal(t, want.typ, m.Type, "map %s type mismatch", name)
		require.Equal(t, want.keySize, m.KeySize, "map %s key size mismatch", name)
		require.Equal(t, want.valueSize, m.ValueSize, "map %s value size mismatch", name)
	}
	require.NotZero(t, spec.Maps[bowlvs.MapSSRFDenyV4].Flags&bowlvs.BPFFlagNoPrealloc)
	require.NotZero(t, spec.Maps[bowlvs.MapSSRFDenyV6].Flags&bowlvs.BPFFlagNoPrealloc)

	ingress := spec.Programs[bowlvs.ProgTCXIngress]
	require.NotNil(t, ingress)
	require.Equal(t, ebpf.SchedCLS, ingress.Type)
	require.Equal(t, ebpf.AttachTCXIngress, ingress.AttachType)
	require.Equal(t, "GPL", ingress.License)

	egress := spec.Programs[bowlvs.ProgTCXEgress]
	require.NotNil(t, egress)
	require.Equal(t, ebpf.SchedCLS, egress.Type)
	require.Equal(t, ebpf.AttachTCXEgress, egress.AttachType)
	require.Equal(t, "GPL", egress.License)

	ingressHelpers := collectCalledHelpers(ingress.Instructions)
	for _, fn := range []asm.BuiltinFunc{
		asm.FnMapLookupElem,
		asm.FnSkbPullData,
		asm.FnSkbStoreBytes,
		asm.FnL3CsumReplace,
		asm.FnL4CsumReplace,
		asm.FnCsumDiff,
		asm.FnCloneRedirect,
		asm.FnKtimeGetNs,
		asm.FnSkLookupTcp,
		asm.FnSkAssign,
		asm.FnSkRelease,
	} {
		require.True(t, ingressHelpers[fn], "ingress program missing helper %s", fn)
	}
	require.GreaterOrEqual(t, countHelperCalls(ingress.Instructions, asm.FnSkLookupTcp), 4, "ingress must perform two-step sk_lookup_tcp (established + listener) for both IPv4 and IPv6")

	egressHelpers := collectCalledHelpers(egress.Instructions)
	for _, fn := range []asm.BuiltinFunc{
		asm.FnMapLookupElem,
		asm.FnSkbPullData,
		asm.FnSkbStoreBytes,
		asm.FnL3CsumReplace,
		asm.FnL4CsumReplace,
		asm.FnKtimeGetNs,
	} {
		require.True(t, egressHelpers[fn], "egress program missing helper %s", fn)
	}

	for _, progName := range []string{bowlvs.ProgTCXIngress, bowlvs.ProgTCXEgress} {
		prog := spec.Programs[progName]
		raw, mErr := bowlvs.MarshalLinuxInstructions(prog.Instructions, spec.Maps)
		require.NoError(t, mErr, "program %s failed to marshal", progName)
		require.NotEmpty(t, raw)
		require.Zero(t, len(raw)%8)
	}
}

func TestC8Step56_SSRFDenyPrefixesAndGatewayDNSException(t *testing.T) {
	proxyCfg := bowlvs.DefaultProxyConfig()

	deniedAddrs := []string{
		"0.0.0.1",
		"10.0.0.1",
		"10.255.255.254",
		"100.64.0.1",
		"100.127.255.254",
		"127.0.0.1",
		"169.254.169.254",
		"169.254.68.5",
		"172.16.0.1",
		"172.31.255.254",
		"192.168.1.1",
		"224.0.0.1",
		"240.0.0.1",
		"255.255.255.255",
		"::",
		"::1",
		"::ffff:10.0.0.1",
		"::ffff:169.254.169.254",
		"64:ff9b::10.0.0.1",
		"fc00::1",
		"fd00:b001::1",
		"fe80::b001",
		"ff02::1",
	}
	for _, raw := range deniedAddrs {
		addr := netip.MustParseAddr(raw)
		require.True(t, bowlvs.IsSSRFDenied(addr), "expected %s to be SSRF-denied", raw)
	}

	allowedAddrs := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"172.32.0.1",
		"100.128.0.1",
		"2606:4700:4700::1111",
		"2001:4860:4860::8888",
	}
	for _, raw := range allowedAddrs {
		addr := netip.MustParseAddr(raw)
		require.False(t, bowlvs.IsSSRFDenied(addr), "expected public IP %s to be allowed", raw)
	}

	require.True(t, bowlvs.IsPermittedGatewayDNS(netip.MustParseAddr("169.254.68.5"), 53, proxyCfg))
	require.True(t, bowlvs.IsPermittedGatewayDNS(netip.MustParseAddr("fe80::b001"), 53, proxyCfg))
	require.True(t, bowlvs.IsPermittedGatewayDNS(netip.MustParseAddr("fd00:b001::1"), 53, proxyCfg))
	require.False(t, bowlvs.IsPermittedGatewayDNS(netip.MustParseAddr("169.254.68.5"), 80, proxyCfg))
	require.False(t, bowlvs.IsPermittedGatewayDNS(netip.MustParseAddr("169.254.169.254"), 53, proxyCfg))
	require.False(t, bowlvs.IsPermittedGatewayDNS(netip.MustParseAddr("1.1.1.1"), 53, proxyCfg))
}

func TestC8Step56_BPFSpec_RejectsMisalignedStackAccessAndEnforcesEgressUDPDrop(t *testing.T) {
	badDWord := asm.Instructions{
		asm.StoreMem(asm.RFP, -36, asm.R3, asm.DWord),
		asm.Mov.Imm(asm.R0, bowlvs.TCActShot),
		asm.Return(),
	}
	_, err := bowlvs.MarshalLinuxInstructions(badDWord, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "misaligned stack")

	badWord := asm.Instructions{
		asm.StoreMem(asm.RFP, -122, asm.R3, asm.Word),
		asm.Mov.Imm(asm.R0, bowlvs.TCActShot),
		asm.Return(),
	}
	_, err = bowlvs.MarshalLinuxInstructions(badWord, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "misaligned stack")

	spec, err := bowlvs.BuildCollectionSpec(bowlvs.DefaultProxyConfig())
	require.NoError(t, err)
	egress := spec.Programs[bowlvs.ProgTCXEgress]
	require.NotNil(t, egress)

	inUDPBlock := false
	for _, ins := range egress.Instructions {
		switch ins.Symbol() {
		case "egress_ipv4_udp", "egress_ipv6_udp":
			inUDPBlock = true
		case "egress_ipv6", "egress_edt":
			inUDPBlock = false
		}
		if inUDPBlock && ins.OpCode.JumpOp() == asm.JNE {
			require.Equal(t, "egress_drop", ins.Reference(), "egress UDP mismatch must jump to egress_drop, not %q", ins.Reference())
		}
	}

	ingress := spec.Programs[bowlvs.ProgTCXIngress]
	require.NotNil(t, ingress)
	symbols := make(map[string]bool)
	for _, ins := range ingress.Instructions {
		if sym := ins.Symbol(); sym != "" {
			symbols[sym] = true
		}
	}
	require.True(t, symbols["ipv4_tcp_release_pass"], "4-tuple IPv4 lookup hit must release socket and pass without bpf_sk_assign on request_sock")
	require.True(t, symbols["ipv6_tcp_release_pass"], "4-tuple IPv6 lookup hit must release socket and pass without bpf_sk_assign on request_sock")
}

func countHelperCalls(insns asm.Instructions, target asm.BuiltinFunc) int {
	n := 0
	for _, ins := range insns {
		if ins.OpCode.JumpOp() == asm.Call && ins.Src == asm.R0 && asm.BuiltinFunc(ins.Constant) == target {
			n++
		}
	}
	return n
}

func collectCalledHelpers(insns asm.Instructions) map[asm.BuiltinFunc]bool {
	called := make(map[asm.BuiltinFunc]bool)
	for _, ins := range insns {
		if ins.OpCode.JumpOp() == asm.Call && ins.Src == asm.R0 {
			called[asm.BuiltinFunc(ins.Constant)] = true
		}
	}
	return called
}
