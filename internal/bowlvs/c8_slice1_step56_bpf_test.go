package bowlvs_test

import (
	"encoding/binary"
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

func TestC8Step56_ChecksumNATSyntheticARPNDPAndRatePacingMath(t *testing.T) {
	t.Run("IncrementalIPv4AndL4ChecksumMatchesFullRecompute", func(t *testing.T) {
		origSrc := [4]byte{169, 254, 68, 6}
		newSrc := [4]byte{100, 64, 0, 2}
		dst := [4]byte{1, 1, 1, 1}

		hdr := make([]byte, 20)
		hdr[0] = 0x45
		binary.BigEndian.PutUint16(hdr[2:4], 40)
		hdr[8] = 64
		hdr[9] = 6
		copy(hdr[12:16], origSrc[:])
		copy(hdr[16:20], dst[:])
		origIPSum := bowlvs.IPv4HeaderChecksum(hdr)

		tcp := make([]byte, 20)
		binary.BigEndian.PutUint16(tcp[0:2], 45678)
		binary.BigEndian.PutUint16(tcp[2:4], 443)
		tcp[12] = 0x50
		tcp[13] = 0x02
		origTCPSum := bowlvs.TransportChecksumV4(origSrc, dst, 6, tcp)

		incIPSum := bowlvs.UpdateChecksum32(
			origIPSum,
			binary.BigEndian.Uint32(origSrc[:]),
			binary.BigEndian.Uint32(newSrc[:]),
		)
		incTCPSum := bowlvs.UpdateChecksum32(
			origTCPSum,
			binary.BigEndian.Uint32(origSrc[:]),
			binary.BigEndian.Uint32(newSrc[:]),
		)

		copy(hdr[12:16], newSrc[:])
		hdr[10], hdr[11] = 0, 0
		wantIPSum := bowlvs.IPv4HeaderChecksum(hdr)
		wantTCPSum := bowlvs.TransportChecksumV4(newSrc, dst, 6, tcp)

		require.Equal(t, wantIPSum, incIPSum)
		require.Equal(t, wantTCPSum, incTCPSum)
	})

	t.Run("IncrementalIPv6L4ChecksumMatchesFullRecompute", func(t *testing.T) {
		origSrc := netip.MustParseAddr("fd00:b001::2").As16()
		newSrc := netip.MustParseAddr("fd00:b001:64::2").As16()
		dst := netip.MustParseAddr("2606:4700:4700::1111").As16()

		tcp := make([]byte, 20)
		binary.BigEndian.PutUint16(tcp[0:2], 51234)
		binary.BigEndian.PutUint16(tcp[2:4], 443)
		tcp[12] = 0x50
		tcp[13] = 0x02

		origSum := bowlvs.TransportChecksumV6(origSrc, dst, 6, tcp)
		incSum := bowlvs.UpdateChecksum128(origSum, origSrc, newSrc)
		wantSum := bowlvs.TransportChecksumV6(newSrc, dst, 6, tcp)
		require.Equal(t, wantSum, incSum)
	})

	t.Run("SyntheticARPReplyAnswersGatewayAndDropsSpoofOrOtherTarget", func(t *testing.T) {
		proxyCfg := bowlvs.DefaultProxyConfig()
		tapCfg := bowlvs.TapConfig{
			GuestIPv4:  [4]byte{169, 254, 68, 6},
			NATIPv4:    [4]byte{100, 64, 0, 2},
			GuestMAC:   [6]byte{0x02, 0xb0, 0x02, 0x00, 0x00, 0x02},
			GatewayMAC: proxyCfg.GatewayMAC,
		}

		req := buildARPRequest(tapCfg.GuestMAC, tapCfg.GuestIPv4, proxyCfg.GatewayIPv4)
		reply, ok := bowlvs.SynthesizeARPReply(req, tapCfg, proxyCfg)
		require.True(t, ok)
		require.Len(t, reply, 42)
		require.Equal(t, tapCfg.GuestMAC[:], reply[0:6])
		require.Equal(t, proxyCfg.GatewayMAC[:], reply[6:12])
		require.Equal(t, uint16(2), binary.BigEndian.Uint16(reply[20:22]))
		require.Equal(t, proxyCfg.GatewayMAC[:], reply[22:28])
		require.Equal(t, proxyCfg.GatewayIPv4[:], reply[28:32])
		require.Equal(t, tapCfg.GuestMAC[:], reply[32:38])
		require.Equal(t, tapCfg.GuestIPv4[:], reply[38:42])

		otherTargetReq := buildARPRequest(tapCfg.GuestMAC, tapCfg.GuestIPv4, [4]byte{169, 254, 169, 254})
		_, ok = bowlvs.SynthesizeARPReply(otherTargetReq, tapCfg, proxyCfg)
		require.False(t, ok)

		spoofedReq := buildARPRequest(tapCfg.GuestMAC, [4]byte{169, 254, 68, 99}, proxyCfg.GatewayIPv4)
		_, ok = bowlvs.SynthesizeARPReply(spoofedReq, tapCfg, proxyCfg)
		require.False(t, ok)
	})

	t.Run("SyntheticNDPNAAnswersGatewayLLAndULA", func(t *testing.T) {
		proxyCfg := bowlvs.DefaultProxyConfig()
		tapCfg := bowlvs.TapConfig{
			GuestIPv6:  netip.MustParseAddr("fd00:b001::2").As16(),
			NATIPv6:    netip.MustParseAddr("fd00:b001:64::2").As16(),
			GuestMAC:   [6]byte{0x02, 0xb0, 0x02, 0x00, 0x00, 0x02},
			GatewayMAC: proxyCfg.GatewayMAC,
		}

		for _, target := range [][16]byte{proxyCfg.GatewayIPv6LL, proxyCfg.GatewayIPv6ULA} {
			ns := buildNDPNS(tapCfg.GuestMAC, tapCfg.GuestIPv6, target)
			na, ok := bowlvs.SynthesizeNDPNA(ns, tapCfg, proxyCfg)
			require.True(t, ok)
			require.Len(t, na, 86)
			require.Equal(t, tapCfg.GuestMAC[:], na[0:6])
			require.Equal(t, proxyCfg.GatewayMAC[:], na[6:12])
			require.Equal(t, uint8(136), na[54])
			require.Equal(t, uint32(0xE0000000), binary.BigEndian.Uint32(na[58:62]))
			require.Equal(t, target[:], na[62:78])
			require.Equal(t, uint8(2), na[78])
			require.Equal(t, uint8(1), na[79])
			require.Equal(t, proxyCfg.GatewayMAC[:], na[80:86])
			wantCsum := bowlvs.TransportChecksumV6(target, tapCfg.GuestIPv6, 58, na[54:86])
			require.Equal(t, uint16(0), wantCsum)
		}

		badNS := buildNDPNS(tapCfg.GuestMAC, tapCfg.GuestIPv6, netip.MustParseAddr("fe80::9999").As16())
		_, ok := bowlvs.SynthesizeNDPNA(badNS, tapCfg, proxyCfg)
		require.False(t, ok)
	})

	t.Run("TokenBucketAndEDTPacingEnforceRateAndHorizon", func(t *testing.T) {
		var st bowlvs.RateState
		st, ok := bowlvs.TokenBucketAllow(st, 1_000_000_000, 65536, 100_000)
		require.True(t, ok)
		st, ok = bowlvs.TokenBucketAllow(st, 1_000_000_000, 65536, 100_000)
		require.True(t, ok)
		_, ok = bowlvs.TokenBucketAllow(st, 1_000_000_000, 1000, 100_000)
		require.False(t, ok)
		_, ok = bowlvs.TokenBucketAllow(st, 1_100_000_000, 5000, 100_000)
		require.True(t, ok)

		var edtState bowlvs.RateState
		edtState, ts1, ok := bowlvs.ComputeEDTTimestamp(edtState, 1_000_000_000, 1000, 1_000_000, 2_000_000_000)
		require.True(t, ok)
		require.Equal(t, uint64(1_001_000_000), ts1)
		edtState, ts2, ok := bowlvs.ComputeEDTTimestamp(edtState, 1_000_000_000, 1000, 1_000_000, 2_000_000_000)
		require.True(t, ok)
		require.Equal(t, uint64(1_002_000_000), ts2)
		_, _, ok = bowlvs.ComputeEDTTimestamp(edtState, 1_000_000_000, 3_000_000, 1_000_000, 2_000_000_000)
		require.False(t, ok)
	})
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

func buildARPRequest(srcMAC [6]byte, srcIP, dstIP [4]byte) []byte {
	frame := make([]byte, 42)
	for i := range 6 {
		frame[i] = 0xff
	}
	copy(frame[6:12], srcMAC[:])
	binary.BigEndian.PutUint16(frame[12:14], 0x0806)
	binary.BigEndian.PutUint16(frame[14:16], 1)
	binary.BigEndian.PutUint16(frame[16:18], 0x0800)
	frame[18] = 6
	frame[19] = 4
	binary.BigEndian.PutUint16(frame[20:22], 1)
	copy(frame[22:28], srcMAC[:])
	copy(frame[28:32], srcIP[:])
	copy(frame[38:42], dstIP[:])
	return frame
}

func buildNDPNS(srcMAC [6]byte, srcIP, targetIP [16]byte) []byte {
	frame := make([]byte, 86)
	frame[0] = 0x33
	frame[1] = 0x33
	frame[2] = 0xff
	copy(frame[3:6], targetIP[13:16])
	copy(frame[6:12], srcMAC[:])
	binary.BigEndian.PutUint16(frame[12:14], 0x86DD)
	frame[14] = 0x60
	binary.BigEndian.PutUint16(frame[18:20], 32)
	frame[20] = 58
	frame[21] = 255
	copy(frame[22:38], srcIP[:])
	copy(frame[38:54], targetIP[:])
	frame[54] = 135
	frame[55] = 0
	copy(frame[62:78], targetIP[:])
	frame[78] = 1
	frame[79] = 1
	copy(frame[80:86], srcMAC[:])
	csum := bowlvs.TransportChecksumV6(srcIP, targetIP, 58, frame[54:86])
	binary.BigEndian.PutUint16(frame[56:58], csum)
	return frame
}
