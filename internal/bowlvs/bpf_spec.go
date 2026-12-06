package bowlvs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
)

const (
	skbOffLen            = int16(0)
	skbOffIngressIfIndex = int16(36)
	skbOffIfIndex        = int16(40)
	skbOffData           = int16(76)
	skbOffDataEnd        = int16(80)
	skbOffTstamp         = int16(152)

	tapOffGuestIPv4  = int16(0)
	tapOffNATIPv4    = int16(4)
	tapOffGuestIPv6  = int16(8)
	tapOffNATIPv6    = int16(24)
	tapOffGuestMAC   = int16(40)
	tapOffGatewayMAC = int16(46)
	tapOffRateBPS    = int16(56)

	proxyOffGatewayIPv4     = int16(0)
	proxyOffDNSListenerIPv4 = int16(4)
	proxyOffGatewayIPv6LL   = int16(8)
	proxyOffGatewayIPv6ULA  = int16(24)
	proxyOffDNSListenerIPv6 = int16(40)
	proxyOffGatewayMAC      = int16(56)
	proxyOffTCPProxyPort    = int16(62)
	proxyOffDNSPort         = int16(64)

	rateOffLastNS   = int16(0)
	rateOffTokens   = int16(8)
	rateOffLastEDT  = int16(16)
	rateMinBurst    = int32(131072)
	nsPerSecond     = int64(1_000_000_000)
	edtMaxHorizonNS = int64(DefaultEDTHorizonNsec)

	stackKeyU32      = int16(-4)
	stackLPMV4       = int16(-16)
	stackLPMV6       = int16(-40)
	stackSockTuple   = int16(-80)
	stackScratch     = int16(-128)
	stackSavedOldIP4 = int16(-132)
	stackSavedNewIP4 = int16(-136)
	stackNDPBuf      = int16(-256)
)

func BuildCollectionSpec(proxyCfg ProxyConfig) (*ebpf.CollectionSpec, error) {
	proxyBytes, err := proxyCfg.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("marshal proxy config: %w", err)
	}

	v4Contents := make([]ebpf.MapKV, 0, len(defaultSSRFDenyIPv4))
	for _, p := range defaultSSRFDenyIPv4 {
		keyBytes, kErr := LPMKeyV4{
			PrefixLen: uint32(p.Bits()),
			Addr:      p.Masked().Addr().As4(),
		}.MarshalBinary()
		if kErr != nil {
			return nil, fmt.Errorf("marshal ssrf v4 key: %w", kErr)
		}
		v4Contents = append(v4Contents, ebpf.MapKV{Key: keyBytes, Value: []byte{1}})
	}

	v6Contents := make([]ebpf.MapKV, 0, len(defaultSSRFDenyIPv6))
	for _, p := range defaultSSRFDenyIPv6 {
		keyBytes, kErr := LPMKeyV6{
			PrefixLen: uint32(p.Bits()),
			Addr:      p.Masked().Addr().As16(),
		}.MarshalBinary()
		if kErr != nil {
			return nil, fmt.Errorf("marshal ssrf v6 key: %w", kErr)
		}
		v6Contents = append(v6Contents, ebpf.MapKV{Key: keyBytes, Value: []byte{1}})
	}

	keyZero := make([]byte, 4)

	maps := map[string]*ebpf.MapSpec{
		MapTapConfig: {
			Name:       MapTapConfig,
			Type:       ebpf.Hash,
			KeySize:    4,
			ValueSize:  TapConfigSize,
			MaxEntries: 4096,
		},
		MapNAT4ToTap: {
			Name:       MapNAT4ToTap,
			Type:       ebpf.Hash,
			KeySize:    4,
			ValueSize:  4,
			MaxEntries: 4096,
		},
		MapNAT6ToTap: {
			Name:       MapNAT6ToTap,
			Type:       ebpf.Hash,
			KeySize:    16,
			ValueSize:  4,
			MaxEntries: 4096,
		},
		MapSSRFDenyV4: {
			Name:       MapSSRFDenyV4,
			Type:       ebpf.LPMTrie,
			KeySize:    LPMKeyV4Size,
			ValueSize:  1,
			MaxEntries: 1024,
			Flags:      BPFFlagNoPrealloc,
			Contents:   v4Contents,
		},
		MapSSRFDenyV6: {
			Name:       MapSSRFDenyV6,
			Type:       ebpf.LPMTrie,
			KeySize:    LPMKeyV6Size,
			ValueSize:  1,
			MaxEntries: 1024,
			Flags:      BPFFlagNoPrealloc,
			Contents:   v6Contents,
		},
		MapRateState: {
			Name:       MapRateState,
			Type:       ebpf.Hash,
			KeySize:    4,
			ValueSize:  RateStateSize,
			MaxEntries: 4096,
		},
		MapProxyConfig: {
			Name:       MapProxyConfig,
			Type:       ebpf.Array,
			KeySize:    4,
			ValueSize:  ProxyConfigSize,
			MaxEntries: 1,
			Contents:   []ebpf.MapKV{{Key: keyZero, Value: proxyBytes}},
		},
		MapStats: {
			Name:       MapStats,
			Type:       ebpf.Array,
			KeySize:    4,
			ValueSize:  8,
			MaxEntries: StatCount,
		},
	}

	progs := map[string]*ebpf.ProgramSpec{
		ProgTCXIngress: {
			Name:         ProgTCXIngress,
			Type:         ebpf.SchedCLS,
			AttachType:   ebpf.AttachTCXIngress,
			License:      "GPL",
			Instructions: buildTCXIngressInstructions(),
		},
		ProgTCXEgress: {
			Name:         ProgTCXEgress,
			Type:         ebpf.SchedCLS,
			AttachType:   ebpf.AttachTCXEgress,
			License:      "GPL",
			Instructions: buildTCXEgressInstructions(),
		},
	}

	spec := &ebpf.CollectionSpec{
		Maps:     maps,
		Programs: progs,
	}
	if err := ValidateCollectionSpec(spec); err != nil {
		return nil, err
	}
	return spec, nil
}

func emit(out *asm.Instructions, ops ...asm.Instruction) {
	*out = append(*out, ops...)
}

func emitPullAndBoundsCheck(out *asm.Instructions, minBytes int32, dropLabel string) {
	emit(out,
		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, minBytes),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, dropLabel),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, minBytes),
		asm.JGT.Reg(asm.R3, asm.R2, dropLabel),
	)
}

func emitCompareBytes6(out *asm.Instructions, regA asm.Register, offA int16, regB asm.Register, offB int16, failLabel string) {
	*out = append(*out,
		asm.LoadMem(asm.R4, regA, offA, asm.Word),
		asm.LoadMem(asm.R5, regB, offB, asm.Word),
		asm.JNE.Reg(asm.R4, asm.R5, failLabel),
		asm.LoadMem(asm.R4, regA, offA+4, asm.Half),
		asm.LoadMem(asm.R5, regB, offB+4, asm.Half),
		asm.JNE.Reg(asm.R4, asm.R5, failLabel),
	)
}

func emitCompareBytes16(out *asm.Instructions, regA asm.Register, offA int16, regB asm.Register, offB int16, failLabel string) {
	*out = append(*out,
		asm.LoadMem(asm.R4, regA, offA, asm.DWord),
		asm.LoadMem(asm.R5, regB, offB, asm.DWord),
		asm.JNE.Reg(asm.R4, asm.R5, failLabel),
		asm.LoadMem(asm.R4, regA, offA+8, asm.DWord),
		asm.LoadMem(asm.R5, regB, offB+8, asm.DWord),
		asm.JNE.Reg(asm.R4, asm.R5, failLabel),
	)
}

func emitIngressTokenBucket(out *asm.Instructions, passLabel, dropLabel string) {
	*out = append(*out,
		asm.LoadMem(asm.R4, asm.R7, tapOffRateBPS, asm.DWord),
		asm.JEq.Imm(asm.R4, 0, passLabel),

		asm.LoadMem(asm.R3, asm.R6, skbOffIfIndex, asm.Word),
		asm.StoreMem(asm.RFP, stackKeyU32, asm.R3, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(MapRateState),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackKeyU32)),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, passLabel),
		asm.Mov.Reg(asm.R9, asm.R0),

		asm.FnKtimeGetNs.Call(),
		asm.Mov.Reg(asm.R1, asm.R0),

		asm.LoadMem(asm.R2, asm.R9, rateOffLastNS, asm.DWord),
		asm.LoadMem(asm.R3, asm.R9, rateOffTokens, asm.DWord),
		asm.LoadMem(asm.R4, asm.R7, tapOffRateBPS, asm.DWord),

		asm.Mov.Reg(asm.R5, asm.R4),
		asm.JGE.Imm(asm.R5, rateMinBurst, passLabel+"_burst_ok"),
		asm.Mov.Imm(asm.R5, rateMinBurst),

		asm.JNE.Imm(asm.R2, 0, passLabel+"_has_ts").WithSymbol(passLabel+"_burst_ok"),
		asm.Mov.Reg(asm.R3, asm.R5),
		asm.StoreMem(asm.R9, rateOffLastNS, asm.R1, asm.DWord),
		asm.Ja.Label(passLabel+"_check_tokens"),

		asm.JLE.Reg(asm.R1, asm.R2, passLabel+"_check_tokens").WithSymbol(passLabel+"_has_ts"),
		asm.Mov.Reg(asm.R0, asm.R1),
		asm.Sub.Reg(asm.R0, asm.R2),
		asm.Mul.Reg(asm.R0, asm.R4),
		asm.LoadImm(asm.R4, nsPerSecond, asm.DWord),
		asm.Div.Reg(asm.R0, asm.R4),
		asm.JEq.Imm(asm.R0, 0, passLabel+"_check_tokens"),
		asm.Add.Reg(asm.R3, asm.R0),
		asm.JLE.Reg(asm.R3, asm.R5, passLabel+"_cap_ok"),
		asm.Mov.Reg(asm.R3, asm.R5),
		asm.StoreMem(asm.R9, rateOffLastNS, asm.R1, asm.DWord).WithSymbol(passLabel+"_cap_ok"),

		asm.LoadMem(asm.R4, asm.R6, skbOffLen, asm.Word).WithSymbol(passLabel+"_check_tokens"),
		asm.JLT.Reg(asm.R3, asm.R4, dropLabel),
		asm.Sub.Reg(asm.R3, asm.R4),
		asm.StoreMem(asm.R9, rateOffTokens, asm.R3, asm.DWord),
		asm.Ja.Label(passLabel),
	)
}

func emitIPv4ReplaceAddr(out *asm.Instructions, pktOff, l4CsumOff, l4Flags int32, oldStackOff, newStackOff int16, dropLabel string) {
	*out = append(*out,
		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, pktOff),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(newStackOff)),
		asm.Mov.Imm(asm.R4, 4),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkbStoreBytes.Call(),
		asm.JNE.Imm(asm.R0, 0, dropLabel),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, 24),
		asm.LoadMem(asm.R3, asm.RFP, oldStackOff, asm.Word),
		asm.LoadMem(asm.R4, asm.RFP, newStackOff, asm.Word),
		asm.Mov.Imm(asm.R5, 4),
		asm.FnL3CsumReplace.Call(),
		asm.JNE.Imm(asm.R0, 0, dropLabel),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, l4CsumOff),
		asm.LoadMem(asm.R3, asm.RFP, oldStackOff, asm.Word),
		asm.LoadMem(asm.R4, asm.RFP, newStackOff, asm.Word),
		asm.Mov.Imm(asm.R5, 4|l4Flags),
		asm.FnL4CsumReplace.Call(),
		asm.JNE.Imm(asm.R0, 0, dropLabel),
	)
}

func emitIPv6ReplaceAddr(out *asm.Instructions, pktOff, l4CsumOff, l4Flags int32, oldBase asm.Register, oldOff int16, newBase asm.Register, newOff int16, dropLabel string) {
	for i := int16(0); i < 16; i += 4 {
		*out = append(*out,
			asm.LoadMem(asm.R3, oldBase, oldOff+i, asm.Word),
			asm.StoreMem(asm.RFP, stackSavedOldIP4, asm.R3, asm.Word),
			asm.LoadMem(asm.R4, newBase, newOff+i, asm.Word),
			asm.StoreMem(asm.RFP, stackSavedNewIP4, asm.R4, asm.Word),

			asm.Mov.Reg(asm.R1, asm.R6),
			asm.Mov.Imm(asm.R2, pktOff+int32(i)),
			asm.Mov.Reg(asm.R3, asm.RFP),
			asm.Add.Imm(asm.R3, int32(stackSavedNewIP4)),
			asm.Mov.Imm(asm.R4, 4),
			asm.Mov.Imm(asm.R5, 0),
			asm.FnSkbStoreBytes.Call(),
			asm.JNE.Imm(asm.R0, 0, dropLabel),

			asm.Mov.Reg(asm.R1, asm.R6),
			asm.Mov.Imm(asm.R2, l4CsumOff),
			asm.LoadMem(asm.R3, asm.RFP, stackSavedOldIP4, asm.Word),
			asm.LoadMem(asm.R4, asm.RFP, stackSavedNewIP4, asm.Word),
			asm.Mov.Imm(asm.R5, 4|l4Flags),
			asm.FnL4CsumReplace.Call(),
			asm.JNE.Imm(asm.R0, 0, dropLabel),
		)
	}
}

func buildTCXIngressInstructions() asm.Instructions {
	var insns asm.Instructions

	emit(&insns,
		asm.Mov.Reg(asm.R6, asm.R1),

		asm.LoadMem(asm.R2, asm.R6, skbOffIngressIfIndex, asm.Word),
		asm.JNE.Imm(asm.R2, 0, "have_ifindex"),
		asm.LoadMem(asm.R2, asm.R6, skbOffIfIndex, asm.Word),

		asm.StoreMem(asm.RFP, stackKeyU32, asm.R2, asm.Word).WithSymbol("have_ifindex"),
		asm.LoadMapPtr(asm.R1, 0).WithReference(MapTapConfig),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackKeyU32)),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, "drop"),
		asm.Mov.Reg(asm.R7, asm.R0),

		asm.StoreImm(asm.RFP, stackKeyU32, 0, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(MapProxyConfig),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackKeyU32)),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, "drop"),
		asm.Mov.Reg(asm.R8, asm.R0),
	)

	emitPullAndBoundsCheck(&insns, 14, "drop")
	emitCompareBytes6(&insns, asm.R1, 6, asm.R7, tapOffGuestMAC, "drop")

	emit(&insns,
		asm.LoadMem(asm.R3, asm.R1, 12, asm.Half),
		asm.HostTo(asm.BE, asm.R3, asm.Half),
		asm.JEq.Imm(asm.R3, 0x0806, "handle_arp"),
		asm.JEq.Imm(asm.R3, 0x0800, "handle_ipv4"),
		asm.JEq.Imm(asm.R3, 0x86DD, "handle_ipv6"),
		asm.Ja.Label("drop"),
	)

	buildIngressARP(&insns)
	buildIngressIPv4(&insns)
	buildIngressIPv6(&insns)

	emit(&insns,
		asm.Mov.Imm(asm.R0, TCActOK).WithSymbol("pass"),
		asm.Return(),

		asm.Mov.Imm(asm.R0, TCActShot).WithSymbol("drop"),
		asm.Return(),
	)

	return insns
}

func buildIngressARP(insns *asm.Instructions) {
	emit(insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("handle_arp"),
		asm.Mov.Imm(asm.R2, 42),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 42),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 20, asm.Half),
		asm.HostTo(asm.BE, asm.R3, asm.Half),
		asm.JNE.Imm(asm.R3, 1, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 28, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapOffGuestIPv4, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 38, asm.Word),
		asm.LoadMem(asm.R4, asm.R8, proxyOffGatewayIPv4, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, "drop"),
	)
	emitCompareBytes6(insns, asm.R1, 22, asm.R7, tapOffGuestMAC, "drop")

	emit(insns,
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC+2, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+2, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC+4, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+4, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+6, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC+2, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+8, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC+4, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+10, asm.R3, asm.Half),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, 0),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(stackScratch)),
		asm.Mov.Imm(asm.R4, 12),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkbStoreBytes.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),

		asm.Mov.Imm(asm.R3, 2),
		asm.HostTo(asm.BE, asm.R3, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+2, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC+2, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+4, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC+4, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+6, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackScratch+8, asm.R3, asm.Word),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+12, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC+2, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+14, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC+4, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+16, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestIPv4, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+18, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestIPv4+2, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+20, asm.R3, asm.Half),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, 20),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(stackScratch)),
		asm.Mov.Imm(asm.R4, 22),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkbStoreBytes.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.LoadMem(asm.R2, asm.R6, skbOffIfIndex, asm.Word),
		asm.Mov.Imm(asm.R3, 0),
		asm.FnCloneRedirect.Call(),
		asm.Ja.Label("drop"),
	)
}

func buildIngressIPv4(insns *asm.Instructions) {
	emit(insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("handle_ipv4"),
		asm.Mov.Imm(asm.R2, 34),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 34),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 14, asm.Byte),
		asm.JNE.Imm(asm.R3, 0x45, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 20, asm.Half),
		asm.HostTo(asm.BE, asm.R3, asm.Half),
		asm.And.Imm(asm.R3, 0x3FFF),
		asm.JNE.Imm(asm.R3, 0, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 26, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapOffGuestIPv4, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, "drop"),
	)

	emitIngressTokenBucket(insns, "ipv4_rate_ok", "drop")

	emit(insns,
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word).WithSymbol("ipv4_rate_ok"),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 34),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 23, asm.Byte),
		asm.JEq.Imm(asm.R3, 17, "ipv4_udp"),
		asm.JEq.Imm(asm.R3, 6, "ipv4_tcp"),
		asm.Ja.Label("drop"),
	)

	emit(insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("ipv4_udp"),
		asm.Mov.Imm(asm.R2, 42),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 42),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 30, asm.Word),
		asm.LoadMem(asm.R4, asm.R8, proxyOffGatewayIPv4, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 36, asm.Half),
		asm.LoadMem(asm.R4, asm.R8, proxyOffDNSPort, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, "drop"),

		asm.LoadMem(asm.R3, asm.R7, tapOffGuestIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedOldIP4, asm.R3, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapOffNATIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedNewIP4, asm.R4, asm.Word),
	)
	emitIPv4ReplaceAddr(insns, 26, 40, BPFFlagPseudoHdr|BPFFlagMarkMangled0, stackSavedOldIP4, stackSavedNewIP4, "drop")

	emit(insns,
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedOldIP4, asm.R3, asm.Word),
		asm.LoadMem(asm.R4, asm.R8, proxyOffDNSListenerIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedNewIP4, asm.R4, asm.Word),
	)
	emitIPv4ReplaceAddr(insns, 30, 40, BPFFlagPseudoHdr|BPFFlagMarkMangled0, stackSavedOldIP4, stackSavedNewIP4, "drop")
	emit(insns, asm.Ja.Label("pass"))

	emit(insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("ipv4_tcp"),
		asm.Mov.Imm(asm.R2, 54),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 54),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 30, asm.Word),
		asm.LoadMem(asm.R4, asm.R8, proxyOffGatewayIPv4, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, "ipv4_tcp_ssrf"),
		asm.LoadMem(asm.R3, asm.R1, 36, asm.Half),
		asm.LoadMem(asm.R4, asm.R8, proxyOffDNSPort, asm.Half),
		asm.JEq.Reg(asm.R3, asm.R4, "ipv4_tcp_snat"),

		asm.LoadMem(asm.R3, asm.R1, 30, asm.Word).WithSymbol("ipv4_tcp_ssrf"),
		asm.StoreImm(asm.RFP, stackLPMV4, 32, asm.Word),
		asm.StoreMem(asm.RFP, stackLPMV4+4, asm.R3, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(MapSSRFDenyV4),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackLPMV4)),
		asm.FnMapLookupElem.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),

		asm.LoadMem(asm.R3, asm.R7, tapOffGuestIPv4, asm.Word).WithSymbol("ipv4_tcp_snat"),
		asm.StoreMem(asm.RFP, stackSavedOldIP4, asm.R3, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapOffNATIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedNewIP4, asm.R4, asm.Word),
	)
	emitIPv4ReplaceAddr(insns, 26, 50, BPFFlagPseudoHdr, stackSavedOldIP4, stackSavedNewIP4, "drop")

	emit(insns,
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 54),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R7, tapOffNATIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSockTuple, asm.R3, asm.Word),
		asm.LoadMem(asm.R3, asm.R1, 30, asm.Word),
		asm.StoreMem(asm.RFP, stackSockTuple+4, asm.R3, asm.Word),
		asm.LoadMem(asm.R3, asm.R1, 34, asm.Half),
		asm.StoreMem(asm.RFP, stackSockTuple+8, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R1, 36, asm.Half),
		asm.StoreMem(asm.RFP, stackSockTuple+10, asm.R3, asm.Half),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackSockTuple)),
		asm.Mov.Imm(asm.R3, 12),
		asm.LoadImm(asm.R4, BPFFlagCurrentNetNS, asm.DWord),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkLookupTcp.Call(),
		asm.JNE.Imm(asm.R0, 0, "ipv4_tcp_release_pass"),

		asm.LoadMem(asm.R3, asm.R8, proxyOffDNSListenerIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSockTuple+4, asm.R3, asm.Word),
		asm.LoadMem(asm.R3, asm.R8, proxyOffTCPProxyPort, asm.Half),
		asm.StoreMem(asm.RFP, stackSockTuple+10, asm.R3, asm.Half),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackSockTuple)),
		asm.Mov.Imm(asm.R3, 12),
		asm.LoadImm(asm.R4, BPFFlagCurrentNetNS, asm.DWord),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkLookupTcp.Call(),
		asm.JEq.Imm(asm.R0, 0, "drop"),

		asm.Mov.Reg(asm.R9, asm.R0).WithSymbol("ipv4_tcp_have_sk"),
		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Reg(asm.R2, asm.R9),
		asm.Mov.Imm(asm.R3, 0),
		asm.FnSkAssign.Call(),
		asm.StoreMem(asm.RFP, stackKeyU32, asm.R0, asm.Word),

		asm.Mov.Reg(asm.R1, asm.R9),
		asm.FnSkRelease.Call(),

		asm.LoadMem(asm.R0, asm.RFP, stackKeyU32, asm.Word),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.Ja.Label("pass"),

		asm.Mov.Reg(asm.R1, asm.R0).WithSymbol("ipv4_tcp_release_pass"),
		asm.FnSkRelease.Call(),
		asm.Ja.Label("pass"),
	)
}

func buildIngressIPv6(insns *asm.Instructions) {
	emit(insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("handle_ipv6"),
		asm.Mov.Imm(asm.R2, 54),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 54),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 14, asm.Byte),
		asm.RSh.Imm(asm.R3, 4),
		asm.JNE.Imm(asm.R3, 6, "drop"),
	)
	emitCompareBytes16(insns, asm.R1, 22, asm.R7, tapOffGuestIPv6, "drop")

	emit(insns,
		asm.LoadMem(asm.R3, asm.R1, 20, asm.Byte),
		asm.JEq.Imm(asm.R3, 58, "ipv6_ndp"),
		asm.JEq.Imm(asm.R3, 17, "ipv6_rate_udp"),
		asm.JEq.Imm(asm.R3, 6, "ipv6_rate_tcp"),
		asm.Ja.Label("drop"),
	)

	emit(insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("ipv6_ndp"),
		asm.Mov.Imm(asm.R2, 86),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 86),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 54, asm.Byte),
		asm.JNE.Imm(asm.R3, 135, "drop"),
		asm.LoadMem(asm.R3, asm.R1, 55, asm.Byte),
		asm.JNE.Imm(asm.R3, 0, "drop"),
	)
	emitCompareBytes16(insns, asm.R1, 62, asm.R8, proxyOffGatewayIPv6LL, "ipv6_ndp_check_ula")
	emit(insns, asm.Ja.Label("ipv6_ndp_reply"))
	emit(insns,
		asm.LoadMem(asm.R4, asm.R1, 62, asm.DWord).WithSymbol("ipv6_ndp_check_ula"),
		asm.LoadMem(asm.R5, asm.R8, proxyOffGatewayIPv6ULA, asm.DWord),
		asm.JNE.Reg(asm.R4, asm.R5, "drop"),
		asm.LoadMem(asm.R4, asm.R1, 70, asm.DWord),
		asm.LoadMem(asm.R5, asm.R8, proxyOffGatewayIPv6ULA+8, asm.DWord),
		asm.JNE.Reg(asm.R4, asm.R5, "drop"),
	)

	emit(insns,
		asm.LoadMem(asm.R3, asm.R1, 62, asm.DWord).WithSymbol("ipv6_ndp_reply"),
		asm.StoreMem(asm.RFP, stackNDPBuf, asm.R3, asm.DWord),
		asm.StoreMem(asm.RFP, stackNDPBuf+48, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R1, 70, asm.DWord),
		asm.StoreMem(asm.RFP, stackNDPBuf+8, asm.R3, asm.DWord),
		asm.StoreMem(asm.RFP, stackNDPBuf+56, asm.R3, asm.DWord),

		asm.LoadMem(asm.R3, asm.R7, tapOffGuestIPv6, asm.DWord),
		asm.StoreMem(asm.RFP, stackNDPBuf+16, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestIPv6+8, asm.DWord),
		asm.StoreMem(asm.RFP, stackNDPBuf+24, asm.R3, asm.DWord),

		asm.StoreImm(asm.RFP, stackNDPBuf+32, 0x20000000, asm.Word),
		asm.StoreImm(asm.RFP, stackNDPBuf+36, 0x3A000000, asm.Word),

		asm.StoreImm(asm.RFP, stackNDPBuf+40, 136, asm.Byte),
		asm.StoreImm(asm.RFP, stackNDPBuf+41, 0, asm.Byte),
		asm.StoreImm(asm.RFP, stackNDPBuf+42, 0, asm.Half),
		asm.StoreImm(asm.RFP, stackNDPBuf+44, 0x000000E0, asm.Word),
		asm.StoreImm(asm.RFP, stackNDPBuf+64, 2, asm.Byte),
		asm.StoreImm(asm.RFP, stackNDPBuf+65, 1, asm.Byte),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC, asm.Half),
		asm.StoreMem(asm.RFP, stackNDPBuf+66, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC+2, asm.Half),
		asm.StoreMem(asm.RFP, stackNDPBuf+68, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC+4, asm.Half),
		asm.StoreMem(asm.RFP, stackNDPBuf+70, asm.R3, asm.Half),

		asm.Mov.Imm(asm.R1, 0),
		asm.Mov.Imm(asm.R2, 0),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(stackNDPBuf)),
		asm.Mov.Imm(asm.R4, 40),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnCsumDiff.Call(),
		asm.JSLT.Imm(asm.R0, 0, "drop"),

		asm.Mov.Reg(asm.R5, asm.R0),
		asm.Mov.Imm(asm.R1, 0),
		asm.Mov.Imm(asm.R2, 0),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(stackNDPBuf+40)),
		asm.Mov.Imm(asm.R4, 32),
		asm.FnCsumDiff.Call(),
		asm.JSLT.Imm(asm.R0, 0, "drop"),

		asm.Mov.Reg32(asm.R1, asm.R0),
		asm.RSh.Imm32(asm.R1, 16),
		asm.And.Imm32(asm.R0, 0xffff),
		asm.Add.Reg32(asm.R0, asm.R1),
		asm.Mov.Reg32(asm.R1, asm.R0),
		asm.RSh.Imm32(asm.R1, 16),
		asm.And.Imm32(asm.R0, 0xffff),
		asm.Add.Reg32(asm.R0, asm.R1),
		asm.Xor.Imm32(asm.R0, 0xffff),
		asm.StoreMem(asm.RFP, stackNDPBuf+42, asm.R0, asm.Half),

		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC+2, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+2, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R7, tapOffGuestMAC+4, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+4, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+6, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC+2, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+8, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R8, proxyOffGatewayMAC+4, asm.Half),
		asm.StoreMem(asm.RFP, stackScratch+10, asm.R3, asm.Half),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, 0),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(stackScratch)),
		asm.Mov.Imm(asm.R4, 12),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkbStoreBytes.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),

		asm.StoreImm(asm.RFP, stackScratch, 0x00, asm.Byte),
		asm.StoreImm(asm.RFP, stackScratch+1, 0x20, asm.Byte),
		asm.StoreImm(asm.RFP, stackScratch+2, 58, asm.Byte),
		asm.StoreImm(asm.RFP, stackScratch+3, 255, asm.Byte),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, 18),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(stackScratch)),
		asm.Mov.Imm(asm.R4, 4),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkbStoreBytes.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, 22),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(stackNDPBuf)),
		asm.Mov.Imm(asm.R4, 32),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkbStoreBytes.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Imm(asm.R2, 54),
		asm.Mov.Reg(asm.R3, asm.RFP),
		asm.Add.Imm(asm.R3, int32(stackNDPBuf+40)),
		asm.Mov.Imm(asm.R4, 32),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkbStoreBytes.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.LoadMem(asm.R2, asm.R6, skbOffIfIndex, asm.Word),
		asm.Mov.Imm(asm.R3, 0),
		asm.FnCloneRedirect.Call(),
		asm.Ja.Label("drop"),
	)

	emit(insns, asm.StoreImm(asm.RFP, stackKeyU32, 17, asm.Word).WithSymbol("ipv6_rate_udp"))
	emit(insns, asm.Ja.Label("ipv6_rate"))
	emit(insns, asm.StoreImm(asm.RFP, stackKeyU32, 6, asm.Word).WithSymbol("ipv6_rate_tcp"))
	emit(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("ipv6_rate"))
	emitIngressTokenBucket(insns, "ipv6_dispatch_l4", "drop")

	emit(insns,
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word).WithSymbol("ipv6_dispatch_l4"),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 54),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),
		asm.LoadMem(asm.R3, asm.R1, 20, asm.Byte),
		asm.JEq.Imm(asm.R3, 17, "ipv6_udp"),
		asm.JEq.Imm(asm.R3, 6, "ipv6_tcp"),
		asm.Ja.Label("drop"),
	)

	emit(insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("ipv6_udp"),
		asm.Mov.Imm(asm.R2, 62),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 62),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 56, asm.Half),
		asm.LoadMem(asm.R4, asm.R8, proxyOffDNSPort, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, "drop"),
	)
	emitCompareBytes16(insns, asm.R1, 38, asm.R8, proxyOffGatewayIPv6LL, "ipv6_udp_check_ula")
	emit(insns, asm.Ja.Label("ipv6_udp_rewrite_ll"))
	emit(insns,
		asm.LoadMem(asm.R4, asm.R1, 38, asm.DWord).WithSymbol("ipv6_udp_check_ula"),
		asm.LoadMem(asm.R5, asm.R8, proxyOffGatewayIPv6ULA, asm.DWord),
		asm.JNE.Reg(asm.R4, asm.R5, "drop"),
		asm.LoadMem(asm.R4, asm.R1, 46, asm.DWord),
		asm.LoadMem(asm.R5, asm.R8, proxyOffGatewayIPv6ULA+8, asm.DWord),
		asm.JNE.Reg(asm.R4, asm.R5, "drop"),
	)
	emitIPv6ReplaceAddr(insns, 38, 60, BPFFlagPseudoHdr|BPFFlagMarkMangled0, asm.R8, proxyOffGatewayIPv6ULA, asm.R8, proxyOffDNSListenerIPv6, "drop")
	emit(insns, asm.Ja.Label("ipv6_udp_rewrite_src"))

	emit(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("ipv6_udp_rewrite_ll"))
	emitIPv6ReplaceAddr(insns, 38, 60, BPFFlagPseudoHdr|BPFFlagMarkMangled0, asm.R8, proxyOffGatewayIPv6LL, asm.R8, proxyOffDNSListenerIPv6, "drop")

	emit(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("ipv6_udp_rewrite_src"))
	emitIPv6ReplaceAddr(insns, 22, 60, BPFFlagPseudoHdr|BPFFlagMarkMangled0, asm.R7, tapOffGuestIPv6, asm.R7, tapOffNATIPv6, "drop")
	emit(insns, asm.Ja.Label("pass"))

	emit(insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("ipv6_tcp"),
		asm.Mov.Imm(asm.R2, 74),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 74),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R1, 56, asm.Half),
		asm.LoadMem(asm.R4, asm.R8, proxyOffDNSPort, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, "ipv6_tcp_ssrf"),
	)
	emitCompareBytes16(insns, asm.R1, 38, asm.R8, proxyOffGatewayIPv6LL, "ipv6_tcp_dns_ula")
	emit(insns, asm.Ja.Label("ipv6_tcp_snat"))
	emit(insns,
		asm.LoadMem(asm.R4, asm.R1, 38, asm.DWord).WithSymbol("ipv6_tcp_dns_ula"),
		asm.LoadMem(asm.R5, asm.R8, proxyOffGatewayIPv6ULA, asm.DWord),
		asm.JNE.Reg(asm.R4, asm.R5, "ipv6_tcp_ssrf"),
		asm.LoadMem(asm.R4, asm.R1, 46, asm.DWord),
		asm.LoadMem(asm.R5, asm.R8, proxyOffGatewayIPv6ULA+8, asm.DWord),
		asm.JEq.Reg(asm.R4, asm.R5, "ipv6_tcp_snat"),
	)

	emit(insns,
		asm.StoreImm(asm.RFP, stackLPMV6, 128, asm.Word).WithSymbol("ipv6_tcp_ssrf"),
		asm.LoadMem(asm.R3, asm.R1, 38, asm.Word),
		asm.StoreMem(asm.RFP, stackLPMV6+4, asm.R3, asm.Word),
		asm.LoadMem(asm.R3, asm.R1, 42, asm.Word),
		asm.StoreMem(asm.RFP, stackLPMV6+8, asm.R3, asm.Word),
		asm.LoadMem(asm.R3, asm.R1, 46, asm.Word),
		asm.StoreMem(asm.RFP, stackLPMV6+12, asm.R3, asm.Word),
		asm.LoadMem(asm.R3, asm.R1, 50, asm.Word),
		asm.StoreMem(asm.RFP, stackLPMV6+16, asm.R3, asm.Word),

		asm.LoadMapPtr(asm.R1, 0).WithReference(MapSSRFDenyV6),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackLPMV6)),
		asm.FnMapLookupElem.Call(),
		asm.JNE.Imm(asm.R0, 0, "drop"),

		asm.Mov.Imm(asm.R0, 0).WithSymbol("ipv6_tcp_snat"),
	)
	emitIPv6ReplaceAddr(insns, 22, 70, BPFFlagPseudoHdr, asm.R7, tapOffGuestIPv6, asm.R7, tapOffNATIPv6, "drop")

	emit(insns,
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 74),
		asm.JGT.Reg(asm.R3, asm.R2, "drop"),

		asm.LoadMem(asm.R3, asm.R7, tapOffNATIPv6, asm.DWord),
		asm.StoreMem(asm.RFP, stackSockTuple, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R7, tapOffNATIPv6+8, asm.DWord),
		asm.StoreMem(asm.RFP, stackSockTuple+8, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R1, 38, asm.DWord),
		asm.StoreMem(asm.RFP, stackSockTuple+16, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R1, 46, asm.DWord),
		asm.StoreMem(asm.RFP, stackSockTuple+24, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R1, 54, asm.Half),
		asm.StoreMem(asm.RFP, stackSockTuple+32, asm.R3, asm.Half),
		asm.LoadMem(asm.R3, asm.R1, 56, asm.Half),
		asm.StoreMem(asm.RFP, stackSockTuple+34, asm.R3, asm.Half),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackSockTuple)),
		asm.Mov.Imm(asm.R3, 36),
		asm.LoadImm(asm.R4, BPFFlagCurrentNetNS, asm.DWord),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkLookupTcp.Call(),
		asm.JNE.Imm(asm.R0, 0, "ipv6_tcp_release_pass"),

		asm.LoadMem(asm.R3, asm.R8, proxyOffDNSListenerIPv6, asm.DWord),
		asm.StoreMem(asm.RFP, stackSockTuple+16, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R8, proxyOffDNSListenerIPv6+8, asm.DWord),
		asm.StoreMem(asm.RFP, stackSockTuple+24, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R8, proxyOffTCPProxyPort, asm.Half),
		asm.StoreMem(asm.RFP, stackSockTuple+34, asm.R3, asm.Half),

		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackSockTuple)),
		asm.Mov.Imm(asm.R3, 36),
		asm.LoadImm(asm.R4, BPFFlagCurrentNetNS, asm.DWord),
		asm.Mov.Imm(asm.R5, 0),
		asm.FnSkLookupTcp.Call(),
		asm.JEq.Imm(asm.R0, 0, "drop"),

		asm.Mov.Reg(asm.R9, asm.R0).WithSymbol("ipv6_tcp_have_sk"),
		asm.Mov.Reg(asm.R1, asm.R6),
		asm.Mov.Reg(asm.R2, asm.R9),
		asm.Mov.Imm(asm.R3, 0),
		asm.FnSkAssign.Call(),
		asm.StoreMem(asm.RFP, stackKeyU32, asm.R0, asm.Word),

		asm.Mov.Reg(asm.R1, asm.R9),
		asm.FnSkRelease.Call(),

		asm.LoadMem(asm.R0, asm.RFP, stackKeyU32, asm.Word),
		asm.JNE.Imm(asm.R0, 0, "drop"),
		asm.Ja.Label("pass"),

		asm.Mov.Reg(asm.R1, asm.R0).WithSymbol("ipv6_tcp_release_pass"),
		asm.FnSkRelease.Call(),
		asm.Ja.Label("pass"),
	)
}

func emitEgressEDTPacing(out *asm.Instructions, passLabel, dropLabel string) {
	*out = append(*out,
		asm.LoadMem(asm.R4, asm.R7, tapOffRateBPS, asm.DWord).WithSymbol("egress_edt"),
		asm.JEq.Imm(asm.R4, 0, passLabel),

		asm.LoadMem(asm.R3, asm.R6, skbOffIfIndex, asm.Word),
		asm.StoreMem(asm.RFP, stackKeyU32, asm.R3, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(MapRateState),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackKeyU32)),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, passLabel),
		asm.Mov.Reg(asm.R9, asm.R0),

		asm.FnKtimeGetNs.Call(),
		asm.Mov.Reg(asm.R1, asm.R0),

		asm.LoadMem(asm.R2, asm.R6, skbOffLen, asm.Word),
		asm.LoadImm(asm.R3, nsPerSecond, asm.DWord),
		asm.Mul.Reg(asm.R2, asm.R3),
		asm.LoadMem(asm.R4, asm.R7, tapOffRateBPS, asm.DWord),
		asm.Div.Reg(asm.R2, asm.R4),

		asm.LoadMem(asm.R3, asm.R9, rateOffLastEDT, asm.DWord),
		asm.JGE.Reg(asm.R3, asm.R1, "egress_edt_have_base"),
		asm.Mov.Reg(asm.R3, asm.R1),

		asm.Add.Reg(asm.R3, asm.R2).WithSymbol("egress_edt_have_base"),
		asm.LoadImm(asm.R5, edtMaxHorizonNS, asm.DWord),
		asm.Add.Reg(asm.R5, asm.R1),
		asm.JGT.Reg(asm.R3, asm.R5, dropLabel),

		asm.StoreMem(asm.R9, rateOffLastEDT, asm.R3, asm.DWord),
		asm.StoreMem(asm.R6, skbOffTstamp, asm.R3, asm.DWord),
		asm.Ja.Label(passLabel),
	)
}

func buildTCXEgressInstructions() asm.Instructions {
	var insns asm.Instructions

	emit(&insns,
		asm.Mov.Reg(asm.R6, asm.R1),

		asm.LoadMem(asm.R2, asm.R6, skbOffIfIndex, asm.Word),
		asm.StoreMem(asm.RFP, stackKeyU32, asm.R2, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(MapTapConfig),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackKeyU32)),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, "egress_drop"),
		asm.Mov.Reg(asm.R7, asm.R0),

		asm.StoreImm(asm.RFP, stackKeyU32, 0, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(MapProxyConfig),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackKeyU32)),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, "egress_drop"),
		asm.Mov.Reg(asm.R8, asm.R0),
	)

	emitPullAndBoundsCheck(&insns, 14, "egress_drop")

	emit(&insns,
		asm.LoadMem(asm.R3, asm.R1, 12, asm.Half),
		asm.HostTo(asm.BE, asm.R3, asm.Half),
		asm.JEq.Imm(asm.R3, 0x0806, "egress_arp"),
		asm.JEq.Imm(asm.R3, 0x0800, "egress_ipv4"),
		asm.JEq.Imm(asm.R3, 0x86DD, "egress_ipv6"),
		asm.Ja.Label("egress_drop"),
	)

	emit(&insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("egress_arp"),
		asm.Mov.Imm(asm.R2, 42),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "egress_drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 42),
		asm.JGT.Reg(asm.R3, asm.R2, "egress_drop"),
		asm.LoadMem(asm.R3, asm.R1, 20, asm.Half),
		asm.HostTo(asm.BE, asm.R3, asm.Half),
		asm.JNE.Imm(asm.R3, 2, "egress_drop"),
	)
	emitCompareBytes6(&insns, asm.R1, 6, asm.R8, proxyOffGatewayMAC, "egress_drop")
	emitCompareBytes6(&insns, asm.R1, 0, asm.R7, tapOffGuestMAC, "egress_drop")
	emit(&insns, asm.Ja.Label("egress_pass"))

	emit(&insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("egress_ipv4"),
		asm.Mov.Imm(asm.R2, 42),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "egress_drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 42),
		asm.JGT.Reg(asm.R3, asm.R2, "egress_drop"),

		asm.LoadMem(asm.R3, asm.R1, 30, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapOffNATIPv4, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, "egress_drop"),

		asm.LoadMem(asm.R3, asm.R1, 23, asm.Byte),
		asm.JEq.Imm(asm.R3, 6, "egress_ipv4_tcp"),
		asm.JEq.Imm(asm.R3, 17, "egress_ipv4_udp"),
		asm.Ja.Label("egress_drop"),

		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("egress_ipv4_tcp"),
		asm.Mov.Imm(asm.R2, 54),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "egress_drop"),
		asm.LoadMem(asm.R3, asm.R7, tapOffNATIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedOldIP4, asm.R3, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapOffGuestIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedNewIP4, asm.R4, asm.Word),
	)
	emitIPv4ReplaceAddr(&insns, 30, 50, BPFFlagPseudoHdr, stackSavedOldIP4, stackSavedNewIP4, "egress_drop")
	emit(&insns, asm.Ja.Label("egress_edt"))

	emit(&insns,
		asm.LoadMem(asm.R3, asm.R1, 26, asm.Word).WithSymbol("egress_ipv4_udp"),
		asm.LoadMem(asm.R4, asm.R8, proxyOffDNSListenerIPv4, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, "egress_drop"),
		asm.LoadMem(asm.R3, asm.R1, 34, asm.Half),
		asm.LoadMem(asm.R4, asm.R8, proxyOffDNSPort, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, "egress_drop"),

		asm.LoadMem(asm.R3, asm.R7, tapOffNATIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedOldIP4, asm.R3, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapOffGuestIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedNewIP4, asm.R4, asm.Word),
	)
	emitIPv4ReplaceAddr(&insns, 30, 40, BPFFlagPseudoHdr|BPFFlagMarkMangled0, stackSavedOldIP4, stackSavedNewIP4, "egress_drop")

	emit(&insns,
		asm.LoadMem(asm.R3, asm.R8, proxyOffDNSListenerIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedOldIP4, asm.R3, asm.Word),
		asm.LoadMem(asm.R4, asm.R8, proxyOffGatewayIPv4, asm.Word),
		asm.StoreMem(asm.RFP, stackSavedNewIP4, asm.R4, asm.Word),
	)
	emitIPv4ReplaceAddr(&insns, 26, 40, BPFFlagPseudoHdr|BPFFlagMarkMangled0, stackSavedOldIP4, stackSavedNewIP4, "egress_drop")
	emit(&insns, asm.Ja.Label("egress_edt"))

	emit(&insns,
		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("egress_ipv6"),
		asm.Mov.Imm(asm.R2, 62),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "egress_drop"),
		asm.LoadMem(asm.R1, asm.R6, skbOffData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffDataEnd, asm.Word),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, 62),
		asm.JGT.Reg(asm.R3, asm.R2, "egress_drop"),

		asm.LoadMem(asm.R3, asm.R1, 20, asm.Byte),
		asm.JNE.Imm(asm.R3, 58, "egress_ipv6_data"),
		asm.LoadMem(asm.R3, asm.R1, 54, asm.Byte),
		asm.JNE.Imm(asm.R3, 136, "egress_drop"),
	)
	emitCompareBytes6(&insns, asm.R1, 6, asm.R8, proxyOffGatewayMAC, "egress_drop")
	emitCompareBytes6(&insns, asm.R1, 0, asm.R7, tapOffGuestMAC, "egress_drop")
	emit(&insns, asm.Ja.Label("egress_pass"))

	emit(&insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("egress_ipv6_data"))
	emitCompareBytes16(&insns, asm.R1, 38, asm.R7, tapOffNATIPv6, "egress_drop")
	emit(&insns,
		asm.LoadMem(asm.R3, asm.R1, 20, asm.Byte),
		asm.JEq.Imm(asm.R3, 6, "egress_ipv6_tcp"),
		asm.JEq.Imm(asm.R3, 17, "egress_ipv6_udp"),
		asm.Ja.Label("egress_drop"),

		asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("egress_ipv6_tcp"),
		asm.Mov.Imm(asm.R2, 74),
		asm.FnSkbPullData.Call(),
		asm.JNE.Imm(asm.R0, 0, "egress_drop"),
	)
	emitIPv6ReplaceAddr(&insns, 38, 70, BPFFlagPseudoHdr, asm.R7, tapOffNATIPv6, asm.R7, tapOffGuestIPv6, "egress_drop")
	emit(&insns, asm.Ja.Label("egress_edt"))

	emit(&insns,
		asm.LoadMem(asm.R3, asm.R1, 54, asm.Half).WithSymbol("egress_ipv6_udp"),
		asm.LoadMem(asm.R4, asm.R8, proxyOffDNSPort, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, "egress_drop"),
	)
	emitCompareBytes16(&insns, asm.R1, 22, asm.R8, proxyOffDNSListenerIPv6, "egress_drop")
	emitIPv6ReplaceAddr(&insns, 38, 60, BPFFlagPseudoHdr|BPFFlagMarkMangled0, asm.R7, tapOffNATIPv6, asm.R7, tapOffGuestIPv6, "egress_drop")
	emitIPv6ReplaceAddr(&insns, 22, 60, BPFFlagPseudoHdr|BPFFlagMarkMangled0, asm.R8, proxyOffDNSListenerIPv6, asm.R8, proxyOffGatewayIPv6ULA, "egress_drop")

	emitEgressEDTPacing(&insns, "egress_pass", "egress_drop")

	emit(&insns,
		asm.Mov.Imm(asm.R0, TCActOK).WithSymbol("egress_pass"),
		asm.Return(),

		asm.Mov.Imm(asm.R0, TCActShot).WithSymbol("egress_drop"),
		asm.Return(),
	)

	return insns
}

func ValidateCollectionSpec(spec *ebpf.CollectionSpec) error {
	if spec == nil {
		return errors.New("bowlvs: nil CollectionSpec")
	}

	requiredMaps := []string{
		MapTapConfig,
		MapNAT4ToTap,
		MapNAT6ToTap,
		MapSSRFDenyV4,
		MapSSRFDenyV6,
		MapRateState,
		MapProxyConfig,
		MapStats,
	}
	for _, name := range requiredMaps {
		if spec.Maps[name] == nil {
			return fmt.Errorf("bowlvs: missing required map %q", name)
		}
	}

	if spec.Maps[MapSSRFDenyV4].Type != ebpf.LPMTrie || spec.Maps[MapSSRFDenyV4].Flags&BPFFlagNoPrealloc == 0 {
		return errors.New("bowlvs: ssrf_deny_v4 must be LPMTrie with BPF_F_NO_PREALLOC")
	}
	if spec.Maps[MapSSRFDenyV6].Type != ebpf.LPMTrie || spec.Maps[MapSSRFDenyV6].Flags&BPFFlagNoPrealloc == 0 {
		return errors.New("bowlvs: ssrf_deny_v6 must be LPMTrie with BPF_F_NO_PREALLOC")
	}
	if len(spec.Maps[MapSSRFDenyV4].Contents) < len(defaultSSRFDenyIPv4) {
		return errors.New("bowlvs: ssrf_deny_v4 missing default SSRF deny prefixes")
	}
	if len(spec.Maps[MapSSRFDenyV6].Contents) < len(defaultSSRFDenyIPv6) {
		return errors.New("bowlvs: ssrf_deny_v6 missing default SSRF deny prefixes")
	}

	for _, progName := range []string{ProgTCXIngress, ProgTCXEgress} {
		prog := spec.Programs[progName]
		if prog == nil {
			return fmt.Errorf("bowlvs: missing required program %q", progName)
		}
		if prog.Type != ebpf.SchedCLS {
			return fmt.Errorf("bowlvs: program %q must be SchedCLS", progName)
		}
		if prog.License != "GPL" {
			return fmt.Errorf("bowlvs: program %q must declare GPL license", progName)
		}
		if _, err := MarshalLinuxInstructions(prog.Instructions, spec.Maps); err != nil {
			return fmt.Errorf("bowlvs: marshal program %q: %w", progName, err)
		}
	}

	return nil
}

func MarshalLinuxInstructions(insns asm.Instructions, maps map[string]*ebpf.MapSpec) ([]byte, error) {
	if len(insns) == 0 {
		return nil, errors.New("empty instruction sequence")
	}

	cloned := make(asm.Instructions, len(insns))
	copy(cloned, insns)

	symbols := make(map[string]int64)
	offsets := make([]int64, len(cloned))
	var pc int64
	for i := range cloned {
		offsets[i] = pc
		ins := &cloned[i]
		if ins.OpCode == asm.InvalidOpCode {
			return nil, fmt.Errorf("instruction %d: invalid opcode", i)
		}
		if ins.Dst > asm.R10 || ins.Src > asm.R10 {
			return nil, fmt.Errorf("instruction %d: register out of range (dst=%v src=%v)", i, ins.Dst, ins.Src)
		}
		if err := validateStackAlignment(i, *ins); err != nil {
			return nil, err
		}
		if sym := ins.Symbol(); sym != "" {
			if _, dup := symbols[sym]; dup {
				return nil, fmt.Errorf("instruction %d: duplicate symbol %q", i, sym)
			}
			symbols[sym] = pc
		}
		if ins.IsLoadFromMap() {
			ref := ins.Reference()
			if ref == "" || maps[ref] == nil {
				return nil, fmt.Errorf("instruction %d: unknown map reference %q", i, ref)
			}
			ins.Constant = 1
		}
		if ins.OpCode.IsDWordLoad() {
			pc += 2
		} else {
			pc++
		}
	}

	var buf bytes.Buffer
	buf.Grow(int(pc * 8))

	for i := range cloned {
		ins := cloned[i]
		off := ins.Offset
		if !ins.IsLoadFromMap() {
			if ref := ins.Reference(); ref != "" {
				targetPC, ok := symbols[ref]
				if !ok {
					return nil, fmt.Errorf("instruction %d: unsatisfied symbol reference %q", i, ref)
				}
				rel := targetPC - offsets[i] - 1
				if rel < math.MinInt16 || rel > math.MaxInt16 {
					return nil, fmt.Errorf("instruction %d: jump offset %d overflows int16", i, rel)
				}
				off = int16(rel)
			}
		}

		imm := int32(ins.Constant)
		if ins.IsBuiltinCall() {
			helperID := uint32(ins.Constant) & 0x0fffffff
			if helperID == 0 {
				return nil, fmt.Errorf("instruction %d: invalid helper id 0", i)
			}
			imm = int32(helperID)
		}

		regByte := uint8(ins.Dst&0x0f) | uint8((ins.Src&0x0f)<<4)
		var raw [8]byte
		raw[0] = uint8(ins.OpCode)
		raw[1] = regByte
		binary.LittleEndian.PutUint16(raw[2:4], uint16(off))
		binary.LittleEndian.PutUint32(raw[4:8], uint32(imm))
		buf.Write(raw[:])

		if ins.OpCode.IsDWordLoad() {
			var hi [8]byte
			binary.LittleEndian.PutUint32(hi[4:8], uint32(uint64(ins.Constant)>>32))
			buf.Write(hi[:])
		}
	}

	if runtime.GOOS == "linux" {
		var nativeBuf bytes.Buffer
		if err := cloned.Marshal(&nativeBuf, binary.LittleEndian); err != nil {
			return nil, fmt.Errorf("native linux marshal: %w", err)
		}
	}

	return buf.Bytes(), nil
}

func validateStackAlignment(index int, ins asm.Instruction) error {
	class := ins.OpCode.Class()
	isStackAccess := (class == asm.LdXClass && ins.Src == asm.RFP) ||
		((class == asm.StClass || class == asm.StXClass) && ins.Dst == asm.RFP)
	if !isStackAccess {
		return nil
	}
	size := ins.OpCode.Size().Sizeof()
	if size <= 0 {
		return fmt.Errorf("instruction %d: invalid stack access size", index)
	}
	off := int(ins.Offset)
	if off >= 0 || off < -512 || off+size > 0 {
		return fmt.Errorf("instruction %d: out-of-bounds stack access off %d size %d", index, off, size)
	}
	if off%size != 0 {
		return fmt.Errorf("instruction %d: misaligned stack access off %d size %d", index, off, size)
	}
	return nil
}
