package bpf

import (
	"encoding/binary"
	"unsafe"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
)

const ProgramName = "bowl_tap_guard"

const (
	rulesMapName       = "sandbox_rules"
	rulesMapMaxEntries = 4096

	skbOffsetIfIndex int16 = 40
	skbOffsetData    int16 = 76
	skbOffsetDataEnd int16 = 80

	tcActOK   = 0
	tcActShot = 2

	ethHeaderLen = 14
	arpFrameLen  = 42
	ipv4MinEnd   = 34
	tcpMinLen    = 20

	etherTypeARP        uint16 = 0x0806
	etherTypeIPv4       uint16 = 0x0800
	arpHardwareEthernet uint16 = 1
	arpOpRequest        uint16 = 1
	arpOpReply          uint16 = 2
	ipProtoTCP                 = 6
	ipv4FragMask        uint16 = 0x3FFF

	ipv4Version    = 4
	ipv4MinIHL     = 5
	ipv4IHLMask    = 0x0f
	arpEthAddrLen  = 6
	arpIPv4AddrLen = 4

	stackOffIfIndexKey int16 = -4

	ethOffSrcMAC     int16 = 6
	ethOffSrcMACHigh int16 = 10
	ethOffEtherType  int16 = 12

	ipv4OffVerIHL  int16 = 14
	ipv4OffFragOff int16 = 20
	ipv4OffProto   int16 = 23
	ipv4OffSrcIP   int16 = 26
	ipv4OffDstIP   int16 = 30

	tcpOffDstPort int16 = 2

	arpOffHType   int16 = 14
	arpOffPType   int16 = 16
	arpOffHLen    int16 = 18
	arpOffPLen    int16 = 19
	arpOffOp      int16 = 20
	arpOffSHA     int16 = 22
	arpOffSHAHigh int16 = 26
	arpOffSPA     int16 = 28
	arpOffTPA     int16 = 38
)

type TAPRule struct {
	GuestMAC  [6]byte
	ProxyPort [2]byte
	GuestIP   [4]byte
	HostIP    [4]byte
}

const (
	tapRuleSize         = int(unsafe.Sizeof(TAPRule{}))
	tapRuleOffGuestMAC  = int16(unsafe.Offsetof(TAPRule{}.GuestMAC))
	tapRuleOffProxyPort = int16(unsafe.Offsetof(TAPRule{}.ProxyPort))
	tapRuleOffGuestIP   = int16(unsafe.Offsetof(TAPRule{}.GuestIP))
	tapRuleOffHostIP    = int16(unsafe.Offsetof(TAPRule{}.HostIP))
)

var (
	_ [16 - tapRuleSize]byte
	_ [tapRuleSize - 16]byte
)

func NewTAPRule(guestMAC [6]byte, proxyPort uint16, guestIP, hostIP [4]byte) TAPRule {
	var r TAPRule
	r.GuestMAC = guestMAC
	binary.BigEndian.PutUint16(r.ProxyPort[:], proxyPort)
	r.GuestIP = guestIP
	r.HostIP = hostIP
	return r
}

func (r *TAPRule) SetProxyPort(port uint16) {
	binary.BigEndian.PutUint16(r.ProxyPort[:], port)
}

func htonsForByteOrder(v uint16, bo binary.ByteOrder) uint16 {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], v)
	return bo.Uint16(b[:])
}

func RulesMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name:       rulesMapName,
		Type:       ebpf.Hash,
		KeySize:    4,
		ValueSize:  uint32(tapRuleSize),
		MaxEntries: rulesMapMaxEntries,
	}
}

func NewTAPGuardProgramSpec(rulesMapFD int) *ebpf.ProgramSpec {
	return &ebpf.ProgramSpec{
		Name:         ProgramName,
		Type:         ebpf.SchedCLS,
		License:      "Dual MIT/GPL",
		Instructions: buildTAPGuardInstructions(rulesMapFD, binary.NativeEndian),
	}
}

func buildTAPGuardInstructions(rulesMapFD int, bo binary.ByteOrder) asm.Instructions {
	if bo == nil {
		bo = binary.NativeEndian
	}

	const (
		labelCheckARP = "check_arp"
		labelARPOpOK  = "arp_op_ok"
		labelDrop     = "drop"
	)

	ethARP := int32(htonsForByteOrder(etherTypeARP, bo))
	ethIPv4 := int32(htonsForByteOrder(etherTypeIPv4, bo))
	arpHrdEth := int32(htonsForByteOrder(arpHardwareEthernet, bo))
	arpOpReq := int32(htonsForByteOrder(arpOpRequest, bo))
	arpOpRep := int32(htonsForByteOrder(arpOpReply, bo))
	fragMask := int32(htonsForByteOrder(ipv4FragMask, bo))

	return asm.Instructions{
		asm.Mov.Reg(asm.R6, asm.R1),

		asm.LoadMem(asm.R2, asm.R6, skbOffsetIfIndex, asm.Word),
		asm.StoreMem(asm.RFP, stackOffIfIndexKey, asm.R2, asm.Word),

		asm.LoadMapPtr(asm.R1, rulesMapFD),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, int32(stackOffIfIndexKey)),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, labelDrop),

		asm.Mov.Reg(asm.R7, asm.R0),

		asm.LoadMem(asm.R1, asm.R6, skbOffsetData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, skbOffsetDataEnd, asm.Word),

		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, ethHeaderLen),
		asm.JGT.Reg(asm.R3, asm.R2, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, ethOffSrcMAC, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapRuleOffGuestMAC, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, ethOffSrcMACHigh, asm.Half),
		asm.LoadMem(asm.R4, asm.R7, tapRuleOffGuestMAC+4, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, ethOffEtherType, asm.Half),
		asm.JEq.Imm(asm.R3, ethARP, labelCheckARP),
		asm.JNE.Imm(asm.R3, ethIPv4, labelDrop),

		asm.LoadMem(asm.R8, asm.R7, tapRuleOffProxyPort, asm.Half),
		asm.JEq.Imm(asm.R8, 0, labelDrop),

		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, ipv4MinEnd),
		asm.JGT.Reg(asm.R3, asm.R2, labelDrop),

		asm.LoadMem(asm.R4, asm.R1, ipv4OffVerIHL, asm.Byte),
		asm.Mov.Reg(asm.R3, asm.R4),
		asm.RSh.Imm(asm.R3, 4),
		asm.JNE.Imm(asm.R3, ipv4Version, labelDrop),
		asm.And.Imm(asm.R4, ipv4IHLMask),
		asm.JLT.Imm(asm.R4, ipv4MinIHL, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, ipv4OffFragOff, asm.Half),
		asm.And.Imm(asm.R3, fragMask),
		asm.JNE.Imm(asm.R3, 0, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, ipv4OffProto, asm.Byte),
		asm.JNE.Imm(asm.R3, ipProtoTCP, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, ipv4OffSrcIP, asm.Word),
		asm.LoadMem(asm.R5, asm.R7, tapRuleOffGuestIP, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R5, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, ipv4OffDstIP, asm.Word),
		asm.LoadMem(asm.R5, asm.R7, tapRuleOffHostIP, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R5, labelDrop),

		asm.LSh.Imm(asm.R4, 2),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, ethHeaderLen),
		asm.Add.Reg(asm.R3, asm.R4),

		asm.Mov.Reg(asm.R5, asm.R3),
		asm.Add.Imm(asm.R5, tcpMinLen),
		asm.JGT.Reg(asm.R5, asm.R2, labelDrop),

		asm.LoadMem(asm.R3, asm.R3, tcpOffDstPort, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R8, labelDrop),

		asm.Mov.Imm(asm.R0, tcActOK),
		asm.Return(),

		asm.Mov.Reg(asm.R3, asm.R1).WithSymbol(labelCheckARP),
		asm.Add.Imm(asm.R3, arpFrameLen),
		asm.JGT.Reg(asm.R3, asm.R2, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, arpOffHType, asm.Half),
		asm.JNE.Imm(asm.R3, arpHrdEth, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, arpOffPType, asm.Half),
		asm.JNE.Imm(asm.R3, ethIPv4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, arpOffHLen, asm.Byte),
		asm.JNE.Imm(asm.R3, arpEthAddrLen, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, arpOffPLen, asm.Byte),
		asm.JNE.Imm(asm.R3, arpIPv4AddrLen, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, arpOffOp, asm.Half),
		asm.JEq.Imm(asm.R3, arpOpReq, labelARPOpOK),
		asm.JNE.Imm(asm.R3, arpOpRep, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, arpOffSHA, asm.Word).WithSymbol(labelARPOpOK),
		asm.LoadMem(asm.R4, asm.R7, tapRuleOffGuestMAC, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, arpOffSHAHigh, asm.Half),
		asm.LoadMem(asm.R4, asm.R7, tapRuleOffGuestMAC+4, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, arpOffSPA, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapRuleOffGuestIP, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, arpOffTPA, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, tapRuleOffHostIP, asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),

		asm.Mov.Imm(asm.R0, tcActOK),
		asm.Return(),

		asm.Mov.Imm(asm.R0, tcActShot).WithSymbol(labelDrop),
		asm.Return(),
	}
}
