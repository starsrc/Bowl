package bpf

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/cilium/ebpf/asm"
)

type tcpPacketOpts struct {
	dstMAC  [6]byte
	srcMAC  [6]byte
	srcIP   [4]byte
	dstIP   [4]byte
	dstPort uint16
	proto   byte
	fragOff uint16
	ihl     byte
}

func buildTCPPacket(opts tcpPacketOpts) []byte {
	ipLen := int(opts.ihl) * 4
	pkt := make([]byte, ethHeaderLen+ipLen+tcpMinLen)
	copy(pkt[0:6], opts.dstMAC[:])
	copy(pkt[ethOffSrcMAC:ethOffSrcMAC+6], opts.srcMAC[:])
	binary.BigEndian.PutUint16(pkt[ethOffEtherType:ethOffEtherType+2], etherTypeIPv4)
	pkt[ipv4OffVerIHL] = (ipv4Version << 4) | (opts.ihl & ipv4IHLMask)
	binary.BigEndian.PutUint16(pkt[ipv4OffFragOff:ipv4OffFragOff+2], opts.fragOff)
	pkt[ipv4OffProto] = opts.proto
	copy(pkt[ipv4OffSrcIP:ipv4OffSrcIP+4], opts.srcIP[:])
	copy(pkt[ipv4OffDstIP:ipv4OffDstIP+4], opts.dstIP[:])
	tcpOff := ethHeaderLen + ipLen
	binary.BigEndian.PutUint16(pkt[tcpOff:tcpOff+2], 50000)
	binary.BigEndian.PutUint16(pkt[tcpOff+int(tcpOffDstPort):tcpOff+int(tcpOffDstPort)+2], opts.dstPort)
	return pkt
}

type arpPacketOpts struct {
	ethSrc [6]byte
	sha    [6]byte
	spa    [4]byte
	tpa    [4]byte
	op     uint16
}

func buildARPPacket(opts arpPacketOpts) []byte {
	pkt := make([]byte, arpFrameLen)
	copy(pkt[0:6], []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	copy(pkt[ethOffSrcMAC:ethOffSrcMAC+6], opts.ethSrc[:])
	binary.BigEndian.PutUint16(pkt[ethOffEtherType:ethOffEtherType+2], etherTypeARP)
	binary.BigEndian.PutUint16(pkt[arpOffHType:arpOffHType+2], arpHardwareEthernet)
	binary.BigEndian.PutUint16(pkt[arpOffPType:arpOffPType+2], etherTypeIPv4)
	pkt[arpOffHLen] = arpEthAddrLen
	pkt[arpOffPLen] = arpIPv4AddrLen
	binary.BigEndian.PutUint16(pkt[arpOffOp:arpOffOp+2], opts.op)
	copy(pkt[arpOffSHA:arpOffSHA+6], opts.sha[:])
	copy(pkt[arpOffSPA:arpOffSPA+4], opts.spa[:])
	copy(pkt[arpOffTPA:arpOffTPA+4], opts.tpa[:])
	return pkt
}

func verdictName(v uint64) string {
	switch v {
	case tcActOK:
		return fmt.Sprintf("TC_ACT_OK (%d)", v)
	case tcActShot:
		return fmt.Sprintf("TC_ACT_SHOT (%d)", v)
	default:
		return fmt.Sprintf("unknown (%d)", v)
	}
}

func execTAPGuardVM(t *testing.T, insns asm.Instructions, bo binary.ByteOrder, ifindex uint32, rules map[uint32]TAPRule, pkt []byte) uint64 {
	t.Helper()

	symbols := make(map[string]int)
	for i, ins := range insns {
		if sym := ins.Symbol(); sym != "" {
			symbols[sym] = i
		}
	}

	const (
		ctxBase   uint64 = 0x100000
		pktBase   uint64 = 0x200000
		stackBase uint64 = 0x300000
		mapBase   uint64 = 0x400000
		stackSize        = 512
	)

	var ctxMem [96]byte
	bo.PutUint32(ctxMem[skbOffsetIfIndex:], ifindex)
	bo.PutUint32(ctxMem[skbOffsetData:], uint32(pktBase))
	bo.PutUint32(ctxMem[skbOffsetDataEnd:], uint32(pktBase)+uint32(len(pkt)))

	var stackMem [stackSize]byte
	var mapValMem [16]byte
	hasMapVal := false

	readSlice := func(addr uint64, size int) []byte {
		t.Helper()
		switch {
		case addr >= ctxBase && addr+uint64(size) <= ctxBase+uint64(len(ctxMem)):
			off := addr - ctxBase
			return ctxMem[off : off+uint64(size)]
		case addr >= pktBase && addr+uint64(size) <= pktBase+uint64(len(pkt)):
			off := addr - pktBase
			return pkt[off : off+uint64(size)]
		case addr >= stackBase && addr+uint64(size) <= stackBase+stackSize:
			off := addr - stackBase
			return stackMem[off : off+uint64(size)]
		case hasMapVal && addr >= mapBase && addr+uint64(size) <= mapBase+uint64(len(mapValMem)):
			off := addr - mapBase
			return mapValMem[off : off+uint64(size)]
		default:
			t.Fatalf("out-of-bounds memory access at 0x%x (size %d)", addr, size)
			return nil
		}
	}

	var regs [11]uint64
	regs[1] = ctxBase
	regs[10] = stackBase + stackSize

	for pc := 0; pc < len(insns); pc++ {
		ins := insns[pc]
		class := ins.OpCode.Class()

		switch class {
		case asm.LdClass:
			regs[ins.Dst] = uint64(ins.Constant)
		case asm.LdXClass:
			addr := uint64(int64(regs[ins.Src]) + int64(ins.Offset))
			switch ins.OpCode.Size() {
			case asm.Byte:
				regs[ins.Dst] = uint64(readSlice(addr, 1)[0])
			case asm.Half:
				regs[ins.Dst] = uint64(bo.Uint16(readSlice(addr, 2)))
			case asm.Word:
				regs[ins.Dst] = uint64(bo.Uint32(readSlice(addr, 4)))
			default:
				t.Fatalf("unsupported LdX size at pc=%d: %v", pc, ins)
			}
		case asm.StXClass:
			addr := uint64(int64(regs[ins.Dst]) + int64(ins.Offset))
			switch ins.OpCode.Size() {
			case asm.Word:
				bo.PutUint32(readSlice(addr, 4), uint32(regs[ins.Src]))
			default:
				t.Fatalf("unsupported StX size at pc=%d: %v", pc, ins)
			}
		case asm.ALU64Class:
			var val uint64
			if ins.OpCode.Source() == asm.ImmSource {
				val = uint64(ins.Constant)
			} else {
				val = regs[ins.Src]
			}
			switch ins.OpCode.ALUOp() {
			case asm.Mov:
				regs[ins.Dst] = val
			case asm.Add:
				regs[ins.Dst] += val
			case asm.And:
				regs[ins.Dst] &= val
			case asm.LSh:
				regs[ins.Dst] <<= val
			case asm.RSh:
				regs[ins.Dst] >>= val
			default:
				t.Fatalf("unsupported ALU64 op at pc=%d: %v", pc, ins)
			}
		case asm.JumpClass:
			jop := ins.OpCode.JumpOp()
			if jop == asm.Exit {
				return regs[0]
			}
			if jop == asm.Call {
				if asm.BuiltinFunc(ins.Constant) != asm.FnMapLookupElem {
					t.Fatalf("unexpected helper call at pc=%d: %v", pc, ins.Constant)
				}
				key := bo.Uint32(readSlice(regs[2], 4))
				if rule, ok := rules[key]; ok {
					var b bytes.Buffer
					if err := binary.Write(&b, bo, rule); err != nil {
						t.Fatalf("encode rule: %v", err)
					}
					copy(mapValMem[:], b.Bytes())
					hasMapVal = true
					regs[0] = mapBase
				} else {
					regs[0] = 0
				}
				continue
			}

			var rhs uint64
			if ins.OpCode.Source() == asm.ImmSource {
				rhs = uint64(ins.Constant)
			} else {
				rhs = regs[ins.Src]
			}
			var taken bool
			switch jop {
			case asm.JEq:
				taken = regs[ins.Dst] == rhs
			case asm.JNE:
				taken = regs[ins.Dst] != rhs
			case asm.JGT:
				taken = regs[ins.Dst] > rhs
			case asm.JLT:
				taken = regs[ins.Dst] < rhs
			default:
				t.Fatalf("unsupported Jump op at pc=%d: %v", pc, ins)
			}
			if taken {
				target, ok := symbols[ins.Reference()]
				if !ok {
					t.Fatalf("unresolved jump target %q at pc=%d", ins.Reference(), pc)
				}
				pc = target - 1
			}
		default:
			t.Fatalf("unsupported instruction class at pc=%d: %v", pc, ins)
		}
	}
	t.Fatalf("program exited without RETURN")
	return tcActShot
}
