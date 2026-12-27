package bpf

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"
	"unsafe"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
)

const (
	etherTypeIPv6      uint16 = 0x86DD
	ipProtoICMP        byte   = 1
	ipProtoUDP         byte   = 17
	ipv4FlagDF         uint16 = 0x4000
	ipv4FlagMF         uint16 = 0x2000
	ipv4FragOffNonZero uint16 = 0x0001
)

var byteOrderCases = []struct {
	name string
	bo   binary.ByteOrder
}{
	{name: "little_endian", bo: binary.LittleEndian},
	{name: "big_endian", bo: binary.BigEndian},
}

func TestTAPRuleLayoutAndEncoding(t *testing.T) {
	if got := unsafe.Sizeof(TAPRule{}); got != 16 {
		t.Errorf("unsafe.Sizeof(TAPRule{}) = %d, want 16", got)
	}
	for _, off := range []struct {
		field string
		got   int16
		want  int16
	}{
		{field: "GuestMAC", got: tapRuleOffGuestMAC, want: 0},
		{field: "ProxyPort", got: tapRuleOffProxyPort, want: 6},
		{field: "GuestIP", got: tapRuleOffGuestIP, want: 8},
		{field: "HostIP", got: tapRuleOffHostIP, want: 12},
	} {
		if off.got != off.want {
			t.Errorf("offsetof(TAPRule.%s) = %d, want %d", off.field, off.got, off.want)
		}
	}

	const wantPort uint16 = 31280
	const updatedPort uint16 = 41234
	mac := [6]byte{0x02, 0x42, 0x0a, 0x00, 0x01, 0x02}
	guestIP := [4]byte{10, 200, 0, 2}
	hostIP := [4]byte{10, 200, 0, 1}

	for _, tc := range byteOrderCases {
		t.Run(tc.name, func(t *testing.T) {
			rule := NewTAPRule(mac, wantPort, guestIP, hostIP)
			var buf bytes.Buffer
			if err := binary.Write(&buf, tc.bo, rule); err != nil {
				t.Fatalf("binary.Write(TAPRule, %v) error = %v", tc.bo, err)
			}
			raw := buf.Bytes()
			if len(raw) != 16 {
				t.Fatalf("len(encoded TAPRule) = %d, want 16", len(raw))
			}
			if !bytes.Equal(raw[0:6], mac[:]) {
				t.Errorf("NewTAPRule encoded MAC = %x, want %x", raw[0:6], mac)
			}
			if gotPort := binary.BigEndian.Uint16(raw[6:8]); gotPort != wantPort {
				t.Errorf("NewTAPRule wire ProxyPort = %d, want %d", gotPort, wantPort)
			}
			if !bytes.Equal(raw[8:12], guestIP[:]) {
				t.Errorf("NewTAPRule wire GuestIP = %v, want %v", raw[8:12], guestIP)
			}
			if !bytes.Equal(raw[12:16], hostIP[:]) {
				t.Errorf("NewTAPRule wire HostIP = %v, want %v", raw[12:16], hostIP)
			}

			rule.SetProxyPort(updatedPort)
			buf.Reset()
			if err := binary.Write(&buf, tc.bo, rule); err != nil {
				t.Fatalf("binary.Write(updated TAPRule, %v) error = %v", tc.bo, err)
			}
			if gotPort := binary.BigEndian.Uint16(buf.Bytes()[6:8]); gotPort != updatedPort {
				t.Errorf("SetProxyPort(%d) wire ProxyPort = %d, want %d", updatedPort, gotPort, updatedPort)
			}
		})
	}
}

func TestRulesMapSpec(t *testing.T) {
	ms := RulesMapSpec()
	if ms.Name != rulesMapName {
		t.Errorf("RulesMapSpec().Name = %q, want %q", ms.Name, rulesMapName)
	}
	if ms.Type != ebpf.Hash {
		t.Errorf("RulesMapSpec().Type = %v, want %v", ms.Type, ebpf.Hash)
	}
	if ms.KeySize != 4 {
		t.Errorf("RulesMapSpec().KeySize = %d, want 4", ms.KeySize)
	}
	if ms.ValueSize != 16 {
		t.Errorf("RulesMapSpec().ValueSize = %d, want 16", ms.ValueSize)
	}
	if ms.MaxEntries == 0 {
		t.Errorf("RulesMapSpec().MaxEntries = 0, want > 0")
	}
}

func TestTAPGuardProgramSpec(t *testing.T) {
	ps := NewTAPGuardProgramSpec(42)
	if ps.Name != ProgramName {
		t.Errorf("NewTAPGuardProgramSpec(42).Name = %q, want %q", ps.Name, ProgramName)
	}
	if ps.Type != ebpf.SchedCLS {
		t.Errorf("NewTAPGuardProgramSpec(42).Type = %v, want %v", ps.Type, ebpf.SchedCLS)
	}
	if ps.License == "" {
		t.Errorf("NewTAPGuardProgramSpec(42).License = %q, want non-empty", ps.License)
	}
	if got := len(ps.Instructions); got < 50 || got > 120 {
		t.Errorf("len(NewTAPGuardProgramSpec(42).Instructions) = %d, want in [50, 120]", got)
	}

	symbols := make(map[string]int)
	for i, ins := range ps.Instructions {
		if sym := ins.Symbol(); sym != "" {
			if prev, dup := symbols[sym]; dup {
				t.Errorf("duplicate symbol %q at instruction %d (previous at %d)", sym, i, prev)
			}
			symbols[sym] = i
		}
	}
	for i, ins := range ps.Instructions {
		if ref := ins.Reference(); ref != "" {
			target, ok := symbols[ref]
			if !ok {
				t.Errorf("unresolved reference %q at instruction %d", ref, i)
				continue
			}
			if target <= i {
				t.Errorf("backward jump %q from %d to %d violates linear DAG", ref, i, target)
			}
		}
	}
}

func TestBuildTAPGuardInstructionsMarshal(t *testing.T) {
	if got, want := len(buildTAPGuardInstructions(42, nil)), len(buildTAPGuardInstructions(42, binary.NativeEndian)); got != want {
		t.Errorf("len(buildTAPGuardInstructions(42, nil)) = %d, want %d", got, want)
	}

	for _, tc := range byteOrderCases {
		t.Run(tc.name, func(t *testing.T) {
			insns := buildTAPGuardInstructions(42, tc.bo)

			if runtime.GOOS == "linux" {
				var out bytes.Buffer
				if err := insns.Marshal(&out, tc.bo); err != nil {
					t.Fatalf("insns.Marshal(%v) error = %v", tc.bo, err)
				}
				if out.Len() == 0 || out.Len()%8 != 0 {
					t.Errorf("insns.Marshal(%v) len = %d, want > 0 and multiple of 8", tc.bo, out.Len())
				}
				return
			}

			var sawLookup bool
			for i, ins := range insns {
				if ins.OpCode.JumpOp() == asm.Call {
					if got := asm.BuiltinFunc(ins.Constant); got != asm.FnMapLookupElem {
						t.Errorf("instruction %d helper = %v, want %v", i, got, asm.FnMapLookupElem)
					}
					sawLookup = true
					continue
				}
				if ins.Reference() != "" {
					ins.Offset = 1
				}
				var out bytes.Buffer
				if _, err := ins.Marshal(&out, tc.bo); err != nil {
					t.Errorf("instruction %d (%v) Marshal(%v) error = %v", i, ins, tc.bo, err)
				}
			}
			if !sawLookup {
				t.Errorf("buildTAPGuardInstructions(42, %v) missing %v call", tc.bo, asm.FnMapLookupElem)
			}
		})
	}
}

func TestTAPGuardBytecodeExecution(t *testing.T) {
	const (
		ifindex   uint32 = 7
		proxyPort uint16 = 41234
	)
	guestMAC := [6]byte{0x02, 0x42, 0x0a, 0x00, 0x00, 0x01}
	otherMAC := [6]byte{0x02, 0x42, 0x0a, 0x00, 0x00, 0x02}
	hostMAC := [6]byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	guestIP := [4]byte{10, 200, 0, 2}
	hostIP := [4]byte{10, 200, 0, 1}
	otherIP := [4]byte{10, 200, 0, 5}
	imdsIP := [4]byte{169, 254, 169, 254}

	ipv6Pkt := make([]byte, 60)
	copy(ipv6Pkt[6:12], guestMAC[:])
	binary.BigEndian.PutUint16(ipv6Pkt[12:14], etherTypeIPv6)

	cases := []struct {
		name      string
		ifindex   uint32
		preActive bool
		pkt       []byte
		want      uint64
	}{
		{
			name:    "valid TCP to proxy allowed DF set IHL=5",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActOK,
		},
		{
			name:    "valid TCP with IPv4 options IHL=6 allowed",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: 0, ihl: 6,
			}),
			want: tcActOK,
		},
		{
			name:    "missing map entry dropped",
			ifindex: ifindex + 1,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:      "pre-activation ProxyPort=0 drops TCP",
			ifindex:   ifindex,
			preActive: true,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:      "pre-activation ProxyPort=0 allows gateway ARP",
			ifindex:   ifindex,
			preActive: true,
			pkt: buildARPPacket(arpPacketOpts{
				ethSrc: guestMAC, sha: guestMAC, spa: guestIP, tpa: hostIP, op: arpOpRequest,
			}),
			want: tcActOK,
		},
		{
			name:    "valid ARP reply allowed",
			ifindex: ifindex,
			pkt: buildARPPacket(arpPacketOpts{
				ethSrc: guestMAC, sha: guestMAC, spa: guestIP, tpa: hostIP, op: arpOpReply,
			}),
			want: tcActOK,
		},
		{
			name:    "ARP to other sandbox IP dropped",
			ifindex: ifindex,
			pkt: buildARPPacket(arpPacketOpts{
				ethSrc: guestMAC, sha: guestMAC, spa: guestIP, tpa: otherIP, op: arpOpRequest,
			}),
			want: tcActShot,
		},
		{
			name:    "ARP with spoofed sender MAC dropped",
			ifindex: ifindex,
			pkt: buildARPPacket(arpPacketOpts{
				ethSrc: guestMAC, sha: otherMAC, spa: guestIP, tpa: hostIP, op: arpOpRequest,
			}),
			want: tcActShot,
		},
		{
			name:    "ARP with invalid op=3 dropped",
			ifindex: ifindex,
			pkt: buildARPPacket(arpPacketOpts{
				ethSrc: guestMAC, sha: guestMAC, spa: guestIP, tpa: hostIP, op: 3,
			}),
			want: tcActShot,
		},
		{
			name:    "spoofed Ethernet source MAC dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: otherMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "IPv6 dropped",
			ifindex: ifindex,
			pkt:     ipv6Pkt,
			want:    tcActShot,
		},
		{
			name:    "wrong TCP destination port dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: 5432, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "cross-sandbox destination IP dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: otherIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "IMDS destination IP dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: imdsIP,
				dstPort: 80, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "spoofed source IP dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: otherIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "UDP dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: 53, proto: ipProtoUDP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "ICMP dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoICMP, fragOff: ipv4FlagDF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "IPv4 fragment MF=1 dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FlagMF, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "IPv4 fragment non-zero offset dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FragOffNonZero, ihl: 5,
			}),
			want: tcActShot,
		},
		{
			name:    "truncated Ethernet frame dropped",
			ifindex: ifindex,
			pkt:     make([]byte, 13),
			want:    tcActShot,
		},
		{
			name:    "truncated IPv4 TCP frame dropped",
			ifindex: ifindex,
			pkt: buildTCPPacket(tcpPacketOpts{
				dstMAC: hostMAC, srcMAC: guestMAC, srcIP: guestIP, dstIP: hostIP,
				dstPort: proxyPort, proto: ipProtoTCP, fragOff: ipv4FlagDF, ihl: 6,
			})[:54],
			want: tcActShot,
		},
	}

	validRules := map[uint32]TAPRule{
		ifindex: NewTAPRule(guestMAC, proxyPort, guestIP, hostIP),
	}
	preActiveRules := map[uint32]TAPRule{
		ifindex: NewTAPRule(guestMAC, 0, guestIP, hostIP),
	}

	for _, boCase := range byteOrderCases {
		t.Run(boCase.name, func(t *testing.T) {
			insns := buildTAPGuardInstructions(99, boCase.bo)
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					rules := validRules
					if tc.preActive {
						rules = preActiveRules
					}
					got := execTAPGuardVM(t, insns, boCase.bo, tc.ifindex, rules, tc.pkt)
					if got != tc.want {
						t.Errorf("execTAPGuardVM(ifindex=%d) = %s, want %s",
							tc.ifindex, verdictName(got), verdictName(tc.want))
					}
				})
			}
		})
	}
}
