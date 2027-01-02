//go:build linux

package net

import (
	"encoding/binary"
	"fmt"
	"math"
	"net/netip"
	"sync"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"golang.org/x/sys/unix"
)

const sbTableName = "bowl_sb"

var (
	guestIP4 = netip.MustParseAddr(GuestIP).As4()
	tapGWIP4 = netip.MustParseAddr(TapGatewayIP).As4()
)

type Firewall struct {
	mu            sync.Mutex
	nsFD          int
	conn          *nftables.Conn
	allowCIDRSet  *nftables.Set
	allowDynIPSet *nftables.Set
	allowL4Set    *nftables.Set
	denyCIDRSet   *nftables.Set
}

func NewFirewall(nsFD int, slot Slot, cp CompiledPolicy) (*Firewall, error) {
	conn, err := nftables.New(nftables.WithNetNSFd(nsFD), nftables.AsLasting())
	if err != nil {
		return nil, fmt.Errorf("net: open netns nftables: %w", err)
	}

	table := conn.AddTable(&nftables.Table{
		Family: nftables.TableFamilyINet,
		Name:   sbTableName,
	})

	globalDenySet := &nftables.Set{Table: table, Name: "global_deny_cidr", KeyType: nftables.TypeIPAddr, Interval: true}
	allowCIDRSet := &nftables.Set{Table: table, Name: "allow_cidr", KeyType: nftables.TypeIPAddr, Interval: true}
	allowDynIPSet := &nftables.Set{Table: table, Name: "allow_dyn_ip", KeyType: nftables.TypeIPAddr, HasTimeout: true}
	allowL4Set := &nftables.Set{
		Table:      table,
		Name:       "allow_l4",
		KeyType:    nftables.MustConcatSetType(nftables.TypeIPAddr, nftables.TypeInetProto, nftables.TypeInetService),
		HasTimeout: true,
	}
	denyCIDRSet := &nftables.Set{Table: table, Name: "deny_cidr", KeyType: nftables.TypeIPAddr, Interval: true}

	if err := conn.AddSet(globalDenySet, intervalElements(cp.GlobalDenyCIDRs)); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: add global_deny_cidr set: %w", err)
	}
	if err := conn.AddSet(allowCIDRSet, intervalElements(cp.AllowCIDRs)); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: add allow_cidr set: %w", err)
	}
	if err := conn.AddSet(allowDynIPSet, nil); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: add allow_dyn_ip set: %w", err)
	}
	if err := conn.AddSet(allowL4Set, l4Elements(cp.AllowL4Static, nil)); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: add allow_l4 set: %w", err)
	}
	if err := conn.AddSet(denyCIDRSet, intervalElements(cp.DenyCIDRs)); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: add deny_cidr set: %w", err)
	}

	l4AllowedSet := &nftables.Set{Table: table, Anonymous: true, Constant: true, KeyType: nftables.TypeInetProto}
	if err := conn.AddSet(l4AllowedSet, []nftables.SetElement{
		{Key: []byte{unix.IPPROTO_TCP}},
		{Key: []byte{unix.IPPROTO_UDP}},
		{Key: []byte{unix.IPPROTO_ICMP}},
	}); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: add l4_allowed anon set: %w", err)
	}
	tcpUDPSet := &nftables.Set{Table: table, Anonymous: true, Constant: true, KeyType: nftables.TypeInetProto}
	if err := conn.AddSet(tcpUDPSet, []nftables.SetElement{
		{Key: []byte{unix.IPPROTO_TCP}},
		{Key: []byte{unix.IPPROTO_UDP}},
	}); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: add tcp_udp anon set: %w", err)
	}

	hostIP4 := slot.HostIP.As4()

	prerouteNAT := conn.AddChain(&nftables.Chain{
		Name:     "preroute_nat",
		Table:    table,
		Type:     nftables.ChainTypeNAT,
		Hooknum:  nftables.ChainHookPrerouting,
		Priority: nftables.ChainPriorityNATDest,
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: prerouteNAT,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyNFPROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.NFPROTO_IPV4}},
			&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(VpeerName)},
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: hostIP4[:]},
			&expr.Immediate{Register: 1, Data: guestIP4[:]},
			&expr.NAT{Type: expr.NATTypeDestNAT, Family: unix.NFPROTO_IPV4, RegAddrMin: 1},
		},
	})

	postrouteNAT := conn.AddChain(&nftables.Chain{
		Name:     "postroute_nat",
		Table:    table,
		Type:     nftables.ChainTypeNAT,
		Hooknum:  nftables.ChainHookPostrouting,
		Priority: nftables.ChainPriorityNATSource,
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: postrouteNAT,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyNFPROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.NFPROTO_IPV4}},
			&expr.Meta{Key: expr.MetaKeyOIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(VpeerName)},
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 12, Len: 4},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: guestIP4[:]},
			&expr.Immediate{Register: 1, Data: hostIP4[:]},
			&expr.NAT{Type: expr.NATTypeSourceNAT, Family: unix.NFPROTO_IPV4, RegAddrMin: 1},
		},
	})

	dropPolicy := nftables.ChainPolicyDrop
	dnsPortBE := binaryutil.BigEndian.PutUint16(53)

	inputChain := conn.AddChain(&nftables.Chain{
		Name:     "input",
		Table:    table,
		Type:     nftables.ChainTypeFilter,
		Hooknum:  nftables.ChainHookInput,
		Priority: nftables.ChainPriorityFilter,
		Policy:   &dropPolicy,
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: inputChain,
		Exprs: []expr.Any{
			&expr.Ct{Register: 1, Key: expr.CtKeySTATE},
			&expr.Bitwise{
				SourceRegister: 1,
				DestRegister:   1,
				Len:            4,
				Mask:           binaryutil.NativeEndian.PutUint32(expr.CtStateBitESTABLISHED | expr.CtStateBitRELATED),
				Xor:            binaryutil.NativeEndian.PutUint32(0),
			},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})
	for _, proto := range []byte{unix.IPPROTO_UDP, unix.IPPROTO_TCP} {
		conn.AddRule(&nftables.Rule{
			Table: table,
			Chain: inputChain,
			Exprs: []expr.Any{
				&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(TapName)},
				&expr.Meta{Key: expr.MetaKeyNFPROTO, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.NFPROTO_IPV4}},
				&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: tapGWIP4[:]},
				&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{proto}},
				&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: dnsPortBE},
				&expr.Verdict{Kind: expr.VerdictAccept},
			},
		})
	}
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: inputChain,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(TapName)},
			&expr.Meta{Key: expr.MetaKeyNFPROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.NFPROTO_IPV4}},
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: tapGWIP4[:]},
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.IPPROTO_ICMP}},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})

	rejectChain := conn.AddChain(&nftables.Chain{
		Name:  "reject_out",
		Table: table,
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: rejectChain,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.IPPROTO_TCP}},
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: 13, Len: 1},
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 1, Mask: []byte{0x04}, Xor: []byte{0x00}},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{0x00}},
			&expr.Reject{Type: unix.NFT_REJECT_TCP_RST},
		},
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: rejectChain,
		Exprs: []expr.Any{&expr.Verdict{Kind: expr.VerdictDrop}},
	})

	fwdChain := conn.AddChain(&nftables.Chain{
		Name:     "forward",
		Table:    table,
		Type:     nftables.ChainTypeFilter,
		Hooknum:  nftables.ChainHookForward,
		Priority: nftables.ChainPriorityFilter,
		Policy:   &dropPolicy,
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyNFPROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: []byte{unix.NFPROTO_IPV4}},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(VpeerName)},
			&expr.Meta{Key: expr.MetaKeyOIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(TapName)},
			&expr.Ct{Register: 1, Key: expr.CtKeySTATE},
			&expr.Bitwise{
				SourceRegister: 1,
				DestRegister:   1,
				Len:            4,
				Mask:           binaryutil.NativeEndian.PutUint32(expr.CtStateBitESTABLISHED | expr.CtStateBitRELATED),
				Xor:            binaryutil.NativeEndian.PutUint32(0),
			},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(TapName)},
			&expr.Ct{Register: 1, Key: expr.CtKeySTATE},
			&expr.Bitwise{
				SourceRegister: 1,
				DestRegister:   1,
				Len:            4,
				Mask:           binaryutil.NativeEndian.PutUint32(expr.CtStateBitESTABLISHED | expr.CtStateBitRELATED),
				Xor:            binaryutil.NativeEndian.PutUint32(0),
			},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
			&expr.Ct{Register: 1, Key: expr.CtKeyDIRECTION},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{1}},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: ifnameCmp(TapName)},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Ct{Register: 1, Key: expr.CtKeySTATE},
			&expr.Bitwise{
				SourceRegister: 1,
				DestRegister:   1,
				Len:            4,
				Mask:           binaryutil.NativeEndian.PutUint32(expr.CtStateBitINVALID),
				Xor:            binaryutil.NativeEndian.PutUint32(0),
			},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Lookup{SourceRegister: 1, SetName: l4AllowedSet.Name, SetID: l4AllowedSet.ID, Invert: true},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
			&expr.Lookup{SourceRegister: 1, SetName: globalDenySet.Name, SetID: globalDenySet.ID},
			&expr.Verdict{Kind: expr.VerdictJump, Chain: rejectChain.Name},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
			&expr.Lookup{SourceRegister: 1, SetName: allowCIDRSet.Name, SetID: allowCIDRSet.ID},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
			&expr.Lookup{SourceRegister: 1, SetName: allowDynIPSet.Name, SetID: allowDynIPSet.ID},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Lookup{SourceRegister: 1, SetName: tcpUDPSet.Name, SetID: tcpUDPSet.ID},
			&expr.Payload{DestRegister: unix.NFT_REG32_00, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: unix.NFT_REG32_01},
			&expr.Payload{DestRegister: unix.NFT_REG32_02, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
			&expr.Lookup{SourceRegister: unix.NFT_REG_1, SetName: allowL4Set.Name, SetID: allowL4Set.ID},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
			&expr.Lookup{SourceRegister: 1, SetName: denyCIDRSet.Name, SetID: denyCIDRSet.ID},
			&expr.Verdict{Kind: expr.VerdictJump, Chain: rejectChain.Name},
		},
	})

	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwdChain,
		Exprs: []expr.Any{&expr.Verdict{Kind: expr.VerdictAccept}},
	})

	if err := conn.Flush(); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: flush netns nftables: %w", err)
	}

	return &Firewall{
		nsFD:          nsFD,
		conn:          conn,
		allowCIDRSet:  allowCIDRSet,
		allowDynIPSet: allowDynIPSet,
		allowL4Set:    allowL4Set,
		denyCIDRSet:   denyCIDRSet,
	}, nil
}

func (fw *Firewall) Apply(cp CompiledPolicy, dynIPs map[netip.Addr]time.Duration, dynL4 map[L4Entry]time.Duration) error {
	fw.mu.Lock()
	defer fw.mu.Unlock()

	if err := fw.ensureConnLocked(); err != nil {
		return err
	}

	fw.conn.FlushSet(fw.allowCIDRSet)
	fw.conn.FlushSet(fw.allowDynIPSet)
	fw.conn.FlushSet(fw.allowL4Set)
	fw.conn.FlushSet(fw.denyCIDRSet)

	if elems := intervalElements(cp.AllowCIDRs); len(elems) > 0 {
		if err := fw.conn.SetAddElements(fw.allowCIDRSet, elems); err != nil {
			fw.resetConnLocked()
			return fmt.Errorf("net: stage allow_cidr: %w", err)
		}
	}
	if elems := dynIPElements(dynIPs); len(elems) > 0 {
		if err := fw.conn.SetAddElements(fw.allowDynIPSet, elems); err != nil {
			fw.resetConnLocked()
			return fmt.Errorf("net: stage allow_dyn_ip: %w", err)
		}
	}
	if elems := l4Elements(cp.AllowL4Static, dynL4); len(elems) > 0 {
		if err := fw.conn.SetAddElements(fw.allowL4Set, elems); err != nil {
			fw.resetConnLocked()
			return fmt.Errorf("net: stage allow_l4: %w", err)
		}
	}
	if elems := intervalElements(cp.DenyCIDRs); len(elems) > 0 {
		if err := fw.conn.SetAddElements(fw.denyCIDRSet, elems); err != nil {
			fw.resetConnLocked()
			return fmt.Errorf("net: stage deny_cidr: %w", err)
		}
	}
	return fw.flushLocked()
}

func (fw *Firewall) AddLearned(ips map[netip.Addr]time.Duration, l4s map[L4Entry]time.Duration) error {
	fw.mu.Lock()
	defer fw.mu.Unlock()

	if err := fw.ensureConnLocked(); err != nil {
		return err
	}

	if elems := dynIPElements(ips); len(elems) > 0 {
		if err := fw.conn.SetAddElements(fw.allowDynIPSet, elems); err != nil {
			fw.resetConnLocked()
			return fmt.Errorf("net: stage learned IPs: %w", err)
		}
	}
	if elems := l4Elements(nil, l4s); len(elems) > 0 {
		if err := fw.conn.SetAddElements(fw.allowL4Set, elems); err != nil {
			fw.resetConnLocked()
			return fmt.Errorf("net: stage learned L4: %w", err)
		}
	}
	return fw.flushLocked()
}

func (fw *Firewall) Close() error {
	fw.mu.Lock()
	defer fw.mu.Unlock()
	if fw.conn == nil {
		return nil
	}
	err := fw.conn.CloseLasting()
	fw.conn = nil
	return err
}

func (fw *Firewall) ensureConnLocked() error {
	if fw.conn != nil {
		return nil
	}
	conn, err := nftables.New(nftables.WithNetNSFd(fw.nsFD), nftables.AsLasting())
	if err != nil {
		return fmt.Errorf("net: reconnect netns nftables: %w", err)
	}
	fw.conn = conn
	return nil
}

func (fw *Firewall) resetConnLocked() {
	if fw.conn != nil {
		_ = fw.conn.CloseLasting()
		fw.conn = nil
	}
}

func (fw *Firewall) flushLocked() error {
	if err := fw.conn.Flush(); err != nil {
		fw.resetConnLocked()
		return fmt.Errorf("net: flush netns nftables: %w", err)
	}
	return nil
}

func intervalElements(prefixes []netip.Prefix) []nftables.SetElement {
	ivs := mergeIPv4Intervals(prefixes)
	elems := make([]nftables.SetElement, 0, len(ivs)*2)
	for _, iv := range ivs {
		start := uint32ToIPv4(iv.start).As4()
		elems = append(elems, nftables.SetElement{Key: start[:]})
		if iv.end < math.MaxUint32 {
			end := uint32ToIPv4(iv.end + 1).As4()
			elems = append(elems, nftables.SetElement{Key: end[:], IntervalEnd: true})
		}
	}
	return elems
}

func dynIPElements(ips map[netip.Addr]time.Duration) []nftables.SetElement {
	if len(ips) == 0 {
		return nil
	}
	elems := make([]nftables.SetElement, 0, len(ips))
	for ip, ttl := range ips {
		ip4 := ip.As4()
		elems = append(elems, nftables.SetElement{Key: ip4[:], Timeout: ttl})
	}
	return elems
}

func l4Elements(static []L4Entry, dyn map[L4Entry]time.Duration) []nftables.SetElement {
	if len(static) == 0 && len(dyn) == 0 {
		return nil
	}
	staticSet := make(map[L4Entry]struct{}, len(static))
	elems := make([]nftables.SetElement, 0, len(static)+len(dyn))
	for _, e := range static {
		staticSet[e] = struct{}{}
		k := encodeL4Key(e)
		elems = append(elems, nftables.SetElement{Key: k[:]})
	}
	for e, ttl := range dyn {
		if _, isStatic := staticSet[e]; isStatic {
			continue
		}
		k := encodeL4Key(e)
		elems = append(elems, nftables.SetElement{Key: k[:], Timeout: ttl})
	}
	return elems
}

func ifnameCmp(name string) []byte {
	return append([]byte(name), 0)
}

func ifnameSetKey(name string) []byte {
	var key [16]byte
	copy(key[:], name)
	return key[:]
}

func cidrMaskBytes(pfx netip.Prefix) ([4]byte, [4]byte) {
	shift := 32 - pfx.Bits()
	var maskU32 uint32
	if shift < 32 {
		maskU32 = ^uint32(0) << shift
	}
	var mask [4]byte
	binary.BigEndian.PutUint32(mask[:], maskU32)
	return mask, pfx.Masked().Addr().As4()
}
