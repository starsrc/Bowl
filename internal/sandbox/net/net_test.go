package net

import (
	"bytes"
	"errors"
	"maps"
	stdnet "net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miekg/dns"
)

func TestCompilePolicy(t *testing.T) {
	globalDeny := []netip.Prefix{
		netip.MustParsePrefix("169.254.0.0/16"),
		netip.MustParsePrefix("127.0.0.0/8"),
	}

	cp, err := CompilePolicy(Policy{
		AllowInternetAccess: false,
		DenyOut:             []string{"1.1.1.1"},
		AllowOut: []string{
			"8.8.8.8",
			"10.0.0.5:443:tcp",
			"10.0.0.5/32:53:udp",
			"api.github.com:443:tcp",
			"*.example.com",
		},
	}, globalDeny)
	if err != nil {
		t.Fatalf("CompilePolicy failed: %v", err)
	}
	if len(cp.DomainRules) != 2 {
		t.Fatalf("expected 2 domain rules, got %+v", cp.DomainRules)
	}
	if len(cp.AllowL4Static) != 2 {
		t.Fatalf("expected 2 static L4 entries, got %+v", cp.AllowL4Static)
	}
	if len(cp.DenyCIDRs) != 1 || cp.DenyCIDRs[0] != netip.MustParsePrefix("0.0.0.0/0") {
		t.Fatalf("expected collapsed 0.0.0.0/0 deny_cidr, got %+v", cp.DenyCIDRs)
	}

	gotKey := encodeL4Key(L4Entry{IP: netip.MustParseAddr("10.0.0.5"), Port: 443, Proto: protoTCP})
	wantKey := [12]byte{10, 0, 0, 5, 6, 0, 0, 0, 0x01, 0xbb, 0, 0}
	if !bytes.Equal(gotKey[:], wantKey[:]) {
		t.Fatalf("encodeL4Key mismatch: got %x want %x", gotKey, wantKey)
	}

	openCP, err := CompilePolicy(Policy{AllowInternetAccess: true}, globalDeny)
	if err != nil {
		t.Fatalf("CompilePolicy open failed: %v", err)
	}
	for _, priv := range []string{"10.1.2.3", "172.16.0.1", "192.168.1.1"} {
		if !prefixContainsAddr(openCP.DenyCIDRs, netip.MustParseAddr(priv)) {
			t.Fatalf("expected RFC1918 %s in default deny_out", priv)
		}
	}

	invalid := []Policy{
		{AllowOut: []string{"2001:db8::1"}},
		{AllowOut: []string{"10.0.0.0/24:443:tcp"}},
		{AllowOut: []string{"10.0.0.1:080:tcp"}},
		{DenyOut: []string{"example.com"}},
		{DenyOut: []string{"1.2.3.4:443:tcp"}},
		{AllowInternetAccess: true, AllowOut: []string{"api.github.com"}},
	}
	for _, p := range invalid {
		if _, err := CompilePolicy(p, globalDeny); !errors.Is(err, ErrInvalidPolicy) {
			t.Fatalf("expected ErrInvalidPolicy for %+v, got %v", p, err)
		}
	}
}

func TestMergeIPv4Prefixes(t *testing.T) {
	in := []netip.Prefix{
		netip.MustParsePrefix("10.0.1.0/24"),
		netip.MustParsePrefix("10.0.0.0/24"),
		netip.MustParsePrefix("10.0.0.128/25"),
		netip.MustParsePrefix("255.255.255.254/31"),
		netip.MustParsePrefix("255.255.255.255/32"),
	}
	got := MergeIPv4Prefixes(in)
	want := []netip.Prefix{
		netip.MustParsePrefix("10.0.0.0/23"),
		netip.MustParsePrefix("255.255.255.254/31"),
	}
	if len(got) != len(want) {
		t.Fatalf("MergeIPv4Prefixes got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("index %d: got %v, want %v", i, got[i], want[i])
		}
	}
}

func TestSlotAllocator(t *testing.T) {
	alloc, err := NewSlotAllocator(
		netip.MustParsePrefix(DefaultHostCIDR),
		netip.MustParsePrefix(DefaultVrtCIDR),
		2,
	)
	if err != nil {
		t.Fatalf("NewSlotAllocator failed: %v", err)
	}

	s1, err := alloc.Acquire()
	if err != nil {
		t.Fatalf("Acquire 1 failed: %v", err)
	}
	if s1.Idx != 1 || s1.NetNSName != "bowl-sb-1" || s1.VethName != "bowl-1" ||
		s1.VethIP != netip.MustParseAddr("10.12.0.2") ||
		s1.VpeerIP != netip.MustParseAddr("10.12.0.3") ||
		s1.HostIP != netip.MustParseAddr("10.11.0.1") {
		t.Fatalf("unexpected slot 1: %+v", s1)
	}

	s2, err := alloc.Acquire()
	if err != nil {
		t.Fatalf("Acquire 2 failed: %v", err)
	}
	if _, err := alloc.Acquire(); !errors.Is(err, ErrNoSlotAvailable) {
		t.Fatalf("expected ErrNoSlotAvailable, got %v", err)
	}

	alloc.Release(s1.Idx)
	alloc.Release(s2.Idx)
	if _, err := alloc.Acquire(); err != nil {
		t.Fatalf("re-acquire after release failed: %v", err)
	}
}

type fakeFirewall struct {
	mu     sync.Mutex
	dynIPs map[netip.Addr]time.Duration
	dynL4  map[L4Entry]time.Duration
}

func newFakeFirewall() *fakeFirewall {
	return &fakeFirewall{
		dynIPs: make(map[netip.Addr]time.Duration),
		dynL4:  make(map[L4Entry]time.Duration),
	}
}

func (f *fakeFirewall) Apply(_ CompiledPolicy, dynIPs map[netip.Addr]time.Duration, dynL4 map[L4Entry]time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dynIPs = maps.Clone(dynIPs)
	f.dynL4 = maps.Clone(dynL4)
	return nil
}

func (f *fakeFirewall) AddLearned(ips map[netip.Addr]time.Duration, l4s map[L4Entry]time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	maps.Copy(f.dynIPs, ips)
	maps.Copy(f.dynL4, l4s)
	return nil
}

func TestDNSProxy(t *testing.T) {
	var upstreamHits atomic.Int32
	sharedIP := netip.MustParseAddr("93.184.216.34")
	deniedIP := netip.MustParseAddr("169.254.169.254")
	rogueIP := netip.MustParseAddr("203.0.113.99")

	upConn, err := stdnet.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen upstream: %v", err)
	}
	upSrv := &dns.Server{
		PacketConn: upConn,
		Handler: dns.HandlerFunc(func(w dns.ResponseWriter, r *dns.Msg) {
			upstreamHits.Add(1)
			resp := new(dns.Msg)
			resp.SetReply(r)
			q := r.Question[0]
			switch q.Name {
			case "a.example.com.":

				resp.Answer = []dns.RR{
					&dns.CNAME{Hdr: dns.RR_Header{Name: "a.example.com.", Rrtype: dns.TypeCNAME, Class: dns.ClassINET, Ttl: 10}, Target: "hop1.cdn.net."},
					&dns.CNAME{Hdr: dns.RR_Header{Name: "hop1.cdn.net.", Rrtype: dns.TypeCNAME, Class: dns.ClassINET, Ttl: 10}, Target: "hop2.cdn.net."},
					&dns.A{Hdr: dns.RR_Header{Name: "hop2.cdn.net.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 10}, A: stdnet.IP(sharedIP.AsSlice())},
					&dns.A{Hdr: dns.RR_Header{Name: "hop2.cdn.net.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60}, A: stdnet.IP(deniedIP.AsSlice())},
					&dns.A{Hdr: dns.RR_Header{Name: "unrelated.evil.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60}, A: stdnet.IP(rogueIP.AsSlice())},
				}
			case "b.example.com.":

				resp.Answer = []dns.RR{
					&dns.A{Hdr: dns.RR_Header{Name: "b.example.com.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 999999}, A: stdnet.IP(sharedIP.AsSlice())},
				}
			case "deep.example.com.":

				prev := "deep.example.com."
				for i := range DNSMaxCNAMEHops + 1 {
					next := "h" + string(rune('a'+i)) + ".cdn.net."
					resp.Answer = append(resp.Answer, &dns.CNAME{
						Hdr:    dns.RR_Header{Name: prev, Rrtype: dns.TypeCNAME, Class: dns.ClassINET, Ttl: 300},
						Target: next,
					})
					prev = next
				}
				resp.Answer = append(resp.Answer, &dns.A{
					Hdr: dns.RR_Header{Name: prev, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 300},
					A:   stdnet.IP(rogueIP.AsSlice()),
				})
			}
			_ = w.WriteMsg(resp)
		}),
	}
	go func() { _ = upSrv.ActivateAndServe() }()
	t.Cleanup(func() { _ = upSrv.Shutdown() })

	pUDP, err := stdnet.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy udp: %v", err)
	}
	pTCP, err := stdnet.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy tcp: %v", err)
	}

	globalDeny := defaultGlobalDenyCIDRs
	cp, err := CompilePolicy(Policy{
		AllowInternetAccess: false,
		AllowOut:            []string{"a.example.com", "b.example.com", "deep.example.com"},
	}, globalDeny)
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}
	fw := newFakeFirewall()
	proxy := newDNSProxy(pUDP, pTCP, fw, cp, []string{upConn.LocalAddr().String()})
	t.Cleanup(func() { _ = proxy.Close() })

	query := func(name string, qtype uint16) *dns.Msg {
		t.Helper()
		m := new(dns.Msg)
		m.SetQuestion(name, qtype)
		c := &dns.Client{Net: "udp", Timeout: 2 * time.Second}
		resp, _, err := c.Exchange(m, pUDP.LocalAddr().String())
		if err != nil {
			t.Fatalf("query %s failed: %v", name, err)
		}
		return resp
	}

	if resp := query("blocked.org.", dns.TypeA); resp.Rcode != dns.RcodeRefused {
		t.Fatalf("expected REFUSED for blocked domain, got %s", dns.RcodeToString[resp.Rcode])
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("upstream must not be called for refused domain, got %d hits", upstreamHits.Load())
	}

	if resp := query("a.example.com.", dns.TypeA); resp.Rcode != dns.RcodeSuccess {
		t.Fatalf("expected NOERROR for a.example.com, got %s", dns.RcodeToString[resp.Rcode])
	}
	fw.mu.Lock()
	if ttl := fw.dynIPs[sharedIP]; ttl != DNSMinTTL {
		fw.mu.Unlock()
		t.Fatalf("expected clamped min TTL %v for %s, got %v", DNSMinTTL, sharedIP, ttl)
	}
	if _, bad := fw.dynIPs[deniedIP]; bad {
		fw.mu.Unlock()
		t.Fatalf("GlobalDeny IP %s must not be learned", deniedIP)
	}
	if _, bad := fw.dynIPs[rogueIP]; bad {
		fw.mu.Unlock()
		t.Fatalf("unrelated A record %s must not be learned", rogueIP)
	}
	fw.mu.Unlock()

	if resp := query("deep.example.com.", dns.TypeA); resp.Rcode != dns.RcodeSuccess {
		t.Fatalf("expected NOERROR for deep.example.com, got %s", dns.RcodeToString[resp.Rcode])
	}
	fw.mu.Lock()
	if _, bad := fw.dynIPs[rogueIP]; bad {
		fw.mu.Unlock()
		t.Fatalf("9-hop CNAME target %s must not be learned", rogueIP)
	}
	fw.mu.Unlock()

	if resp := query("b.example.com.", dns.TypeA); resp.Rcode != dns.RcodeSuccess {
		t.Fatalf("expected NOERROR for b.example.com, got %s", dns.RcodeToString[resp.Rcode])
	}

	cpKeepB, err := CompilePolicy(Policy{AllowInternetAccess: false, AllowOut: []string{"b.example.com"}}, globalDeny)
	if err != nil {
		t.Fatalf("CompilePolicy keep b: %v", err)
	}
	if err := proxy.UpdatePolicy(cpKeepB); err != nil {
		t.Fatalf("UpdatePolicy keep b: %v", err)
	}
	fw.mu.Lock()
	if _, ok := fw.dynIPs[sharedIP]; !ok {
		fw.mu.Unlock()
		t.Fatalf("shared IP %s was prematurely revoked while b.example.com still active", sharedIP)
	}
	fw.mu.Unlock()

	cpNone, err := CompilePolicy(Policy{AllowInternetAccess: false}, globalDeny)
	if err != nil {
		t.Fatalf("CompilePolicy none: %v", err)
	}
	if err := proxy.UpdatePolicy(cpNone); err != nil {
		t.Fatalf("UpdatePolicy none: %v", err)
	}
	fw.mu.Lock()
	if len(fw.dynIPs) != 0 {
		fw.mu.Unlock()
		t.Fatalf("expected all learned IPs revoked, got %+v", fw.dynIPs)
	}
	fw.mu.Unlock()
}
