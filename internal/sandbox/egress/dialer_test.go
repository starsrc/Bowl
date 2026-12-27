package egress_test

import (
	"errors"
	"net"
	"net/netip"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestAllowCIDRsNoDNSExfiltration(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver(map[string][]string{
		"exfil.attacker.example": {"203.0.113.10"},
	})
	compiled, err := egress.CompilePolicy(egress.Policy{
		DefaultAction: egress.ActionDeny,
		AllowCIDRs:    []string{"203.0.113.0/24"},
		AllowedPorts:  []int{80, 443},
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	dialer := egress.NewSafeDialer(compiled, resolver, 0)
	_, _, reason, err := dialer.DialProtocolHostPort(t.Context(), "", "tcp", "exfil.attacker.example", 443)
	if !errors.Is(err, egress.ErrPolicyDenied) || reason != "default_deny" {
		t.Errorf("DialProtocolHostPort = (%s, %v), want (default_deny, ErrPolicyDenied)", reason, err)
	}
	if calls := resolver.CallCount("exfil.attacker.example"); calls != 0 {
		t.Errorf("resolver calls = %d, want 0", calls)
	}

	if act, rsn := compiled.EvaluateIP(netip.MustParseAddr("203.0.113.10")); act != egress.ActionAllow || rsn != "cidr_allowed" {
		t.Errorf("EvaluateIP(203.0.113.10) = (%s, %s), want (allow, cidr_allowed)", act, rsn)
	}
}

func TestSafeDialerSSRFAndDirectIPDial(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	startAcceptLoop(t, ln)

	resolver := newFakeResolver(map[string][]string{
		"ssrf.example.com":  {"127.0.0.1"},
		"imds.example.com":  {"169.254.169.254"},
		"local.example.com": {"127.0.0.1"},
	})

	strictPolicy, err := egress.CompilePolicy(egress.Policy{
		DefaultAction: egress.ActionAllow,
		AllowedPorts:  []int{port, 80},
	})
	if err != nil {
		t.Fatalf("CompilePolicy strict: %v", err)
	}
	strictDialer := egress.NewSafeDialer(strictPolicy, resolver, 0)

	_, _, reason, err := strictDialer.DialProtocolHostPort(t.Context(), "", "tcp", "ssrf.example.com", port)
	if !errors.Is(err, egress.ErrPrivateIPBlocked) || reason != "private_ip_denied" {
		t.Errorf("DialProtocolHostPort ssrf = (%s, %v), want (private_ip_denied, ErrPrivateIPBlocked)", reason, err)
	}
	_, _, reason, err = strictDialer.DialProtocolHostPort(t.Context(), "", "tcp", "imds.example.com", 80)
	if !errors.Is(err, egress.ErrPrivateIPBlocked) || reason != "private_ip_denied" {
		t.Errorf("DialProtocolHostPort imds = (%s, %v), want (private_ip_denied, ErrPrivateIPBlocked)", reason, err)
	}

	allowLocalPolicy, err := egress.CompilePolicy(egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"local.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CompilePolicy allowLocal: %v", err)
	}
	localDialer := egress.NewSafeDialer(allowLocalPolicy, resolver, 0)

	conn, ip, reason, err := localDialer.DialProtocolHostPort(t.Context(), "", "tcp", "local.example.com", port)
	if err != nil {
		t.Fatalf("DialProtocolHostPort local = (%s, %v)", reason, err)
	}
	_ = conn.Close()
	if ip.String() != "127.0.0.1" {
		t.Errorf("resolved IP = %s, want 127.0.0.1", ip)
	}
	if calls := resolver.CallCount("local.example.com"); calls != 1 {
		t.Errorf("resolver calls = %d, want 1", calls)
	}
}
