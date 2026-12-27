package egress

import (
	"net/netip"
	"testing"
)

func TestPolicyEvaluation(t *testing.T) {
	t.Parallel()

	compiled, err := CompilePolicy(Policy{
		DefaultAction: ActionDeny,
		AllowDomains:  []string{"api.example.com", "*.github.com"},
		DenyDomains:   []string{"evil.github.com", "api.example.com"},
		AllowCIDRs:    []string{"203.0.113.0/24"},
		DenyCIDRs:     []string{"203.0.113.50/32"},
		AllowedPorts:  []int{80, 443},
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	cases := []struct {
		name   string
		host   string
		port   int
		want   Action
		reason string
	}{
		{name: "deny overrides allow exact", host: "api.example.com", port: 443, want: ActionDeny, reason: reasonDomainDenied},
		{name: "wildcard allow", host: "raw.github.com", port: 443, want: ActionAllow, reason: reasonDomainAllowed},
		{name: "nested wildcard allow", host: "a.b.github.com.", port: 80, want: ActionAllow, reason: reasonDomainAllowed},
		{name: "wildcard does not match apex", host: "github.com", port: 443, want: ActionDeny, reason: reasonDefaultDeny},
		{name: "wildcard does not match suffix", host: "notgithub.com", port: 443, want: ActionDeny, reason: reasonDefaultDeny},
		{name: "deny overrides wildcard allow", host: "EVIL.GITHUB.COM", port: 443, want: ActionDeny, reason: reasonDomainDenied},
		{name: "port denied", host: "raw.github.com", port: 8080, want: ActionDeny, reason: reasonPortDenied},
		{name: "cidr allow", host: "203.0.113.10", port: 443, want: ActionAllow, reason: reasonCIDRAllowed},
		{name: "cidr deny overrides allow", host: "203.0.113.50", port: 443, want: ActionDeny, reason: reasonCIDRDenied},
		{name: "ssrf loopback ipv4", host: "127.0.0.1", port: 80, want: ActionDeny, reason: reasonPrivateIPDenied},
		{name: "ssrf rfc1918", host: "10.0.0.1", port: 443, want: ActionDeny, reason: reasonPrivateIPDenied},
		{name: "ssrf imds link local", host: "169.254.169.254", port: 80, want: ActionDeny, reason: reasonPrivateIPDenied},
		{name: "ssrf ipv6 loopback", host: "[::1]", port: 443, want: ActionDeny, reason: reasonPrivateIPDenied},
		{name: "ssrf ipv4-mapped ipv6", host: "::ffff:169.254.169.254", port: 80, want: ActionDeny, reason: reasonPrivateIPDenied},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := compiled.checkStage1("", tc.host, tc.port)
			if got != tc.want || reason != tc.reason {
				t.Errorf("checkStage1(%q, %d) = (%s, %s), want (%s, %s)", tc.host, tc.port, got, reason, tc.want, tc.reason)
			}
		})
	}
}

func TestAllowPrivateIPsFailClosedDefault(t *testing.T) {
	t.Parallel()

	compiled, err := CompilePolicy(Policy{
		DefaultAction: ActionAllow,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	blocked := []string{
		"127.0.0.1",
		"10.0.0.1",
		"169.254.169.254",
		"192.0.0.1",
		"198.18.0.1",
		"::1",
		"::ffff:169.254.169.254",
		"::127.0.0.1",
		"::ffff:0:127.0.0.1",
		"64:ff9b::169.254.169.254",
		"64:ff9b:1::127.0.0.1",
		"2002:7f00:1::",
		"2001:0:4136:e378::1",
		"2001:2::1",
		"fec0::1",
		"fe80::1%eth0",
	}

	for _, host := range blocked {
		action, reason := compiled.checkStage1("", host, 443)
		if action != ActionDeny || reason != reasonPrivateIPDenied {
			t.Errorf("checkStage1(%q, 443) = (%s, %s), want (%s, %s)", host, action, reason, ActionDeny, reasonPrivateIPDenied)
		}
		addr, err := netip.ParseAddr(host)
		if err != nil {
			t.Fatalf("ParseAddr(%q): %v", host, err)
		}
		if !IsPrivateOrSpecialIP(addr) {
			t.Errorf("IsPrivateOrSpecialIP(%q) = false, want true", host)
		}
	}

	def, err := CompilePolicy(DefaultPolicy())
	if err != nil {
		t.Fatalf("CompilePolicy(DefaultPolicy): %v", err)
	}
	if action, reason := def.checkStage1("", "127.0.0.1", 443); action != ActionDeny || reason != reasonPrivateIPDenied {
		t.Errorf("DefaultPolicy 127.0.0.1 = (%s, %s), want (%s, %s)", action, reason, ActionDeny, reasonPrivateIPDenied)
	}
	if action, reason := def.checkStage1("", "example.com", 443); action != ActionDeny || reason != reasonDefaultDeny {
		t.Errorf("DefaultPolicy example.com = (%s, %s), want (%s, %s)", action, reason, ActionDeny, reasonDefaultDeny)
	}
}

func TestDefaultAllowedPorts(t *testing.T) {
	t.Parallel()

	compiled, err := CompilePolicy(Policy{
		DefaultAction: ActionAllow,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	cases := []struct {
		proto  string
		port   int
		want   Action
		reason string
	}{
		{proto: "http", port: 80, want: ActionAllow, reason: reasonDefaultAllow},
		{proto: "http", port: 443, want: ActionDeny, reason: reasonPortDenied},
		{proto: "http", port: 8080, want: ActionDeny, reason: reasonPortDenied},
		{proto: "connect", port: 443, want: ActionAllow, reason: reasonDefaultAllow},
		{proto: "connect", port: 80, want: ActionDeny, reason: reasonPortDenied},
		{proto: "connect", port: 22, want: ActionDeny, reason: reasonPortDenied},
	}
	for _, tc := range cases {
		got, reason := compiled.checkStage1(tc.proto, "example.com", tc.port)
		if got != tc.want || reason != tc.reason {
			t.Errorf("checkStage1(%q, example.com, %d) = (%s, %s), want (%s, %s)",
				tc.proto, tc.port, got, reason, tc.want, tc.reason)
		}
	}

	explicit, err := CompilePolicy(Policy{
		DefaultAction: ActionAllow,
		AllowedPorts:  []int{8443},
	})
	if err != nil {
		t.Fatalf("CompilePolicy explicit: %v", err)
	}
	if action, _ := explicit.checkStage1("connect", "example.com", 8443); action != ActionAllow {
		t.Errorf("explicit port 8443 action = %s, want %s", action, ActionAllow)
	}
	if action, reason := explicit.checkStage1("connect", "example.com", 443); action != ActionDeny || reason != reasonPortDenied {
		t.Errorf("explicit port 443 = (%s, %s), want (%s, %s)", action, reason, ActionDeny, reasonPortDenied)
	}
}
