package bowlvs

import "net/netip"

var defaultSSRFDenyIPv4 = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

var defaultSSRFDenyIPv6 = []netip.Prefix{
	netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("::ffff:0:0/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("ff00::/8"),
}

func DefaultSSRFDenyIPv4Prefixes() []netip.Prefix {
	out := make([]netip.Prefix, len(defaultSSRFDenyIPv4))
	copy(out, defaultSSRFDenyIPv4)
	return out
}

func DefaultSSRFDenyIPv6Prefixes() []netip.Prefix {
	out := make([]netip.Prefix, len(defaultSSRFDenyIPv6))
	copy(out, defaultSSRFDenyIPv6)
	return out
}

func IsSSRFDenied(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	if addr.Is4() {
		for _, p := range defaultSSRFDenyIPv4 {
			if p.Contains(addr) {
				return true
			}
		}
		return false
	}
	for _, p := range defaultSSRFDenyIPv6 {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func IsPermittedGatewayDNS(dst netip.Addr, dstPort uint16, cfg ProxyConfig) bool {
	if !dst.IsValid() || dstPort != cfg.DNSListenerPort {
		return false
	}
	if dst.Is4() {
		return dst.As4() == cfg.GatewayIPv4
	}
	if dst.Is6() && !dst.Is4In6() {
		a16 := dst.As16()
		return a16 == cfg.GatewayIPv6LL || a16 == cfg.GatewayIPv6ULA
	}
	return false
}
