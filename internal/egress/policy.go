package egress

import (
	"fmt"
	"net/netip"
	"strings"
)

type CompiledPolicy struct {
	defaultDeny    bool
	allowedCIDRs   []netip.Prefix
	deniedCIDRs    []netip.Prefix
	allowedDomains []domainPattern
	deniedDomains  []domainPattern
	allowedPorts   map[uint16]struct{}
	deniedPorts    map[uint16]struct{}
	maxConns       int
	maxDNSQPS      int
}

type domainPattern struct {
	exact    string
	wildcard string
}

func (p Policy) Compile() (*CompiledPolicy, error) {
	cp := &CompiledPolicy{
		defaultDeny: p.DefaultDeny,
		maxConns:    p.MaxConns,
		maxDNSQPS:   p.MaxDNSQPS,
	}
	if cp.maxConns <= 0 {
		cp.maxConns = DefaultMaxConnsPerSandbox
	}
	if cp.maxDNSQPS <= 0 {
		cp.maxDNSQPS = DefaultMaxDNSQPSPerSandbox
	}

	for _, raw := range p.AllowedCIDRs {
		pref, err := parseCIDROrAddr(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: allowed_cidrs %q: %w", ErrInvalidConfig, raw, err)
		}
		cp.allowedCIDRs = append(cp.allowedCIDRs, pref)
	}
	for _, raw := range p.DeniedCIDRs {
		pref, err := parseCIDROrAddr(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: denied_cidrs %q: %w", ErrInvalidConfig, raw, err)
		}
		cp.deniedCIDRs = append(cp.deniedCIDRs, pref)
	}
	for _, raw := range p.AllowedDomains {
		pat, err := parseDomainPattern(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: allowed_domains %q: %w", ErrInvalidConfig, raw, err)
		}
		cp.allowedDomains = append(cp.allowedDomains, pat)
	}
	for _, raw := range p.DeniedDomains {
		pat, err := parseDomainPattern(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: denied_domains %q: %w", ErrInvalidConfig, raw, err)
		}
		cp.deniedDomains = append(cp.deniedDomains, pat)
	}
	if len(p.AllowedPorts) > 0 {
		cp.allowedPorts = make(map[uint16]struct{}, len(p.AllowedPorts))
		for _, port := range p.AllowedPorts {
			cp.allowedPorts[port] = struct{}{}
		}
	}
	if len(p.DeniedPorts) > 0 {
		cp.deniedPorts = make(map[uint16]struct{}, len(p.DeniedPorts))
		for _, port := range p.DeniedPorts {
			cp.deniedPorts[port] = struct{}{}
		}
	}
	return cp, nil
}

func (c *CompiledPolicy) MaxConns() int {
	return c.maxConns
}

func (c *CompiledPolicy) MaxDNSQPS() int {
	return c.maxDNSQPS
}

func (c *CompiledPolicy) AllowDomain(rawDomain string) error {
	norm := normalizeDomain(rawDomain)
	if norm == "" {
		return ErrPolicyDenied
	}
	for _, pat := range c.deniedDomains {
		if pat.matches(norm) {
			return ErrPolicyDenied
		}
	}
	if len(c.allowedDomains) > 0 {
		for _, pat := range c.allowedDomains {
			if pat.matches(norm) {
				return nil
			}
		}
		return ErrPolicyDenied
	}
	if c.defaultDeny {
		return ErrPolicyDenied
	}
	return nil
}

func (c *CompiledPolicy) AllowTCP(dst netip.AddrPort, resolvedDomain string) error {
	if !dst.IsValid() {
		return ErrPolicyDenied
	}
	addr := dst.Addr().Unmap()
	port := dst.Port()

	if _, denied := c.deniedPorts[port]; denied {
		return ErrPolicyDenied
	}
	if len(c.allowedPorts) > 0 {
		if _, allowed := c.allowedPorts[port]; !allowed {
			return ErrPolicyDenied
		}
	}
	for _, pref := range c.deniedCIDRs {
		if pref.Contains(addr) {
			return ErrPolicyDenied
		}
	}
	normDomain := normalizeDomain(resolvedDomain)
	if normDomain != "" {
		for _, pat := range c.deniedDomains {
			if pat.matches(normDomain) {
				return ErrPolicyDenied
			}
		}
	}

	hasAllowRules := len(c.allowedCIDRs) > 0 || len(c.allowedDomains) > 0
	if !c.defaultDeny && !hasAllowRules {
		return nil
	}
	for _, pref := range c.allowedCIDRs {
		if pref.Contains(addr) {
			return nil
		}
	}
	if normDomain != "" {
		for _, pat := range c.allowedDomains {
			if pat.matches(normDomain) {
				return nil
			}
		}
	}
	return ErrPolicyDenied
}

func parseCIDROrAddr(raw string) (netip.Prefix, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return netip.Prefix{}, ErrInvalidConfig
	}
	if strings.Contains(trimmed, "/") {
		pref, err := netip.ParsePrefix(trimmed)
		if err != nil {
			return netip.Prefix{}, err
		}
		return pref.Masked(), nil
	}
	addr, err := netip.ParseAddr(trimmed)
	if err != nil {
		return netip.Prefix{}, err
	}
	addr = addr.Unmap()
	return netip.PrefixFrom(addr, addr.BitLen()), nil
}

func normalizeDomain(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimSuffix(s, ".")
	return s
}

func parseDomainPattern(raw string) (domainPattern, error) {
	norm := normalizeDomain(raw)
	if norm == "" {
		return domainPattern{}, ErrInvalidConfig
	}
	if suffix, ok := strings.CutPrefix(norm, "*."); ok {
		if suffix == "" || strings.Contains(suffix, "*") {
			return domainPattern{}, ErrInvalidConfig
		}
		return domainPattern{wildcard: "." + suffix}, nil
	}
	if suffix, ok := strings.CutPrefix(norm, "."); ok {
		if suffix == "" || strings.Contains(suffix, "*") {
			return domainPattern{}, ErrInvalidConfig
		}
		return domainPattern{wildcard: "." + suffix}, nil
	}
	if strings.Contains(norm, "*") {
		return domainPattern{}, ErrInvalidConfig
	}
	return domainPattern{exact: norm}, nil
}

func (d domainPattern) matches(normDomain string) bool {
	if d.exact != "" {
		return normDomain == d.exact
	}
	return len(normDomain) > len(d.wildcard) && strings.HasSuffix(normDomain, d.wildcard)
}
