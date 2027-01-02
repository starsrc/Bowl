package net

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

const (
	protoTCP uint8 = 6
	protoUDP uint8 = 17
)

var (
	ErrInvalidPolicy = errors.New("net: invalid policy")

	defaultGlobalDenyCIDRs = []netip.Prefix{
		netip.MustParsePrefix("169.254.0.0/16"),
		netip.MustParsePrefix("127.0.0.0/8"),
		netip.MustParsePrefix("100.64.0.0/10"),
	}
	defaultPrivateCIDRs = []netip.Prefix{
		netip.MustParsePrefix("10.0.0.0/8"),
		netip.MustParsePrefix("172.16.0.0/12"),
		netip.MustParsePrefix("192.168.0.0/16"),
	}
	allIPv4Prefix = netip.MustParsePrefix("0.0.0.0/0")
)

type Policy struct {
	AllowInternetAccess bool     `json:"allow_internet_access"`
	DenyOut             []string `json:"deny_out,omitempty"`
	AllowOut            []string `json:"allow_out,omitempty"`
}

type PortProto struct {
	Port  uint16
	Proto uint8
}

type DomainRule struct {
	Pattern    string
	Wildcard   bool
	AllPorts   bool
	PortProtos []PortProto
}

type L4Entry struct {
	IP    netip.Addr
	Port  uint16
	Proto uint8
}

type CompiledPolicy struct {
	GlobalDenyCIDRs []netip.Prefix
	AllowCIDRs      []netip.Prefix
	AllowL4Static   []L4Entry
	DenyCIDRs       []netip.Prefix
	DomainRules     []DomainRule
}

func CompilePolicy(p Policy, globalDeny []netip.Prefix) (CompiledPolicy, error) {
	for _, gd := range globalDeny {
		if !gd.IsValid() || !gd.Addr().Is4() {
			return CompiledPolicy{}, fmt.Errorf("%w: non-IPv4 global_deny_out %q", ErrInvalidPolicy, gd)
		}
	}

	userDeny := make([]netip.Prefix, 0, len(p.DenyOut))
	for _, raw := range p.DenyOut {
		pfx, err := parseIPv4OrCIDR(raw)
		if err != nil {
			return CompiledPolicy{}, fmt.Errorf("%w: deny_out %q: %v", ErrInvalidPolicy, raw, err)
		}
		userDeny = append(userDeny, pfx)
	}

	var allowCIDRs []netip.Prefix
	var allowL4 []L4Entry
	seenL4 := make(map[L4Entry]struct{})
	domainIdx := make(map[string]int)
	var domainRules []DomainRule

	addDomain := func(pattern string, wildcard bool, pp *PortProto) {
		key := pattern
		if wildcard {
			key = "*." + pattern
		}
		idx, ok := domainIdx[key]
		if !ok {
			idx = len(domainRules)
			domainIdx[key] = idx
			domainRules = append(domainRules, DomainRule{Pattern: pattern, Wildcard: wildcard})
		}
		rule := &domainRules[idx]
		if pp == nil {
			rule.AllPorts = true
		} else if !slices.Contains(rule.PortProtos, *pp) {
			rule.PortProtos = append(rule.PortProtos, *pp)
		}
	}

	for _, raw := range p.AllowOut {
		if raw == "" {
			return CompiledPolicy{}, fmt.Errorf("%w: empty allow_out entry", ErrInvalidPolicy)
		}
		if strings.Contains(raw, ":") {
			parts := strings.Split(raw, ":")
			if len(parts) != 3 {
				return CompiledPolicy{}, fmt.Errorf("%w: invalid allow_out %q", ErrInvalidPolicy, raw)
			}
			host, portStr, protoStr := parts[0], parts[1], parts[2]
			pp, err := parsePortProto(portStr, protoStr)
			if err != nil {
				return CompiledPolicy{}, fmt.Errorf("%w: allow_out %q: %v", ErrInvalidPolicy, raw, err)
			}
			if strings.Contains(host, "/") {
				pfx, err := netip.ParsePrefix(host)
				if err != nil || !pfx.Addr().Is4() || pfx.Bits() != 32 {
					return CompiledPolicy{}, fmt.Errorf("%w: allow_out %q: port rules only allow /32 IPv4", ErrInvalidPolicy, raw)
				}
				e := L4Entry{IP: pfx.Addr(), Port: pp.Port, Proto: pp.Proto}
				if _, dup := seenL4[e]; !dup {
					seenL4[e] = struct{}{}
					allowL4 = append(allowL4, e)
				}
			} else if addr, err := netip.ParseAddr(host); err == nil {
				e := L4Entry{IP: addr, Port: pp.Port, Proto: pp.Proto}
				if _, dup := seenL4[e]; !dup {
					seenL4[e] = struct{}{}
					allowL4 = append(allowL4, e)
				}
			} else {
				pattern, wildcard, err := parseDomainPattern(host)
				if err != nil {
					return CompiledPolicy{}, fmt.Errorf("%w: allow_out %q: %v", ErrInvalidPolicy, raw, err)
				}
				addDomain(pattern, wildcard, &pp)
			}
			continue
		}

		if strings.Contains(raw, "/") {
			pfx, err := netip.ParsePrefix(raw)
			if err != nil || !pfx.Addr().Is4() {
				return CompiledPolicy{}, fmt.Errorf("%w: invalid IPv4 CIDR %q", ErrInvalidPolicy, raw)
			}
			allowCIDRs = append(allowCIDRs, pfx.Masked())
		} else if addr, err := netip.ParseAddr(raw); err == nil {
			allowCIDRs = append(allowCIDRs, netip.PrefixFrom(addr, 32))
		} else {
			pattern, wildcard, err := parseDomainPattern(raw)
			if err != nil {
				return CompiledPolicy{}, fmt.Errorf("%w: allow_out %q: %v", ErrInvalidPolicy, raw, err)
			}
			addDomain(pattern, wildcard, nil)
		}
	}

	mergedUserDeny := MergeIPv4Prefixes(userDeny)
	if len(domainRules) > 0 && p.AllowInternetAccess {
		coversAll := len(mergedUserDeny) == 1 && mergedUserDeny[0] == allIPv4Prefix
		if !coversAll {
			return CompiledPolicy{}, fmt.Errorf("%w: domain allow_out requires allow_internet_access=false or 0.0.0.0/0 in deny_out", ErrInvalidPolicy)
		}
	}

	denyAll := make([]netip.Prefix, 0, len(userDeny)+len(defaultPrivateCIDRs)+1)
	denyAll = append(denyAll, userDeny...)
	denyAll = append(denyAll, defaultPrivateCIDRs...)
	if !p.AllowInternetAccess {
		denyAll = append(denyAll, allIPv4Prefix)
	}

	return CompiledPolicy{
		GlobalDenyCIDRs: MergeIPv4Prefixes(globalDeny),
		AllowCIDRs:      MergeIPv4Prefixes(allowCIDRs),
		AllowL4Static:   allowL4,
		DenyCIDRs:       MergeIPv4Prefixes(denyAll),
		DomainRules:     domainRules,
	}, nil
}

func parseIPv4OrCIDR(s string) (netip.Prefix, error) {
	if s == "" || strings.Contains(s, ":") {
		return netip.Prefix{}, errors.New("must be IPv4 address or CIDR")
	}
	if strings.Contains(s, "/") {
		pfx, err := netip.ParsePrefix(s)
		if err != nil || !pfx.Addr().Is4() {
			return netip.Prefix{}, errors.New("invalid IPv4 CIDR")
		}
		return pfx.Masked(), nil
	}
	addr, err := netip.ParseAddr(s)
	if err != nil || !addr.Is4() {
		return netip.Prefix{}, errors.New("invalid IPv4 address")
	}
	return netip.PrefixFrom(addr, 32), nil
}

func parsePortProto(portStr, protoStr string) (PortProto, error) {
	if portStr == "" || portStr[0] == '0' {
		return PortProto{}, errors.New("port must be 1..65535 without leading zeros")
	}
	v, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || v == 0 {
		return PortProto{}, errors.New("port must be 1..65535")
	}
	var proto uint8
	switch protoStr {
	case "tcp":
		proto = protoTCP
	case "udp":
		proto = protoUDP
	default:
		return PortProto{}, errors.New("protocol must be tcp or udp")
	}
	return PortProto{Port: uint16(v), Proto: proto}, nil
}

func parseDomainPattern(raw string) (pattern string, wildcard bool, err error) {
	s := strings.TrimSuffix(strings.ToLower(raw), ".")
	if strings.HasPrefix(s, "*.") {
		wildcard = true
		s = s[2:]
	}
	if len(s) == 0 || len(s) > 253 || strings.Contains(s, "*") {
		return "", false, errors.New("invalid domain pattern")
	}
	labels := strings.Split(s, ".")
	if len(labels) < 2 {
		return "", false, errors.New("domain must contain at least two labels")
	}
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", false, errors.New("invalid domain label")
		}
		for i := range len(label) {
			c := label[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') {
				return "", false, errors.New("invalid character in domain")
			}
		}
	}

	tld := labels[len(labels)-1]
	allDigits := true
	for i := range len(tld) {
		if tld[i] < '0' || tld[i] > '9' {
			allDigits = false
			break
		}
	}
	if allDigits {
		return "", false, errors.New("invalid numeric TLD")
	}
	return s, wildcard, nil
}

func matchDomainRules(qname string, rules []DomainRule) (allPorts bool, portProtos []PortProto, matched bool) {
	for _, r := range rules {
		hit := false
		if r.Wildcard {

			hit = len(qname) > len(r.Pattern)+1 && strings.HasSuffix(qname, "."+r.Pattern)
		} else {
			hit = qname == r.Pattern
		}
		if !hit {
			continue
		}
		matched = true
		if r.AllPorts {
			allPorts = true
		}
		for _, pp := range r.PortProtos {
			if !slices.Contains(portProtos, pp) {
				portProtos = append(portProtos, pp)
			}
		}
	}
	return allPorts, portProtos, matched
}

func encodeL4Key(e L4Entry) [12]byte {
	var key [12]byte
	ip4 := e.IP.As4()
	copy(key[0:4], ip4[:])
	key[4] = e.Proto
	binary.BigEndian.PutUint16(key[8:10], e.Port)
	return key
}
