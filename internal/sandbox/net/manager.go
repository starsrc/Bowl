package net

import (
	"fmt"
	stdnet "net"
	"net/netip"
	"strings"

	"github.com/miekg/dns"
)

type ManagerConfig struct {
	HostCIDR        string
	VrtCIDR         string
	MaxSlots        int
	GlobalDenyOut   []string
	DNSUpstreams    []string
	ManageDockerFwd bool
}

func normalizeManagerConfig(cfg ManagerConfig) (hostCIDR, vrtCIDR netip.Prefix, maxSlots int, err error) {
	if cfg.HostCIDR == "" {
		cfg.HostCIDR = DefaultHostCIDR
	}
	if cfg.VrtCIDR == "" {
		cfg.VrtCIDR = DefaultVrtCIDR
	}
	if cfg.MaxSlots == 0 {
		cfg.MaxSlots = DefaultMaxSlots
	}
	hostCIDR, err = netip.ParsePrefix(cfg.HostCIDR)
	if err != nil || !hostCIDR.Addr().Is4() {
		return netip.Prefix{}, netip.Prefix{}, 0, fmt.Errorf("net: invalid host_cidr %q", cfg.HostCIDR)
	}
	vrtCIDR, err = netip.ParsePrefix(cfg.VrtCIDR)
	if err != nil || !vrtCIDR.Addr().Is4() {
		return netip.Prefix{}, netip.Prefix{}, 0, fmt.Errorf("net: invalid vrt_cidr %q", cfg.VrtCIDR)
	}
	return hostCIDR.Masked(), vrtCIDR.Masked(), cfg.MaxSlots, nil
}

func buildGlobalDeny(extra []string) ([]netip.Prefix, error) {
	cidrs := make([]netip.Prefix, 0, len(defaultGlobalDenyCIDRs)+len(extra)+4)
	cidrs = append(cidrs, defaultGlobalDenyCIDRs...)

	addrs, err := stdnet.InterfaceAddrs()
	if err != nil {
		return nil, fmt.Errorf("net: list host addresses: %w", err)
	}
	for _, a := range addrs {
		ipNet, ok := a.(*stdnet.IPNet)
		if !ok {
			continue
		}
		ip4 := ipNet.IP.To4()
		if ip4 == nil || ip4.IsLoopback() {
			continue
		}
		cidrs = append(cidrs, netip.PrefixFrom(netip.AddrFrom4([4]byte(ip4)), 32))
	}

	for _, raw := range extra {
		pfx, err := parseIPv4OrCIDR(raw)
		if err != nil {
			return nil, fmt.Errorf("net: invalid global_deny_out %q: %w", raw, err)
		}
		cidrs = append(cidrs, pfx)
	}
	return MergeIPv4Prefixes(cidrs), nil
}

func resolveDNSUpstreams(configured []string) ([]string, error) {
	var out []string
	if len(configured) > 0 {
		for _, raw := range configured {
			host, port, err := stdnet.SplitHostPort(raw)
			if err != nil {
				host, port = raw, "53"
			}
			addr, err := netip.ParseAddr(strings.TrimSpace(host))
			if err != nil || !addr.Is4() {
				return nil, fmt.Errorf("net: invalid DNS upstream %q", raw)
			}
			out = append(out, stdnet.JoinHostPort(addr.String(), port))
		}
		return out, nil
	}

	cc, err := dns.ClientConfigFromFile("/etc/resolv.conf")
	if err != nil {
		return nil, fmt.Errorf("net: read /etc/resolv.conf: %w", err)
	}
	for _, srv := range cc.Servers {
		addr, err := netip.ParseAddr(srv)
		if err != nil || !addr.Is4() {
			continue
		}
		out = append(out, stdnet.JoinHostPort(addr.String(), cc.Port))
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("net: no usable IPv4 DNS upstream found in /etc/resolv.conf")
	}
	return out, nil
}
