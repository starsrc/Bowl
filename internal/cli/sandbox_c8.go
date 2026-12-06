package cli

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
)

const (
	maxEgressDomainBytes = 255
	maxEgressPortNumber  = 65535
)

type egressPolicyJSON struct {
	DefaultDeny     bool     `json:"default_deny,omitempty"`
	AllowCIDRs      []string `json:"allow_cidrs,omitempty"`
	DenyCIDRs       []string `json:"deny_cidrs,omitempty"`
	AllowDomains    []string `json:"allow_domains,omitempty"`
	DenyDomains     []string `json:"deny_domains,omitempty"`
	AllowPorts      []uint32 `json:"allow_ports,omitempty"`
	DenyPorts       []uint32 `json:"deny_ports,omitempty"`
	RateBytesPerSec uint64   `json:"rate_bytes_per_sec,omitempty"`
	MaxConns        uint32   `json:"max_conns,omitempty"`
	MaxDNSQPS       uint32   `json:"max_dns_qps,omitempty"`
}

type sandboxNetworkDenialsJSON struct {
	LastReason string            `json:"last_reason,omitempty"`
	LastTarget string            `json:"last_target,omitempty"`
	LastAt     string            `json:"last_at,omitempty"`
	Counts     map[string]uint64 `json:"counts,omitempty"`
}

type sandboxNetworkJSON struct {
	Mode     string                     `json:"mode"`
	SlotIPv4 string                     `json:"slot_ipv4,omitempty"`
	SlotIPv6 string                     `json:"slot_ipv6,omitempty"`
	TapName  string                     `json:"tap_name,omitempty"`
	Policy   *egressPolicyJSON          `json:"policy,omitempty"`
	Denials  *sandboxNetworkDenialsJSON `json:"denials,omitempty"`
}

type sandboxNetworkFlags struct {
	mode        string
	defaultDeny bool
	allowCIDRs  []string
	denyCIDRs   []string
	allowDomain []string
	denyDomain  []string
	allowPorts  []string
	denyPorts   []string
	bps         uint64
	maxConns    uint32
	maxDNSQPS   uint32
}

func (f *sandboxNetworkFlags) bindFlags(flags *pflag.FlagSet, defaultMode string) {
	flags.StringVar(&f.mode, "network", defaultMode, "Sandbox network mode: none or egress")
	flags.BoolVar(&f.defaultDeny, "egress-default-deny", false, "Deny all egress traffic unless matched by an allow rule (requires --network egress)")
	flags.StringSliceVar(&f.allowCIDRs, "egress-allow-cidr", nil, "Allowed egress CIDR prefix (repeatable or comma-separated)")
	flags.StringSliceVar(&f.denyCIDRs, "egress-deny-cidr", nil, "Denied egress CIDR prefix (repeatable or comma-separated)")
	flags.StringSliceVar(&f.allowDomain, "egress-allow-domain", nil, "Allowed egress domain or wildcard (repeatable or comma-separated)")
	flags.StringSliceVar(&f.denyDomain, "egress-deny-domain", nil, "Denied egress domain or wildcard (repeatable or comma-separated)")
	flags.StringSliceVar(&f.allowPorts, "egress-allow-port", nil, "Allowed egress TCP/UDP port 1-65535 (repeatable or comma-separated)")
	flags.StringSliceVar(&f.denyPorts, "egress-deny-port", nil, "Denied egress TCP/UDP port 1-65535 (repeatable or comma-separated)")
	flags.Uint64Var(&f.bps, "egress-bps", 0, "Per-sandbox egress rate limit in bytes per second")
	flags.Uint32Var(&f.maxConns, "egress-max-conns", 0, "Maximum concurrent egress TCP connections per sandbox")
	flags.Uint32Var(&f.maxDNSQPS, "egress-max-dns-qps", 0, "Maximum egress DNS queries per second per sandbox")
}

var egressPolicyFlagNames = []string{
	"egress-default-deny",
	"egress-allow-cidr",
	"egress-deny-cidr",
	"egress-allow-domain",
	"egress-deny-domain",
	"egress-allow-port",
	"egress-deny-port",
	"egress-bps",
	"egress-max-conns",
	"egress-max-dns-qps",
}

func (f *sandboxNetworkFlags) anyEgressFlagSet(flags *pflag.FlagSet) bool {
	if flags != nil && slices.ContainsFunc(egressPolicyFlagNames, flags.Changed) {
		return true
	}
	return f.defaultDeny ||
		len(f.allowCIDRs) > 0 ||
		len(f.denyCIDRs) > 0 ||
		len(f.allowDomain) > 0 ||
		len(f.denyDomain) > 0 ||
		len(f.allowPorts) > 0 ||
		len(f.denyPorts) > 0 ||
		f.bps > 0 ||
		f.maxConns > 0 ||
		f.maxDNSQPS > 0
}

func parseNetworkModeFlag(raw string, allowUnspecified bool) (computev1.NetworkMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		if allowUnspecified {
			return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil
		}
		return computev1.NetworkMode_NETWORK_MODE_NONE, nil
	case "none":
		return computev1.NetworkMode_NETWORK_MODE_NONE, nil
	case "egress":
		return computev1.NetworkMode_NETWORK_MODE_EGRESS, nil
	default:
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, fmt.Errorf("invalid --network %q: must be none or egress", raw)
	}
}

func validateCIDRFlags(flagName string, values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(values))
	for _, raw := range values {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.ContainsRune(trimmed, '\x00') {
			return nil, fmt.Errorf("invalid %s %q: must be a valid CIDR prefix", flagName, raw)
		}
		if _, err := netip.ParsePrefix(trimmed); err != nil {
			return nil, fmt.Errorf("invalid %s %q: %w", flagName, raw, err)
		}
		out = append(out, trimmed)
	}
	return out, nil
}

func validateDomainFlags(flagName string, values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(values))
	for _, raw := range values {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || len(trimmed) > maxEgressDomainBytes || strings.ContainsRune(trimmed, '\x00') {
			return nil, fmt.Errorf("invalid %s %q: must be 1..%d bytes without NUL", flagName, raw, maxEgressDomainBytes)
		}
		out = append(out, trimmed)
	}
	return out, nil
}

func parsePortFlags(flagName string, values []string) ([]uint32, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := make([]uint32, 0, len(values))
	for _, raw := range values {
		trimmed := strings.TrimSpace(raw)
		port, err := strconv.ParseUint(trimmed, 10, 32)
		if err != nil || port == 0 || port > maxEgressPortNumber {
			return nil, fmt.Errorf("invalid %s %q: port must be in [1, %d]", flagName, raw, maxEgressPortNumber)
		}
		out = append(out, uint32(port))
	}
	return out, nil
}

func (f *sandboxNetworkFlags) build(flags *pflag.FlagSet, allowUnspecified bool) (computev1.NetworkMode, *computev1.EgressPolicy, error) {
	mode, err := parseNetworkModeFlag(f.mode, allowUnspecified)
	if err != nil {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, err
	}
	if !f.anyEgressFlagSet(flags) {
		return mode, nil, nil
	}
	if !allowUnspecified && mode != computev1.NetworkMode_NETWORK_MODE_EGRESS {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, errors.New("--egress-* flags require --network egress")
	}
	if allowUnspecified && mode == computev1.NetworkMode_NETWORK_MODE_NONE {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, errors.New("--egress-* flags cannot be combined with --network none")
	}

	allowCIDRs, err := validateCIDRFlags("--egress-allow-cidr", f.allowCIDRs)
	if err != nil {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, err
	}
	denyCIDRs, err := validateCIDRFlags("--egress-deny-cidr", f.denyCIDRs)
	if err != nil {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, err
	}
	allowDomains, err := validateDomainFlags("--egress-allow-domain", f.allowDomain)
	if err != nil {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, err
	}
	denyDomains, err := validateDomainFlags("--egress-deny-domain", f.denyDomain)
	if err != nil {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, err
	}
	allowPorts, err := parsePortFlags("--egress-allow-port", f.allowPorts)
	if err != nil {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, err
	}
	denyPorts, err := parsePortFlags("--egress-deny-port", f.denyPorts)
	if err != nil {
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil, err
	}

	policy := &computev1.EgressPolicy{
		DefaultDeny:     f.defaultDeny,
		AllowCidrs:      allowCIDRs,
		DenyCidrs:       denyCIDRs,
		AllowDomains:    allowDomains,
		DenyDomains:     denyDomains,
		AllowPorts:      allowPorts,
		DenyPorts:       denyPorts,
		RateBytesPerSec: f.bps,
		MaxConns:        f.maxConns,
		MaxDnsQps:       f.maxDNSQPS,
	}
	return mode, policy, nil
}

func networkModeLabel(mode computev1.NetworkMode) string {
	switch mode {
	case computev1.NetworkMode_NETWORK_MODE_EGRESS:
		return "egress"
	case computev1.NetworkMode_NETWORK_MODE_NONE, computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED:
		return "none"
	default:
		return "unknown"
	}
}

func toEgressPolicyJSON(p *computev1.EgressPolicy) *egressPolicyJSON {
	if p == nil {
		return nil
	}
	if !p.GetDefaultDeny() &&
		len(p.GetAllowCidrs()) == 0 &&
		len(p.GetDenyCidrs()) == 0 &&
		len(p.GetAllowDomains()) == 0 &&
		len(p.GetDenyDomains()) == 0 &&
		len(p.GetAllowPorts()) == 0 &&
		len(p.GetDenyPorts()) == 0 &&
		p.GetRateBytesPerSec() == 0 &&
		p.GetMaxConns() == 0 &&
		p.GetMaxDnsQps() == 0 {
		return nil
	}
	return &egressPolicyJSON{
		DefaultDeny:     p.GetDefaultDeny(),
		AllowCIDRs:      append([]string(nil), p.GetAllowCidrs()...),
		DenyCIDRs:       append([]string(nil), p.GetDenyCidrs()...),
		AllowDomains:    append([]string(nil), p.GetAllowDomains()...),
		DenyDomains:     append([]string(nil), p.GetDenyDomains()...),
		AllowPorts:      append([]uint32(nil), p.GetAllowPorts()...),
		DenyPorts:       append([]uint32(nil), p.GetDenyPorts()...),
		RateBytesPerSec: p.GetRateBytesPerSec(),
		MaxConns:        p.GetMaxConns(),
		MaxDNSQPS:       p.GetMaxDnsQps(),
	}
}

func toSandboxNetworkJSON(status *computev1.NetworkStatus) *sandboxNetworkJSON {
	if status == nil {
		return &sandboxNetworkJSON{Mode: "none"}
	}
	out := &sandboxNetworkJSON{
		Mode:     networkModeLabel(status.GetMode()),
		SlotIPv4: status.GetSlotIpv4(),
		SlotIPv6: status.GetSlotIpv6(),
		TapName:  status.GetTapName(),
		Policy:   toEgressPolicyJSON(status.GetPolicy()),
	}
	if d := status.GetDenials(); d != nil && (d.GetLastReason() != "" || d.GetLastTarget() != "" || len(d.GetCounts()) > 0) {
		var lastAt string
		if d.GetLastAt() != nil {
			lastAt = d.GetLastAt().AsTime().UTC().Format(time.RFC3339)
		}
		var counts map[string]uint64
		if len(d.GetCounts()) > 0 {
			counts = make(map[string]uint64, len(d.GetCounts()))
			maps.Copy(counts, d.GetCounts())
		}
		out.Denials = &sandboxNetworkDenialsJSON{
			LastReason: d.GetLastReason(),
			LastTarget: d.GetLastTarget(),
			LastAt:     lastAt,
			Counts:     counts,
		}
	}
	return out
}

func totalNetworkDenials(d *sandboxNetworkDenialsJSON) uint64 {
	if d == nil {
		return 0
	}
	var sum uint64
	for _, n := range d.Counts {
		sum += n
	}
	return sum
}

func formatSandboxNetworkSummary(n *sandboxNetworkJSON) string {
	if n == nil || n.Mode == "" {
		return "none"
	}
	if n.Mode != "egress" {
		return n.Mode
	}
	details := make([]string, 0, 3)
	if n.SlotIPv4 != "" {
		details = append(details, n.SlotIPv4)
	}
	if n.TapName != "" {
		details = append(details, n.TapName)
	}
	if total := totalNetworkDenials(n.Denials); total > 0 {
		details = append(details, fmt.Sprintf("denials=%d", total))
	}
	if len(details) == 0 {
		return n.Mode
	}
	return fmt.Sprintf("%s (%s)", n.Mode, strings.Join(details, ", "))
}

func printSandboxNetworkDetail(w io.Writer, n *sandboxNetworkJSON) {
	if n == nil || n.Mode == "" || n.Mode == "none" {
		fmt.Fprintln(w, "Network:        none")
		return
	}
	parts := []string{n.Mode}
	if n.SlotIPv4 != "" {
		parts = append(parts, "ipv4="+n.SlotIPv4)
	}
	if n.SlotIPv6 != "" {
		parts = append(parts, "ipv6="+n.SlotIPv6)
	}
	if n.TapName != "" {
		parts = append(parts, "tap="+n.TapName)
	}
	fmt.Fprintf(w, "Network:        %s\n", strings.Join(parts, " "))

	if n.Denials != nil {
		denialParts := make([]string, 0, 4)
		if n.Denials.LastReason != "" {
			denialParts = append(denialParts, "last="+n.Denials.LastReason)
		}
		if n.Denials.LastTarget != "" {
			denialParts = append(denialParts, "target="+n.Denials.LastTarget)
		}
		if n.Denials.LastAt != "" {
			denialParts = append(denialParts, "at="+n.Denials.LastAt)
		}
		if len(n.Denials.Counts) > 0 {
			keys := slices.Sorted(maps.Keys(n.Denials.Counts))
			pairs := make([]string, 0, len(keys))
			for _, k := range keys {
				pairs = append(pairs, fmt.Sprintf("%s=%d", k, n.Denials.Counts[k]))
			}
			denialParts = append(denialParts, "counts=["+strings.Join(pairs, ",")+"]")
		}
		if len(denialParts) > 0 {
			fmt.Fprintf(w, "Net Denials:    %s\n", strings.Join(denialParts, " "))
		}
	}
}
