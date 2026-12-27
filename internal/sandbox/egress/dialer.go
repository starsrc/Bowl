package egress

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"syscall"
	"time"
)

const (
	defaultDialTimeout   = 15 * time.Second
	defaultDialKeepAlive = 30 * time.Second
)

type HostResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type SafeDialer struct {
	policy   *CompiledPolicy
	resolver HostResolver
	dialer   *net.Dialer
}

func NewSafeDialer(policy *CompiledPolicy, resolver HostResolver, timeout time.Duration) *SafeDialer {
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	return &SafeDialer{
		policy:   policy,
		resolver: resolver,
		dialer: &net.Dialer{
			Timeout:   timeout,
			KeepAlive: defaultDialKeepAlive,
			Control:   controlDial(policy),
		},
	}
}

func controlDial(policy *CompiledPolicy) func(network, address string, c syscall.RawConn) error {
	return func(_, address string, _ syscall.RawConn) error {
		if policy == nil {
			return ErrPolicyDenied
		}
		ap, err := netip.ParseAddrPort(address)
		if err != nil {
			return fmt.Errorf("%w: invalid dial address %q", ErrPolicyDenied, address)
		}
		action, reason := policy.evaluateResolvedIP(ap.Addr())
		if action != ActionAllow {
			return wrapPolicyReasonError(reason)
		}
		return nil
	}
}

func (d *SafeDialer) DialProtocolHostPort(ctx context.Context, protocol, network, host string, port int) (net.Conn, netip.Addr, string, error) {
	if ctx == nil {
		return nil, netip.Addr{}, "nil_context", ErrNilContext
	}
	if d.policy == nil {
		return nil, netip.Addr{}, "no_policy", ErrPolicyDenied
	}

	action, stage1Reason := d.policy.checkStage1(protocol, host, port)
	if action != ActionAllow {
		return nil, netip.Addr{}, stage1Reason, wrapPolicyReasonError(stage1Reason)
	}

	candidates, resolveReason, err := d.resolveCandidates(ctx, NormalizeHost(host))
	if err != nil {
		return nil, netip.Addr{}, resolveReason, err
	}

	allowedIPs, firstDenyReason := d.filterAllowedIPs(candidates)
	if len(allowedIPs) == 0 {
		return nil, candidates[0], firstDenyReason, wrapPolicyReasonError(firstDenyReason)
	}

	conn, ip, err := d.dialCandidates(ctx, network, allowedIPs, port)
	if err != nil {
		return nil, ip, "dial_error", err
	}
	return conn, ip, stage1Reason, nil
}

func (d *SafeDialer) resolveCandidates(ctx context.Context, normHost string) ([]netip.Addr, string, error) {
	if addr, err := netip.ParseAddr(normHost); err == nil {
		return []netip.Addr{addr.Unmap()}, "", nil
	}
	ips, err := d.resolver.LookupNetIP(ctx, "ip", normHost)
	if err != nil {
		return nil, "dns_error", fmt.Errorf("egress: resolve %s: %w", normHost, err)
	}
	if len(ips) == 0 {
		return nil, "dns_empty", fmt.Errorf("egress: resolve %s: no addresses", normHost)
	}
	candidates := make([]netip.Addr, 0, len(ips))
	for _, ip := range ips {
		candidates = append(candidates, ip.Unmap())
	}
	return candidates, "", nil
}

func (d *SafeDialer) filterAllowedIPs(candidates []netip.Addr) ([]netip.Addr, string) {
	allowedIPs := make([]netip.Addr, 0, len(candidates))
	firstDenyReason := ""
	for _, ip := range candidates {
		action, reason := d.policy.evaluateResolvedIP(ip)
		if action != ActionAllow {
			if firstDenyReason == "" {
				firstDenyReason = reason
			}
			continue
		}
		allowedIPs = append(allowedIPs, ip)
	}
	if len(allowedIPs) == 0 && firstDenyReason == "" {
		firstDenyReason = reasonDefaultDeny
	}
	return allowedIPs, firstDenyReason
}

func (d *SafeDialer) dialCandidates(ctx context.Context, network string, ips []netip.Addr, port int) (net.Conn, netip.Addr, error) {
	if network == "" {
		network = "tcp"
	}
	portStr := strconv.Itoa(port)
	var lastErr error
	for _, ip := range ips {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return nil, ips[0], lastErr
			}
			return nil, ips[0], err
		}
		target := net.JoinHostPort(ip.String(), portStr)
		conn, err := d.dialer.DialContext(ctx, network, target)
		if err == nil {
			return conn, ip, nil
		}
		lastErr = err
	}
	return nil, ips[0], lastErr
}
