package egress

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/bowlvs"
)

type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type UpstreamDialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

type UpstreamDialerFunc func(ctx context.Context, network, address string) (net.Conn, error)

func (f UpstreamDialerFunc) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return f(ctx, network, address)
}

type SmokescreenDialerOptions struct {
	Resolver        Resolver
	BaseDialContext func(ctx context.Context, network, address string) (net.Conn, error)
	Timeout         time.Duration
	KeepAlive       time.Duration
}

type SmokescreenDialer struct {
	resolver Resolver
	baseDial func(ctx context.Context, network, address string) (net.Conn, error)
}

var _ UpstreamDialer = (*SmokescreenDialer)(nil)

func NewSmokescreenDialer(opts SmokescreenDialerOptions) *SmokescreenDialer {
	resolver := opts.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	baseDial := opts.BaseDialContext
	if baseDial == nil {
		timeout := opts.Timeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		keepAlive := opts.KeepAlive
		if keepAlive <= 0 {
			keepAlive = 30 * time.Second
		}
		d := &net.Dialer{
			Timeout:   timeout,
			KeepAlive: keepAlive,
		}
		baseDial = d.DialContext
	}
	return &SmokescreenDialer{
		resolver: resolver,
		baseDial: baseDial,
	}
}

func IsSSRFBlocked(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	if bowlvs.IsSSRFDenied(addr) {
		return true
	}
	unmapped := addr.Unmap()
	if unmapped != addr && bowlvs.IsSSRFDenied(unmapped) {
		return true
	}
	return false
}

func (d *SmokescreenDialer) ValidateIP(addr netip.Addr) error {
	if IsSSRFBlocked(addr) {
		return fmt.Errorf("%w: %s", ErrSSRFBlocked, addr)
	}
	return nil
}

func (d *SmokescreenDialer) DialAddrPort(ctx context.Context, network string, dst netip.AddrPort) (net.Conn, error) {
	if !dst.IsValid() {
		return nil, fmt.Errorf("%w: invalid address", ErrSSRFBlocked)
	}
	if err := d.ValidateIP(dst.Addr()); err != nil {
		return nil, err
	}
	return d.baseDial(ctx, network, dst.String())
}

func (d *SmokescreenDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("%w: parse target %q: %w", ErrInvalidConfig, address, err)
	}
	portNum, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || portNum == 0 {
		return nil, fmt.Errorf("%w: invalid port %q", ErrInvalidConfig, portStr)
	}
	port := uint16(portNum)

	if literal, parseErr := netip.ParseAddr(host); parseErr == nil {
		return d.DialAddrPort(ctx, network, netip.AddrPortFrom(literal, port))
	}

	ipNet := "ip"
	switch strings.ToLower(network) {
	case "tcp4", "udp4":
		ipNet = "ip4"
	case "tcp6", "udp6":
		ipNet = "ip6"
	}

	addrs, err := d.resolver.LookupNetIP(ctx, ipNet, host)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("resolve %q: no addresses returned", host)
	}

	for _, addr := range addrs {
		if IsSSRFBlocked(addr) {
			return nil, fmt.Errorf("%w: host %q resolved to blocked ip %s", ErrSSRFBlocked, host, addr)
		}
	}

	var lastErr error
	for _, addr := range addrs {
		pinned := netip.AddrPortFrom(addr.Unmap(), port)
		conn, dialErr := d.baseDial(ctx, network, pinned.String())
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr
	}
	return nil, lastErr
}
