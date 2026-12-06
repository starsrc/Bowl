package egress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"time"
)

const DefaultDNSLookupTimeout = 3 * time.Second

type DNSServerOptions struct {
	Slots         *SlotTable
	Resolver      Resolver
	TunnelConfig  DNSTunnelConfig
	LookupTimeout time.Duration
	PeerIPFunc    func(netip.AddrPort) netip.Addr
	Logger        *slog.Logger
}

type DNSServer struct {
	slots         *SlotTable
	resolver      Resolver
	tunnelCfg     DNSTunnelConfig
	lookupTimeout time.Duration
	peerIPFunc    func(netip.AddrPort) netip.Addr
	logger        *slog.Logger
}

func NewDNSServer(opts DNSServerOptions) *DNSServer {
	slots := opts.Slots
	if slots == nil {
		slots = NewSlotTable(SlotTableOptions{})
	}
	resolver := opts.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	tunnelCfg := opts.TunnelConfig
	if tunnelCfg == (DNSTunnelConfig{}) {
		tunnelCfg = DefaultDNSTunnelConfig()
	}
	timeout := opts.LookupTimeout
	if timeout <= 0 {
		timeout = DefaultDNSLookupTimeout
	}
	peerFn := opts.PeerIPFunc
	if peerFn == nil {
		peerFn = func(ap netip.AddrPort) netip.Addr {
			return ap.Addr().Unmap()
		}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &DNSServer{
		slots:         slots,
		resolver:      resolver,
		tunnelCfg:     tunnelCfg,
		lookupTimeout: timeout,
		peerIPFunc:    peerFn,
		logger:        logger,
	}
}

func (s *DNSServer) ServeUDP(ctx context.Context, conn *net.UDPConn) error {
	stopDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stopDone:
		}
	}()
	defer close(stopDone)

	var wg sync.WaitGroup
	buf := make([]byte, 4096)
	for {
		n, peer, err := conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				wg.Wait()
				return nil
			}
			wg.Wait()
			return err
		}
		packet := make([]byte, n)
		copy(packet, buf[:n])
		wg.Go(func() {
			s.handleQuery(ctx, conn, peer, packet)
		})
	}
}

func (s *DNSServer) handleQuery(ctx context.Context, conn *net.UDPConn, peer netip.AddrPort, packet []byte) {
	req, err := ParseDNSMessage(packet)
	if err != nil || req.IsResponse || req.QName == "" {
		return
	}

	replyError := func(rcode uint8) {
		wire, buildErr := BuildDNSResponse(req, rcode, nil, DefaultDNSResponseTTL)
		if buildErr != nil {
			return
		}
		_, _ = conn.WriteToUDPAddrPort(wire, peer)
	}

	slotIP := s.peerIPFunc(peer).Unmap()
	slot, ok := s.slots.Lookup(slotIP)
	if !ok {
		s.slots.RecordDenial("_unknown", 0, DenialUnknownSlot, req.QName)
		replyError(DNSRcodeRefused)
		return
	}

	if !s.slots.AllowDNS(slotIP, slot.Generation) {
		s.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialRateLimited, req.QName)
		replyError(DNSRcodeRefused)
		return
	}

	if _, isTunnel := CheckDNSTunnel(req.QName, s.tunnelCfg); isTunnel {
		s.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialBowlDNSTunnel, req.QName)
		replyError(DNSRcodeRefused)
		return
	}

	if policyErr := slot.Compiled.AllowDomain(req.QName); policyErr != nil {
		s.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialPolicyDenied, req.QName)
		replyError(DNSRcodeRefused)
		return
	}

	var ipNet string
	switch req.QType {
	case DNSTypeA:
		ipNet = "ip4"
	case DNSTypeAAAA:
		ipNet = "ip6"
	default:
		wire, buildErr := BuildDNSResponse(req, DNSRcodeNoError, nil, DefaultDNSResponseTTL)
		if buildErr == nil {
			_, _ = conn.WriteToUDPAddrPort(wire, peer)
		}
		return
	}

	lookupCtx, cancel := context.WithTimeout(ctx, s.lookupTimeout)
	defer cancel()

	addrs, lookupErr := s.resolver.LookupNetIP(lookupCtx, ipNet, req.QName)
	if lookupErr != nil {
		var dnsErr *net.DNSError
		if errors.As(lookupErr, &dnsErr) && dnsErr.IsNotFound {
			replyError(DNSRcodeNXDomain)
			return
		}
		replyError(DNSRcodeServFail)
		return
	}

	var filtered []netip.Addr
	for _, addr := range addrs {
		if IsSSRFBlocked(addr) {
			s.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialSSRF, req.QName)
			replyError(DNSRcodeRefused)
			return
		}
		unmapped := addr.Unmap()
		if (req.QType == DNSTypeA && unmapped.Is4()) || (req.QType == DNSTypeAAAA && unmapped.Is6()) {
			filtered = append(filtered, unmapped)
		}
	}

	for _, addr := range filtered {
		s.slots.RememberResolvedDomain(slotIP, slot.Generation, addr, req.QName)
	}

	wire, buildErr := BuildDNSResponse(req, DNSRcodeNoError, filtered, DefaultDNSResponseTTL)
	if buildErr != nil {
		s.logger.Debug("build dns response failed", "qname", req.QName, "error", buildErr)
		return
	}
	_, _ = conn.WriteToUDPAddrPort(wire, peer)
}
