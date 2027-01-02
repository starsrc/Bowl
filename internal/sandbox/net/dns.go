package net

import (
	"errors"
	"maps"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/miekg/dns"
)

const (
	DNSMinTTL        = 300 * time.Second
	DNSMaxTTL        = 86400 * time.Second
	DNSRateLimitQPS  = 100
	DNSRateBurst     = 200
	DNSMaxLearnedIPs = 4096
	DNSMaxCNAMEHops  = 8
	dnsUpstreamTO    = 3 * time.Second
)

type firewallApplier interface {
	Apply(cp CompiledPolicy, dynIPs map[netip.Addr]time.Duration, dynL4 map[L4Entry]time.Duration) error
	AddLearned(ips map[netip.Addr]time.Duration, l4s map[L4Entry]time.Duration) error
}

type DNSProxy struct {
	mu        sync.Mutex
	policy    CompiledPolicy
	fw        firewallApplier
	upstreams []string
	udpSrv    *dns.Server
	tcpSrv    *dns.Server
	learned   map[string]map[netip.Addr]time.Time

	rateMu     sync.Mutex
	tokens     float64
	lastRefill time.Time
}

func newDNSProxy(udpConn net.PacketConn, tcpLn net.Listener, fw firewallApplier, cp CompiledPolicy, upstreams []string) *DNSProxy {
	p := &DNSProxy{
		policy:    cp,
		fw:        fw,
		upstreams: upstreams,
		learned:   make(map[string]map[netip.Addr]time.Time),
	}
	handler := dns.HandlerFunc(p.serveDNS)
	p.udpSrv = &dns.Server{PacketConn: udpConn, Handler: handler}
	p.tcpSrv = &dns.Server{Listener: tcpLn, Handler: handler}
	go func() { _ = p.udpSrv.ActivateAndServe() }()
	go func() { _ = p.tcpSrv.ActivateAndServe() }()
	return p
}

func (p *DNSProxy) Close() error {
	return errors.Join(p.udpSrv.Shutdown(), p.tcpSrv.Shutdown())
}

func (p *DNSProxy) UpdatePolicy(cp CompiledPolicy) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	nextLearned := make(map[string]map[netip.Addr]time.Time, len(p.learned))
	dynIPs := make(map[netip.Addr]time.Duration)
	dynL4 := make(map[L4Entry]time.Duration)

	for qname, ips := range p.learned {
		allPorts, portProtos, matched := matchDomainRules(qname, cp.DomainRules)
		if !matched {
			continue
		}
		kept := make(map[netip.Addr]time.Time, len(ips))
		for ip, exp := range ips {
			rem := exp.Sub(now)
			if rem <= 0 {
				continue
			}
			kept[ip] = exp
			if allPorts {
				dynIPs[ip] = max(dynIPs[ip], rem)
			} else {
				for _, pp := range portProtos {
					k := L4Entry{IP: ip, Port: pp.Port, Proto: pp.Proto}
					dynL4[k] = max(dynL4[k], rem)
				}
			}
		}
		if len(kept) > 0 {
			nextLearned[qname] = kept
		}
	}

	if err := p.fw.Apply(cp, dynIPs, dynL4); err != nil {
		return err
	}
	p.policy = cp
	p.learned = nextLearned
	return nil
}

func (p *DNSProxy) allowRate(now time.Time) bool {
	p.rateMu.Lock()
	defer p.rateMu.Unlock()
	if p.lastRefill.IsZero() {
		p.lastRefill = now
		p.tokens = DNSRateBurst
	}
	p.tokens = min(float64(DNSRateBurst), p.tokens+now.Sub(p.lastRefill).Seconds()*DNSRateLimitQPS)
	p.lastRefill = now
	if p.tokens < 1 {
		return false
	}
	p.tokens--
	return true
}

func (p *DNSProxy) serveDNS(w dns.ResponseWriter, r *dns.Msg) {
	replyCode := func(rcode int) {
		m := new(dns.Msg)
		m.SetRcode(r, rcode)
		_ = w.WriteMsg(m)
	}

	if !p.allowRate(time.Now()) {
		replyCode(dns.RcodeRefused)
		return
	}
	if len(r.Question) == 0 {
		replyCode(dns.RcodeFormatError)
		return
	}
	q := r.Question[0]
	if q.Qclass != dns.ClassINET {
		replyCode(dns.RcodeRefused)
		return
	}

	if q.Qtype == dns.TypeAAAA {
		replyCode(dns.RcodeSuccess)
		return
	}

	qname := strings.TrimSuffix(strings.ToLower(q.Name), ".")
	p.mu.Lock()
	denyAll := len(p.policy.DenyCIDRs) == 1 && p.policy.DenyCIDRs[0] == allIPv4Prefix
	_, _, matched := matchDomainRules(qname, p.policy.DomainRules)
	p.mu.Unlock()

	if denyAll && !matched {
		replyCode(dns.RcodeRefused)
		return
	}

	proto := "udp"
	if w.LocalAddr().Network() == "tcp" {
		proto = "tcp"
	}
	resp, err := p.exchangeUpstream(r, proto)
	if err != nil {
		replyCode(dns.RcodeServerFailure)
		return
	}

	if resp.Rcode == dns.RcodeSuccess {
		if err := p.learnFromAnswer(qname, resp.Answer); err != nil {
			replyCode(dns.RcodeServerFailure)
			return
		}
	}

	_ = w.WriteMsg(resp)
}

func (p *DNSProxy) exchangeUpstream(r *dns.Msg, proto string) (*dns.Msg, error) {
	c := &dns.Client{Net: proto, Timeout: dnsUpstreamTO}
	var lastErr error
	for _, up := range p.upstreams {
		resp, _, err := c.Exchange(r, up)
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

func (p *DNSProxy) learnFromAnswer(qname string, answers []dns.RR) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	allPorts, portProtos, matched := matchDomainRules(qname, p.policy.DomainRules)
	if !matched {
		return nil
	}

	records := extractValidARecords(qname, answers, p.policy.GlobalDenyCIDRs)
	if len(records) == 0 {
		return nil
	}

	now := time.Now()
	total := p.pruneExpiredLocked(now)

	existing := p.learned[qname]
	addIPs := make(map[netip.Addr]time.Duration)
	addL4 := make(map[L4Entry]time.Duration)
	pending := make(map[netip.Addr]time.Time)
	needRefresh := false

	for ip, ttl := range records {
		exp := now.Add(ttl)
		if curExp, ok := existing[ip]; ok {
			if !exp.After(curExp) {
				continue
			}
			needRefresh = true
		} else {
			if total >= DNSMaxLearnedIPs {
				continue
			}
			total++

			for _, ips := range p.learned {
				if otherExp, ok := ips[ip]; ok && exp.After(otherExp) {
					needRefresh = true
					break
				}
			}
		}
		pending[ip] = exp
		if allPorts {
			addIPs[ip] = ttl
		} else {
			for _, pp := range portProtos {
				addL4[L4Entry{IP: ip, Port: pp.Port, Proto: pp.Proto}] = ttl
			}
		}
	}

	if len(pending) == 0 {
		return nil
	}

	if needRefresh {
		dynIPs := make(map[netip.Addr]time.Duration)
		dynL4 := make(map[L4Entry]time.Duration)
		for dom, ips := range p.learned {
			domAll, domPP, ok := matchDomainRules(dom, p.policy.DomainRules)
			if !ok {
				continue
			}
			for ip, exp := range ips {
				if rem := exp.Sub(now); rem > 0 {
					if domAll {
						dynIPs[ip] = max(dynIPs[ip], rem)
					} else {
						for _, pp := range domPP {
							k := L4Entry{IP: ip, Port: pp.Port, Proto: pp.Proto}
							dynL4[k] = max(dynL4[k], rem)
						}
					}
				}
			}
		}
		for ip, ttl := range addIPs {
			dynIPs[ip] = max(dynIPs[ip], ttl)
		}
		for k, ttl := range addL4 {
			dynL4[k] = max(dynL4[k], ttl)
		}
		if err := p.fw.Apply(p.policy, dynIPs, dynL4); err != nil {
			return err
		}
	} else {
		if err := p.fw.AddLearned(addIPs, addL4); err != nil {
			return err
		}
	}

	if existing == nil {
		existing = make(map[netip.Addr]time.Time, len(pending))
		p.learned[qname] = existing
	}
	maps.Copy(existing, pending)
	return nil
}

func (p *DNSProxy) pruneExpiredLocked(now time.Time) int {
	total := 0
	for qname, ips := range p.learned {
		for ip, exp := range ips {
			if !exp.After(now) {
				delete(ips, ip)
			}
		}
		if len(ips) == 0 {
			delete(p.learned, qname)
		} else {
			total += len(ips)
		}
	}
	return total
}

func extractValidARecords(qname string, answers []dns.RR, globalDeny []netip.Prefix) map[netip.Addr]time.Duration {
	cnameNext := make(map[string]string)
	for _, rr := range answers {
		c, ok := rr.(*dns.CNAME)
		if !ok {
			continue
		}
		owner := strings.TrimSuffix(strings.ToLower(c.Hdr.Name), ".")
		target := strings.TrimSuffix(strings.ToLower(c.Target), ".")
		if owner != "" && target != "" && owner != target {
			if _, exists := cnameNext[owner]; !exists {
				cnameNext[owner] = target
			}
		}
	}

	validOwners := map[string]struct{}{qname: {}}
	cur := qname
	for range DNSMaxCNAMEHops {
		next, ok := cnameNext[cur]
		if !ok {
			break
		}
		if _, loop := validOwners[next]; loop {
			break
		}
		validOwners[next] = struct{}{}
		cur = next
	}

	out := make(map[netip.Addr]time.Duration)
	for _, rr := range answers {
		a, ok := rr.(*dns.A)
		if !ok {
			continue
		}
		owner := strings.TrimSuffix(strings.ToLower(a.Hdr.Name), ".")
		if _, ok := validOwners[owner]; !ok {
			continue
		}
		ip4 := a.A.To4()
		if ip4 == nil {
			continue
		}
		addr := netip.AddrFrom4([4]byte(ip4))
		if prefixContainsAddr(globalDeny, addr) {
			continue
		}
		ttl := min(max(time.Duration(a.Hdr.Ttl)*time.Second, DNSMinTTL), DNSMaxTTL)
		out[addr] = max(out[addr], ttl)
	}
	return out
}
