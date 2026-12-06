package bowlvs

import "net/netip"

type PreBoundSockets struct {
	TCPv4FD    int
	TCPv6FD    int
	UDPv4DNSFD int
	UDPv6DNSFD int
	TCPv4Port  uint16
	TCPv6Port  uint16
	DNSv4Addr  netip.AddrPort
	DNSv6Addr  netip.AddrPort
}

func NewClosedPreBoundSockets() PreBoundSockets {
	return PreBoundSockets{
		TCPv4FD:    -1,
		TCPv6FD:    -1,
		UDPv4DNSFD: -1,
		UDPv6DNSFD: -1,
	}
}
