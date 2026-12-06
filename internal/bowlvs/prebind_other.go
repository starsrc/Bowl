//go:build !unix

package bowlvs

import "os"

func (p *PreBoundSockets) ExtraFiles() ([]*os.File, error) {
	return nil, ErrUnsupportedPlatform
}

func (p *PreBoundSockets) Close() error {
	p.TCPv4FD = -1
	p.TCPv6FD = -1
	p.UDPv4DNSFD = -1
	p.UDPv6DNSFD = -1
	return nil
}
