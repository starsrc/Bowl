package bowlvs

import (
	"encoding/binary"
	"errors"
	"net/netip"
)

const (
	DefaultNetNSName       = "bowl-data"
	DefaultGuestIPv4       = "169.254.68.6"
	DefaultGatewayIPv4     = "169.254.68.5"
	DefaultDNSListenerIPv4 = "100.64.0.1"
	DefaultGatewayIPv6LL   = "fe80::b001"
	DefaultGatewayIPv6ULA  = "fd00:b001::1"
	DefaultGuestIPv6       = "fd00:b001::2"
	DefaultDNSListenerIPv6 = "fd00:b001:64::1"
	DefaultTCPProxyPort    = uint16(15001)
	DefaultDNSPort         = uint16(53)

	TCActOK       = 0
	TCActShot     = 2
	TCActRedirect = 7

	BPFFlagNoPrealloc     = uint32(1)
	BPFFlagPseudoHdr      = int32(1 << 4)
	BPFFlagMarkMangled0   = int32(1 << 5)
	BPFFlagCurrentNetNS   = int64(-1)
	DefaultEDTHorizonNsec = uint64(2_000_000_000)

	MapTapConfig   = "tap_config"
	MapNAT4ToTap   = "nat4_to_tap"
	MapNAT6ToTap   = "nat6_to_tap"
	MapSSRFDenyV4  = "ssrf_deny_v4"
	MapSSRFDenyV6  = "ssrf_deny_v6"
	MapRateState   = "rate_state"
	MapProxyConfig = "proxy_config"
	MapStats       = "stats"

	ProgTCXIngress = "bowlvs_tcx_ingress"
	ProgTCXEgress  = "bowlvs_tcx_egress"

	TapConfigSize   = uint32(64)
	LPMKeyV4Size    = uint32(8)
	LPMKeyV6Size    = uint32(20)
	RateStateSize   = uint32(24)
	ProxyConfigSize = uint32(68)
)

const (
	StatDropDefault uint32 = iota
	StatARPReply
	StatNDPReply
	StatSpoofDrop
	StatFragDrop
	StatSSRFDrop
	StatUDPDrop
	StatRateDrop
	StatTCPSteered
	StatDNSRewritten
	StatTXNATRewritten
	StatTXEDTPaced
	StatCount
)

var (
	ErrUnsupportedPlatform = errors.New("bowlvs: unsupported platform (requires Linux)")
	ErrIPAMExhausted       = errors.New("bowlvs: ipam slot pool exhausted")
	ErrInvalidSlot         = errors.New("bowlvs: invalid ipam slot")
	ErrSlotConflict        = errors.New("bowlvs: ipam slot already allocated")
	ErrWorkerClosed        = errors.New("bowlvs: netns worker closed")
	ErrInvalidConfig       = errors.New("bowlvs: invalid configuration")
)

var defaultGatewayMAC = [6]byte{0x02, 0xb0, 0x01, 0x00, 0x00, 0x01}

func DefaultGatewayMAC() [6]byte {
	return defaultGatewayMAC
}

type TapConfig struct {
	GuestIPv4       [4]byte
	NATIPv4         [4]byte
	GuestIPv6       [16]byte
	NATIPv6         [16]byte
	GuestMAC        [6]byte
	GatewayMAC      [6]byte
	Flags           uint32
	RateBytesPerSec uint64
}

func (c TapConfig) MarshalBinary() ([]byte, error) {
	buf := make([]byte, TapConfigSize)
	copy(buf[0:4], c.GuestIPv4[:])
	copy(buf[4:8], c.NATIPv4[:])
	copy(buf[8:24], c.GuestIPv6[:])
	copy(buf[24:40], c.NATIPv6[:])
	copy(buf[40:46], c.GuestMAC[:])
	copy(buf[46:52], c.GatewayMAC[:])
	binary.LittleEndian.PutUint32(buf[52:56], c.Flags)
	binary.LittleEndian.PutUint64(buf[56:64], c.RateBytesPerSec)
	return buf, nil
}

func (c *TapConfig) UnmarshalBinary(data []byte) error {
	if uint32(len(data)) != TapConfigSize {
		return ErrInvalidConfig
	}
	copy(c.GuestIPv4[:], data[0:4])
	copy(c.NATIPv4[:], data[4:8])
	copy(c.GuestIPv6[:], data[8:24])
	copy(c.NATIPv6[:], data[24:40])
	copy(c.GuestMAC[:], data[40:46])
	copy(c.GatewayMAC[:], data[46:52])
	c.Flags = binary.LittleEndian.Uint32(data[52:56])
	c.RateBytesPerSec = binary.LittleEndian.Uint64(data[56:64])
	return nil
}

type LPMKeyV4 struct {
	PrefixLen uint32
	Addr      [4]byte
}

func (k LPMKeyV4) MarshalBinary() ([]byte, error) {
	buf := make([]byte, LPMKeyV4Size)
	binary.LittleEndian.PutUint32(buf[0:4], k.PrefixLen)
	copy(buf[4:8], k.Addr[:])
	return buf, nil
}

type LPMKeyV6 struct {
	PrefixLen uint32
	Addr      [16]byte
}

func (k LPMKeyV6) MarshalBinary() ([]byte, error) {
	buf := make([]byte, LPMKeyV6Size)
	binary.LittleEndian.PutUint32(buf[0:4], k.PrefixLen)
	copy(buf[4:20], k.Addr[:])
	return buf, nil
}

type RateState struct {
	LastNS      uint64
	Tokens      uint64
	LastEDTNsec uint64
}

func (r RateState) MarshalBinary() ([]byte, error) {
	buf := make([]byte, RateStateSize)
	binary.LittleEndian.PutUint64(buf[0:8], r.LastNS)
	binary.LittleEndian.PutUint64(buf[8:16], r.Tokens)
	binary.LittleEndian.PutUint64(buf[16:24], r.LastEDTNsec)
	return buf, nil
}

type ProxyConfig struct {
	GatewayIPv4     [4]byte
	DNSListenerIPv4 [4]byte
	GatewayIPv6LL   [16]byte
	GatewayIPv6ULA  [16]byte
	DNSListenerIPv6 [16]byte
	GatewayMAC      [6]byte
	TCPProxyPort    uint16
	DNSListenerPort uint16
	Pad             uint16
}

func DefaultProxyConfig() ProxyConfig {
	return ProxyConfig{
		GatewayIPv4:     netip.MustParseAddr(DefaultGatewayIPv4).As4(),
		DNSListenerIPv4: netip.MustParseAddr(DefaultDNSListenerIPv4).As4(),
		GatewayIPv6LL:   netip.MustParseAddr(DefaultGatewayIPv6LL).As16(),
		GatewayIPv6ULA:  netip.MustParseAddr(DefaultGatewayIPv6ULA).As16(),
		DNSListenerIPv6: netip.MustParseAddr(DefaultDNSListenerIPv6).As16(),
		GatewayMAC:      DefaultGatewayMAC(),
		TCPProxyPort:    DefaultTCPProxyPort,
		DNSListenerPort: DefaultDNSPort,
	}
}

func (p ProxyConfig) MarshalBinary() ([]byte, error) {
	buf := make([]byte, ProxyConfigSize)
	copy(buf[0:4], p.GatewayIPv4[:])
	copy(buf[4:8], p.DNSListenerIPv4[:])
	copy(buf[8:24], p.GatewayIPv6LL[:])
	copy(buf[24:40], p.GatewayIPv6ULA[:])
	copy(buf[40:56], p.DNSListenerIPv6[:])
	copy(buf[56:62], p.GatewayMAC[:])
	binary.BigEndian.PutUint16(buf[62:64], p.TCPProxyPort)
	binary.BigEndian.PutUint16(buf[64:66], p.DNSListenerPort)
	binary.LittleEndian.PutUint16(buf[66:68], p.Pad)
	return buf, nil
}
