package guestagent

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"strings"
)

const (
	DefaultGuestInterfaceName = "eth0"
	DefaultGuestIPv4CIDR      = "169.254.68.6/30"
	DefaultGuestGatewayIPv4   = "169.254.68.5"
	DefaultGuestIPv6CIDR      = "fd00:b001::2/64"
	DefaultGuestGatewayIPv6   = "fd00:b001::1"
	DefaultResolvConfPath     = "/etc/resolv.conf"
	DefaultResolvConfContent  = "nameserver 169.254.68.5\n"

	nlAFUnspec = uint8(0)
	nlAFInet   = uint8(2)
	nlAFInet6  = uint8(10)

	nlMsgError = uint16(0x2)

	nlMFRequest = uint16(0x1)
	nlMFAck     = uint16(0x4)
	nlMFReplace = uint16(0x100)
	nlMFCreate  = uint16(0x400)

	rtmNewLink  = uint16(16)
	rtmGetLink  = uint16(18)
	rtmNewAddr  = uint16(20)
	rtmNewRoute = uint16(24)

	nlIFFUp    = uint32(0x1)
	iflaIfName = uint16(3)

	ifaAddress       = uint16(1)
	ifaLocal         = uint16(2)
	ifaFlagNoDAD     = uint8(0x02)
	rtScopeUniverse  = uint8(0)
	rtTableMain      = uint8(254)
	rtProtBoot       = uint8(3)
	rtNUnicast       = uint8(1)
	rtaOif           = uint16(4)
	rtaGateway       = uint16(5)
	nlHeaderLen      = 16
	nlErrorHeaderLen = 20
	nlIfInfoMsgLen   = 16
)

var ErrInterfaceNotFound = errors.New("guestagent: network interface not found")

type NetBootstrapConfig struct {
	InterfaceName  string
	IPv4CIDR       string
	GatewayIPv4    string
	IPv6CIDR       string
	GatewayIPv6    string
	ResolvConfPath string
	DNSNameserver  string
}

type NetBootstrapOps interface {
	LookupInterfaceIndex(name string) (int, error)
	SendNetlink(req []byte) error
	WriteResolvConf(path string, content []byte) error
}

func nlAlign4(n int) int {
	return (n + 3) &^ 3
}

func appendNLA(buf []byte, attrType uint16, payload []byte) []byte {
	attrLen := 4 + len(payload)
	alignedLen := nlAlign4(attrLen)
	start := len(buf)
	buf = append(buf, make([]byte, alignedLen)...)
	binary.LittleEndian.PutUint16(buf[start:start+2], uint16(attrLen))
	binary.LittleEndian.PutUint16(buf[start+2:start+4], attrType)
	copy(buf[start+4:start+4+len(payload)], payload)
	return buf
}

func finalizeNLMsg(msgType, flags uint16, seq uint32, body []byte) []byte {
	totalLen := nlAlign4(nlHeaderLen + len(body))
	msg := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(msg[0:4], uint32(totalLen))
	binary.LittleEndian.PutUint16(msg[4:6], msgType)
	binary.LittleEndian.PutUint16(msg[6:8], flags)
	binary.LittleEndian.PutUint32(msg[8:12], seq)
	binary.LittleEndian.PutUint32(msg[12:16], 0)
	copy(msg[nlHeaderLen:nlHeaderLen+len(body)], body)
	return msg
}

func BuildGetLinkByNameNetlinkMessage(ifName string, seq uint32) []byte {
	body := make([]byte, nlIfInfoMsgLen)
	body[0] = nlAFUnspec
	nameBytes := append([]byte(ifName), 0)
	body = appendNLA(body, iflaIfName, nameBytes)
	return finalizeNLMsg(rtmGetLink, nlMFRequest, seq, body)
}

func BuildLinkUpNetlinkMessage(ifIndex int32, seq uint32) []byte {
	body := make([]byte, nlIfInfoMsgLen)
	body[0] = nlAFUnspec
	binary.LittleEndian.PutUint32(body[4:8], uint32(ifIndex))
	binary.LittleEndian.PutUint32(body[8:12], nlIFFUp)
	binary.LittleEndian.PutUint32(body[12:16], nlIFFUp)
	return finalizeNLMsg(rtmNewLink, nlMFRequest|nlMFAck, seq, body)
}

func BuildAddAddrNetlinkMessage(ifIndex uint32, prefix netip.Prefix, seq uint32) []byte {
	body := make([]byte, 8)
	var raw []byte
	if prefix.Addr().Is4() {
		body[0] = nlAFInet
		a4 := prefix.Addr().As4()
		raw = a4[:]
	} else {
		body[0] = nlAFInet6
		body[2] = ifaFlagNoDAD
		a16 := prefix.Addr().As16()
		raw = a16[:]
	}
	body[1] = uint8(prefix.Bits())
	body[3] = rtScopeUniverse
	binary.LittleEndian.PutUint32(body[4:8], ifIndex)
	body = appendNLA(body, ifaLocal, raw)
	body = appendNLA(body, ifaAddress, raw)
	return finalizeNLMsg(rtmNewAddr, nlMFRequest|nlMFAck|nlMFCreate|nlMFReplace, seq, body)
}

func BuildDefaultRouteNetlinkMessage(ifIndex uint32, gateway netip.Addr, seq uint32) []byte {
	body := make([]byte, 12)
	var raw []byte
	if gateway.Is4() {
		body[0] = nlAFInet
		a4 := gateway.As4()
		raw = a4[:]
	} else {
		body[0] = nlAFInet6
		a16 := gateway.As16()
		raw = a16[:]
	}
	body[4] = rtTableMain
	body[5] = rtProtBoot
	body[6] = rtScopeUniverse
	body[7] = rtNUnicast

	body = appendNLA(body, rtaGateway, raw)
	var oifBuf [4]byte
	binary.LittleEndian.PutUint32(oifBuf[:], ifIndex)
	body = appendNLA(body, rtaOif, oifBuf[:])
	return finalizeNLMsg(rtmNewRoute, nlMFRequest|nlMFAck|nlMFCreate|nlMFReplace, seq, body)
}

func ParseNetlinkAck(resp []byte) (int32, error) {
	if len(resp) < nlErrorHeaderLen {
		return 0, errors.New("guestagent: short netlink response")
	}
	msgLen := binary.LittleEndian.Uint32(resp[0:4])
	if int(msgLen) > len(resp) || msgLen < nlErrorHeaderLen {
		return 0, errors.New("guestagent: truncated netlink message")
	}
	msgType := binary.LittleEndian.Uint16(resp[4:6])
	if msgType != nlMsgError {
		return 0, fmt.Errorf("guestagent: unexpected netlink message type %d", msgType)
	}
	code := int32(binary.LittleEndian.Uint32(resp[16:20]))
	return code, nil
}

func ParseNetlinkLinkIndex(resp []byte) (linkIndex int, errCode int32, err error) {
	if len(resp) < nlErrorHeaderLen {
		return 0, 0, errors.New("guestagent: short netlink link response")
	}
	msgLen := binary.LittleEndian.Uint32(resp[0:4])
	if int(msgLen) > len(resp) || msgLen < nlErrorHeaderLen {
		return 0, 0, errors.New("guestagent: truncated netlink link message")
	}
	msgType := binary.LittleEndian.Uint16(resp[4:6])
	if msgType == nlMsgError {
		return 0, int32(binary.LittleEndian.Uint32(resp[16:20])), nil
	}
	if msgType != rtmNewLink || msgLen < nlHeaderLen+nlIfInfoMsgLen {
		return 0, 0, fmt.Errorf("guestagent: unexpected netlink link message type %d", msgType)
	}
	ifIndex := int32(binary.LittleEndian.Uint32(resp[nlHeaderLen+4 : nlHeaderLen+8]))
	return int(ifIndex), 0, nil
}

func BootstrapNetwork(cfg NetBootstrapConfig, ops NetBootstrapOps) (bool, error) {
	if ops == nil {
		ops = defaultNetBootstrapOps()
	}

	ifName := strings.TrimSpace(cfg.InterfaceName)
	if ifName == "" {
		ifName = DefaultGuestInterfaceName
	}

	ifIndex, err := ops.LookupInterfaceIndex(ifName)
	if err != nil {
		if errors.Is(err, ErrInterfaceNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("lookup guest interface %s: %w", ifName, err)
	}
	if ifIndex <= 0 {
		return false, fmt.Errorf("%w: invalid interface index %d for %s", ErrInvalidArgument, ifIndex, ifName)
	}

	ipv4CIDR := strings.TrimSpace(cfg.IPv4CIDR)
	if ipv4CIDR == "" {
		ipv4CIDR = DefaultGuestIPv4CIDR
	}
	v4Prefix, err := netip.ParsePrefix(ipv4CIDR)
	if err != nil || !v4Prefix.Addr().Is4() {
		return false, fmt.Errorf("%w: invalid guest ipv4 cidr %q", ErrInvalidArgument, ipv4CIDR)
	}

	gw4Str := strings.TrimSpace(cfg.GatewayIPv4)
	if gw4Str == "" {
		gw4Str = DefaultGuestGatewayIPv4
	}
	gw4, err := netip.ParseAddr(gw4Str)
	if err != nil || !gw4.Is4() {
		return false, fmt.Errorf("%w: invalid guest ipv4 gateway %q", ErrInvalidArgument, gw4Str)
	}

	var seq uint32
	nextSeq := func() uint32 {
		seq++
		return seq
	}

	if err := ops.SendNetlink(BuildLinkUpNetlinkMessage(int32(ifIndex), nextSeq())); err != nil {
		return false, fmt.Errorf("bring %s up: %w", ifName, err)
	}
	if err := ops.SendNetlink(BuildAddAddrNetlinkMessage(uint32(ifIndex), v4Prefix, nextSeq())); err != nil {
		return false, fmt.Errorf("assign %s ipv4 %s: %w", ifName, v4Prefix, err)
	}
	if err := ops.SendNetlink(BuildDefaultRouteNetlinkMessage(uint32(ifIndex), gw4, nextSeq())); err != nil {
		return false, fmt.Errorf("add %s ipv4 default route via %s: %w", ifName, gw4, err)
	}

	ipv6CIDR := strings.TrimSpace(cfg.IPv6CIDR)
	if ipv6CIDR == "" {
		ipv6CIDR = DefaultGuestIPv6CIDR
	}
	gw6Str := strings.TrimSpace(cfg.GatewayIPv6)
	if gw6Str == "" {
		gw6Str = DefaultGuestGatewayIPv6
	}
	if v6Prefix, pErr := netip.ParsePrefix(ipv6CIDR); pErr == nil && v6Prefix.Addr().Is6() {
		if gw6, gErr := netip.ParseAddr(gw6Str); gErr == nil && gw6.Is6() {
			if addr6Err := ops.SendNetlink(BuildAddAddrNetlinkMessage(uint32(ifIndex), v6Prefix, nextSeq())); addr6Err == nil {
				_ = ops.SendNetlink(BuildDefaultRouteNetlinkMessage(uint32(ifIndex), gw6, nextSeq()))
			}
		}
	}

	resolvPath := strings.TrimSpace(cfg.ResolvConfPath)
	if resolvPath == "" {
		resolvPath = DefaultResolvConfPath
	}
	dnsNS := strings.TrimSpace(cfg.DNSNameserver)
	if dnsNS == "" {
		dnsNS = gw4.String()
	}
	resolvContent := []byte("nameserver " + dnsNS + "\n")
	if err := ops.WriteResolvConf(resolvPath, resolvContent); err != nil {
		return false, fmt.Errorf("write %s: %w", resolvPath, err)
	}

	return true, nil
}
