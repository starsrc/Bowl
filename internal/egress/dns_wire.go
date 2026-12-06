package egress

import (
	"encoding/binary"
	"fmt"
	"math"
	"net/netip"
	"strings"
)

const (
	DNSTypeA     uint16 = 1
	DNSTypeAAAA  uint16 = 28
	DNSClassIN   uint16 = 1
	DNSHeaderLen        = 12

	DNSRcodeNoError  uint8 = 0
	DNSRcodeFormErr  uint8 = 1
	DNSRcodeServFail uint8 = 2
	DNSRcodeNXDomain uint8 = 3
	DNSRcodeRefused  uint8 = 5

	dnsFlagQR uint16 = 1 << 15
	dnsFlagRD uint16 = 1 << 8
	dnsFlagRA uint16 = 1 << 7

	DefaultDNSMaxLabelLen      = 48
	DefaultDNSMaxQNAMELen      = 180
	DefaultDNSMaxLabels        = 8
	DefaultDNSMinEntropyLen    = 20
	DefaultDNSMaxLabelEntropy  = 3.85
	DefaultDNSResponseTTL      = uint32(60)
	maxDNSPacketSize           = 1232
	maxDNSCompressionRedirects = 16
)

type DNSMessage struct {
	ID          uint16
	Flags       uint16
	IsResponse  bool
	Rcode       uint8
	QName       string
	QType       uint16
	QClass      uint16
	AnswerAddrs []netip.Addr
}

type DNSTunnelConfig struct {
	MaxLabelLen     int
	MaxQNAMELen     int
	MaxLabels       int
	MinEntropyLen   int
	MaxLabelEntropy float64
}

func DefaultDNSTunnelConfig() DNSTunnelConfig {
	return DNSTunnelConfig{
		MaxLabelLen:     DefaultDNSMaxLabelLen,
		MaxQNAMELen:     DefaultDNSMaxQNAMELen,
		MaxLabels:       DefaultDNSMaxLabels,
		MinEntropyLen:   DefaultDNSMinEntropyLen,
		MaxLabelEntropy: DefaultDNSMaxLabelEntropy,
	}
}

func CheckDNSTunnel(rawQName string, cfg DNSTunnelConfig) (string, bool) {
	if cfg.MaxLabelLen <= 0 {
		cfg.MaxLabelLen = DefaultDNSMaxLabelLen
	}
	if cfg.MaxQNAMELen <= 0 {
		cfg.MaxQNAMELen = DefaultDNSMaxQNAMELen
	}
	if cfg.MaxLabels <= 0 {
		cfg.MaxLabels = DefaultDNSMaxLabels
	}
	if cfg.MinEntropyLen <= 0 {
		cfg.MinEntropyLen = DefaultDNSMinEntropyLen
	}
	if cfg.MaxLabelEntropy <= 0 {
		cfg.MaxLabelEntropy = DefaultDNSMaxLabelEntropy
	}

	name := normalizeDomain(rawQName)
	if name == "" {
		return "empty_qname", true
	}
	if len(name) > cfg.MaxQNAMELen {
		return "qname_too_long", true
	}
	labels := strings.Split(name, ".")
	if len(labels) > cfg.MaxLabels {
		return "subdomain_too_deep", true
	}
	for _, label := range labels {
		if label == "" {
			return "empty_label", true
		}
		if len(label) > cfg.MaxLabelLen {
			return "label_too_long", true
		}
	}

	subdomainCount := len(labels)
	if subdomainCount > 2 {
		subdomainCount -= 2
	} else {
		subdomainCount = 0
	}
	for i := range subdomainCount {
		label := labels[i]
		if len(label) >= cfg.MinEntropyLen && shannonEntropy(label) >= cfg.MaxLabelEntropy {
			return "high_entropy_label", true
		}
	}
	return "", false
}

func shannonEntropy(s string) float64 {
	if s == "" {
		return 0
	}
	var freq [256]int
	for i := range len(s) {
		freq[s[i]]++
	}
	n := float64(len(s))
	var ent float64
	for _, count := range &freq {
		if count == 0 {
			continue
		}
		p := float64(count) / n
		ent -= p * math.Log2(p)
	}
	return ent
}

func encodeDNSName(name string) ([]byte, error) {
	norm := normalizeDomain(name)
	if norm == "" {
		return []byte{0}, nil
	}
	if len(norm) > 253 {
		return nil, fmt.Errorf("%w: dns name exceeds 253 bytes", ErrInvalidConfig)
	}
	labels := strings.Split(norm, ".")
	out := make([]byte, 0, len(norm)+2)
	for _, label := range labels {
		if label == "" || len(label) > 63 {
			return nil, fmt.Errorf("%w: invalid dns label %q", ErrInvalidConfig, label)
		}
		out = append(out, byte(len(label)))
		out = append(out, label...)
	}
	out = append(out, 0)
	return out, nil
}

func decodeDNSName(packet []byte, offset int) (name string, nextOffset int, err error) {
	if offset < 0 || offset >= len(packet) {
		return "", 0, fmt.Errorf("%w: dns name offset out of bounds", ErrInvalidConfig)
	}
	var labels []string
	cur := offset
	jumped := false
	totalLen := 0

	for redirects := 0; redirects < maxDNSCompressionRedirects; {
		if cur >= len(packet) {
			return "", 0, fmt.Errorf("%w: truncated dns name", ErrInvalidConfig)
		}
		length := int(packet[cur])
		if length == 0 {
			if !jumped {
				nextOffset = cur + 1
			}
			return strings.Join(labels, "."), nextOffset, nil
		}
		if length&0xC0 == 0xC0 {
			if cur+1 >= len(packet) {
				return "", 0, fmt.Errorf("%w: truncated dns pointer", ErrInvalidConfig)
			}
			ptr := int(binary.BigEndian.Uint16(packet[cur:cur+2]) & 0x3FFF)
			if ptr >= len(packet) {
				return "", 0, fmt.Errorf("%w: dns pointer out of bounds", ErrInvalidConfig)
			}
			if !jumped {
				nextOffset = cur + 2
				jumped = true
			}
			cur = ptr
			redirects++
			continue
		}
		if length&0xC0 != 0 || length > 63 {
			return "", 0, fmt.Errorf("%w: invalid dns label header %d", ErrInvalidConfig, length)
		}
		cur++
		if cur+length > len(packet) {
			return "", 0, fmt.Errorf("%w: truncated dns label", ErrInvalidConfig)
		}
		totalLen += length + 1
		if totalLen > 254 {
			return "", 0, fmt.Errorf("%w: dns name too long", ErrInvalidConfig)
		}
		labels = append(labels, strings.ToLower(string(packet[cur:cur+length])))
		cur += length
	}
	return "", 0, fmt.Errorf("%w: dns compression loop", ErrInvalidConfig)
}

func BuildDNSQuery(id uint16, name string, qtype uint16) ([]byte, error) {
	encName, err := encodeDNSName(name)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, DNSHeaderLen+len(encName)+4)
	binary.BigEndian.PutUint16(buf[0:2], id)
	binary.BigEndian.PutUint16(buf[2:4], dnsFlagRD)
	binary.BigEndian.PutUint16(buf[4:6], 1)
	copy(buf[DNSHeaderLen:], encName)
	off := DNSHeaderLen + len(encName)
	binary.BigEndian.PutUint16(buf[off:off+2], qtype)
	binary.BigEndian.PutUint16(buf[off+2:off+4], DNSClassIN)
	return buf, nil
}

func ParseDNSMessage(packet []byte) (DNSMessage, error) {
	if len(packet) < DNSHeaderLen {
		return DNSMessage{}, fmt.Errorf("%w: dns packet shorter than header", ErrInvalidConfig)
	}
	id := binary.BigEndian.Uint16(packet[0:2])
	flags := binary.BigEndian.Uint16(packet[2:4])
	qdCount := int(binary.BigEndian.Uint16(packet[4:6]))
	anCount := int(binary.BigEndian.Uint16(packet[6:8]))

	msg := DNSMessage{
		ID:         id,
		Flags:      flags,
		IsResponse: (flags & dnsFlagQR) != 0,
		Rcode:      uint8(flags & 0x000F),
	}
	if qdCount == 0 {
		return msg, nil
	}

	off := DNSHeaderLen
	for i := range qdCount {
		name, nextOff, err := decodeDNSName(packet, off)
		if err != nil {
			return DNSMessage{}, err
		}
		if nextOff+4 > len(packet) {
			return DNSMessage{}, fmt.Errorf("%w: truncated dns question", ErrInvalidConfig)
		}
		qtype := binary.BigEndian.Uint16(packet[nextOff : nextOff+2])
		qclass := binary.BigEndian.Uint16(packet[nextOff+2 : nextOff+4])
		if i == 0 {
			msg.QName = name
			msg.QType = qtype
			msg.QClass = qclass
		}
		off = nextOff + 4
	}

	for range anCount {
		_, nextOff, err := decodeDNSName(packet, off)
		if err != nil {
			return msg, err
		}
		if nextOff+10 > len(packet) {
			return msg, fmt.Errorf("%w: truncated dns answer header", ErrInvalidConfig)
		}
		rType := binary.BigEndian.Uint16(packet[nextOff : nextOff+2])
		rdLen := int(binary.BigEndian.Uint16(packet[nextOff+8 : nextOff+10]))
		rdataOff := nextOff + 10
		if rdataOff+rdLen > len(packet) {
			return msg, fmt.Errorf("%w: truncated dns rdata", ErrInvalidConfig)
		}
		switch {
		case rType == DNSTypeA && rdLen == 4:
			var raw [4]byte
			copy(raw[:], packet[rdataOff:rdataOff+4])
			msg.AnswerAddrs = append(msg.AnswerAddrs, netip.AddrFrom4(raw))
		case rType == DNSTypeAAAA && rdLen == 16:
			var raw [16]byte
			copy(raw[:], packet[rdataOff:rdataOff+16])
			msg.AnswerAddrs = append(msg.AnswerAddrs, netip.AddrFrom16(raw))
		}
		off = rdataOff + rdLen
	}
	return msg, nil
}

func BuildDNSResponse(req DNSMessage, rcode uint8, addrs []netip.Addr, ttl uint32) ([]byte, error) {
	if ttl == 0 {
		ttl = DefaultDNSResponseTTL
	}
	encName, err := encodeDNSName(req.QName)
	if err != nil {
		return nil, err
	}

	respFlags := dnsFlagQR | dnsFlagRA | (req.Flags & dnsFlagRD) | uint16(rcode&0x0F)
	out := make([]byte, DNSHeaderLen+len(encName)+4, maxDNSPacketSize)
	binary.BigEndian.PutUint16(out[0:2], req.ID)
	binary.BigEndian.PutUint16(out[2:4], respFlags)
	binary.BigEndian.PutUint16(out[4:6], 1)
	copy(out[DNSHeaderLen:], encName)
	qOff := DNSHeaderLen + len(encName)
	binary.BigEndian.PutUint16(out[qOff:qOff+2], req.QType)
	qClass := req.QClass
	if qClass == 0 {
		qClass = DNSClassIN
	}
	binary.BigEndian.PutUint16(out[qOff+2:qOff+4], qClass)

	var answerCount uint16
	if rcode == DNSRcodeNoError {
		for _, addr := range addrs {
			addr = addr.Unmap()
			var (
				rrType uint16
				rdata  []byte
			)
			switch {
			case req.QType == DNSTypeA && addr.Is4():
				rrType = DNSTypeA
				a4 := addr.As4()
				rdata = a4[:]
			case req.QType == DNSTypeAAAA && addr.Is6() && !addr.Is4In6():
				rrType = DNSTypeAAAA
				a16 := addr.As16()
				rdata = a16[:]
			default:
				continue
			}
			if len(out)+12+len(rdata) > maxDNSPacketSize {
				break
			}
			out = append(out, 0xC0, byte(DNSHeaderLen))
			out = binary.BigEndian.AppendUint16(out, rrType)
			out = binary.BigEndian.AppendUint16(out, DNSClassIN)
			out = binary.BigEndian.AppendUint32(out, ttl)
			out = binary.BigEndian.AppendUint16(out, uint16(len(rdata)))
			out = append(out, rdata...)
			answerCount++
		}
	}
	binary.BigEndian.PutUint16(out[6:8], answerCount)
	return out, nil
}
