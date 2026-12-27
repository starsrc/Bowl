package ingress

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
)

const maxDNSLabelLen = 63

var ErrInvalidHost = errors.New("ingress: invalid host")

type ParsedTarget struct {
	Port           uint16
	SandboxID      string
	NormalizedHost string
}

type SubdomainParser struct {
	suffix string
}

func NewSubdomainParser(sandboxDomain string) (*SubdomainParser, error) {
	domain, err := normalizeSandboxDomain(sandboxDomain)
	if err != nil {
		return nil, err
	}
	return &SubdomainParser{
		suffix: "." + domain,
	}, nil
}

func (p *SubdomainParser) Parse(rawHost string) (ParsedTarget, error) {
	if p == nil || p.suffix == "" {
		return ParsedTarget{}, ErrInvalidHost
	}
	norm := NormalizeHost(rawHost)
	if norm == "" {
		return ParsedTarget{}, ErrInvalidHost
	}
	label, ok := strings.CutSuffix(norm, p.suffix)
	if !ok || len(label) == 0 || len(label) > maxDNSLabelLen {
		return ParsedTarget{}, ErrInvalidHost
	}
	portStr, sandboxID, ok := strings.Cut(label, "-")
	if !ok || !isValidPortString(portStr) || !isValidDNSLabel(sandboxID) {
		return ParsedTarget{}, ErrInvalidHost
	}
	portNum, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || portNum == 0 {
		return ParsedTarget{}, ErrInvalidHost
	}
	port := uint16(portNum)
	if isReservedPort(port) {
		return ParsedTarget{}, ErrForbiddenPort
	}
	return ParsedTarget{
		Port:           port,
		SandboxID:      sandboxID,
		NormalizedHost: norm,
	}, nil
}

func NormalizeHost(raw string) string {
	h := strings.TrimSpace(raw)
	if h == "" {
		return ""
	}
	if strings.ContainsAny(h, " \t\r\n/\\@?#") {
		return ""
	}
	if host, port, err := net.SplitHostPort(h); err == nil {
		if port == "" {
			return ""
		}
		for i := 0; i < len(port); i++ {
			if port[i] < '0' || port[i] > '9' {
				return ""
			}
		}
		h = host
	} else if strings.Contains(h, ":") {
		if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
			h = h[1 : len(h)-1]
		} else {
			return ""
		}
	}
	h = strings.ToLower(h)
	h = strings.TrimSuffix(h, ".")
	if h == "" || strings.HasPrefix(h, ".") || strings.Contains(h, "..") {
		return ""
	}
	return h
}

func normalizeSandboxDomain(raw string) (string, error) {
	d := strings.TrimSpace(raw)
	if d == "" || strings.ContainsAny(d, " \t\r\n/\\:@?*") {
		return "", fmt.Errorf("%w: invalid sandbox domain %q", ErrInvalidInput, raw)
	}
	d = strings.ToLower(strings.TrimSuffix(d, "."))
	if d == "" || strings.HasPrefix(d, ".") || strings.Contains(d, "..") {
		return "", fmt.Errorf("%w: invalid sandbox domain %q", ErrInvalidInput, raw)
	}
	for label := range strings.SplitSeq(d, ".") {
		if !isValidDNSLabel(label) {
			return "", fmt.Errorf("%w: invalid sandbox domain label %q", ErrInvalidInput, label)
		}
	}
	return d, nil
}

func isValidSandboxID(id string) bool {
	return isValidDNSLabel(id)
}

func isValidPortString(s string) bool {
	if len(s) == 0 || len(s) > 5 || s[0] < '1' || s[0] > '9' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isValidDNSLabel(s string) bool {
	if len(s) == 0 || len(s) > maxDNSLabelLen {
		return false
	}
	if !isDNSAlphaNum(s[0]) || !isDNSAlphaNum(s[len(s)-1]) {
		return false
	}
	for i := 1; i < len(s)-1; i++ {
		if !isDNSAlphaNum(s[i]) && s[i] != '-' {
			return false
		}
	}
	return true
}

func isDNSAlphaNum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}
