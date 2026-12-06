package preview

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"golang.org/x/net/publicsuffix"
)

func ValidatePreviewDomain(previewDomain, controlPlaneDomain string) error {
	trimmed := strings.TrimSpace(previewDomain)
	if trimmed == "" {
		return fmt.Errorf("%w: preview domain must not be empty", ErrInvalidDomain)
	}
	if strings.Contains(trimmed, "\x00") {
		return fmt.Errorf("%w: preview domain %q must not contain NUL bytes", ErrInvalidDomain, previewDomain)
	}
	domain := strings.ToLower(trimmed)
	if _, err := netip.ParseAddr(strings.Trim(domain, "[]")); err == nil {
		return fmt.Errorf("%w: preview domain %q must not be an IP address", ErrInvalidDomain, previewDomain)
	}
	if domain == "localhost" || strings.HasSuffix(domain, ".localhost") {
		return fmt.Errorf("%w: preview domain %q must not be localhost", ErrInvalidDomain, previewDomain)
	}
	if !isValidDNSName(domain) {
		return fmt.Errorf("%w: preview domain %q must be a valid DNS domain name", ErrInvalidDomain, previewDomain)
	}

	previewETLD1, err := publicsuffix.EffectiveTLDPlusOne(domain)
	if err != nil || previewETLD1 == "" {
		return fmt.Errorf("%w: preview domain %q must be a registrable public-suffix domain", ErrInvalidDomain, previewDomain)
	}
	suffix, icann := publicsuffix.PublicSuffix(domain)
	if !icann && !strings.Contains(suffix, ".") {
		return fmt.Errorf("%w: preview domain %q must use a recognized public suffix", ErrInvalidDomain, previewDomain)
	}

	cpHost := normalizeHostCandidate(controlPlaneDomain)
	if cpHost != "" {
		if _, err := netip.ParseAddr(strings.Trim(cpHost, "[]")); err != nil && cpHost != "localhost" && !strings.HasSuffix(cpHost, ".localhost") {
			cpETLD1, cpErr := publicsuffix.EffectiveTLDPlusOne(cpHost)
			if cpErr == nil && strings.EqualFold(previewETLD1, cpETLD1) {
				return fmt.Errorf(
					"%w: preview domain %q shares registrable domain %q with control plane domain %q",
					ErrInvalidDomain,
					previewDomain,
					previewETLD1,
					controlPlaneDomain,
				)
			}
		}
	}

	return nil
}

func ParsePreviewHost(host, previewDomain string) (port uint16, sandboxID string, ok bool) {
	trimmedHost := strings.TrimSpace(host)
	domain := strings.ToLower(strings.TrimSpace(previewDomain))
	if trimmedHost == "" || domain == "" {
		return 0, "", false
	}

	hostname := trimmedHost
	if strings.Contains(trimmedHost, ":") {
		h, portStr, err := net.SplitHostPort(trimmedHost)
		if err != nil {
			return 0, "", false
		}
		if _, portOK := parsePort(portStr); !portOK {
			return 0, "", false
		}
		hostname = h
	}

	hostname = strings.ToLower(hostname)
	suffix := "." + domain
	if !strings.HasSuffix(hostname, suffix) {
		return 0, "", false
	}
	label := strings.TrimSuffix(hostname, suffix)
	if label == "" || len(label) > 63 || strings.Contains(label, ".") {
		return 0, "", false
	}

	portStr, parsedSandboxID, hasDash := strings.Cut(label, "-")
	if !hasDash {
		return 0, "", false
	}
	parsedPort, portOK := parsePort(portStr)
	if !portOK {
		return 0, "", false
	}
	if !isValidDNSLabel(parsedSandboxID) {
		return 0, "", false
	}
	return parsedPort, parsedSandboxID, true
}

func normalizeHostCandidate(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, "://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return ""
		}
		return strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	}
	candidate := trimmed
	if strings.Contains(candidate, ":") {
		if h, _, err := net.SplitHostPort(candidate); err == nil {
			candidate = h
		}
	}
	return strings.ToLower(strings.TrimSuffix(strings.Trim(candidate, "[]"), "."))
}

func parsePort(raw string) (uint16, bool) {
	if raw == "" || raw[0] == '0' {
		return 0, false
	}
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}
	v, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || v == 0 || v > 65535 {
		return 0, false
	}
	return uint16(v), true
}

func isValidDNSName(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	if strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") {
		return false
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if !isValidDNSLabel(label) {
			return false
		}
	}
	return true
}

func isValidDNSLabel(label string) bool {
	if label == "" || len(label) > 63 {
		return false
	}
	if label[0] == '-' || label[len(label)-1] == '-' {
		return false
	}
	for i := range len(label) {
		ch := label[i]
		isLowerAlpha := ch >= 'a' && ch <= 'z'
		isDigit := ch >= '0' && ch <= '9'
		if !isLowerAlpha && !isDigit && ch != '-' {
			return false
		}
	}
	return true
}
