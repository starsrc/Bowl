package egress

import (
	"errors"
	"net/netip"
	"time"
)

const (
	ProtocolVersion = 1

	DefaultMaxConnsPerSandbox  = 256
	DefaultMaxDNSQPSPerSandbox = 50
	DefaultMaxTrackedStats     = 4096
	DefaultMaxDNSCachePerSlot  = 256
	DefaultIPCMaxFrameBytes    = 4 << 20

	ChildFDTCPv4    = 3
	ChildFDTCPv6    = 4
	ChildFDUDPv4DNS = 5
	ChildFDUDPv6DNS = 6
	ChildFDIPC      = 7
	ChildFDEvent    = 8
)

type DenialReason string

const (
	DenialSSRF          DenialReason = "ssrf"
	DenialBowlDNSTunnel DenialReason = "bowldns_tunnel"
	DenialStratumMining DenialReason = "stratum_mining"
	DenialPolicyDenied  DenialReason = "policy_denied"
	DenialUnknownSlot   DenialReason = "unknown_slot"
	DenialRateLimited   DenialReason = "rate_limited"
	DenialCanaryLeak    DenialReason = "canary_leak"
	DenialHITLDenied    DenialReason = "hitl_denied"
	DenialHITLTimeout   DenialReason = "hitl_timeout"
)

var (
	ErrUnsupportedPlatform        = errors.New("egress: unsupported platform")
	ErrInvalidConfig              = errors.New("egress: invalid configuration")
	ErrUnknownSlot                = errors.New("egress: unknown slot")
	ErrStaleGeneration            = errors.New("egress: stale slot generation")
	ErrRateLimited                = errors.New("egress: rate limited")
	ErrPolicyDenied               = errors.New("egress: policy denied")
	ErrSSRFBlocked                = errors.New("egress: ssrf destination blocked")
	ErrStratumMining              = errors.New("egress: stratum mining protocol detected")
	ErrDNSTunnel                  = errors.New("egress: dns tunneling detected")
	ErrIPCClosed                  = errors.New("egress: ipc channel closed")
	ErrSupervisorClosed           = errors.New("egress: supervisor closed")
	ErrSandboxVerifyFailed        = errors.New("egress: child sandbox self-verification failed")
	ErrCanaryLeak                 = errors.New("egress: canary or unauthorized secret egress blocked")
	ErrHITLDenied                 = errors.New("egress: hitl approval denied")
	ErrHITLTimeout                = errors.New("egress: hitl approval timed out")
	ErrMITMRequired               = errors.New("egress: tls mitm required for bound secrets")
	ErrSNIHostMismatch            = errors.New("egress: tls sni does not match http host")
	ErrResponseTooLarge           = errors.New("egress: response body exceeds scrub limit")
	ErrUnsupportedContentEncoding = errors.New("egress: unsupported response content encoding for secret scrubbing")
)

type Policy struct {
	DefaultDeny    bool     `json:"default_deny,omitempty"`
	AllowedCIDRs   []string `json:"allowed_cidrs,omitempty"`
	DeniedCIDRs    []string `json:"denied_cidrs,omitempty"`
	AllowedDomains []string `json:"allowed_domains,omitempty"`
	DeniedDomains  []string `json:"denied_domains,omitempty"`
	AllowedPorts   []uint16 `json:"allowed_ports,omitempty"`
	DeniedPorts    []uint16 `json:"denied_ports,omitempty"`
	MaxConns       int      `json:"max_conns,omitempty"`
	MaxDNSQPS      int      `json:"max_dns_qps,omitempty"`
}

type HITLAction string

const (
	HITLActionDeny HITLAction = "deny"
	HITLActionWait HITLAction = "wait"
)

type HITLRule struct {
	DomainPatterns []string      `json:"domain_patterns,omitempty"`
	Action         HITLAction    `json:"action,omitempty"`
	Timeout        time.Duration `json:"timeout,omitempty"`
}

type SlotSecretBinding struct {
	Name         string   `json:"name"`
	Placeholder  string   `json:"placeholder"`
	RealValue    []byte   `json:"real_value,omitempty"`
	AllowedHosts []string `json:"allowed_hosts,omitempty"`
	IsCanary     bool     `json:"is_canary,omitempty"`
}

func (s *SlotSecretBinding) Zeroize() {
	if s == nil {
		return
	}
	clear(s.RealValue)
	s.RealValue = nil
}

type SlotBinding struct {
	SlotIPv4           string              `json:"slot_ipv4,omitempty"`
	SlotIPv6           string              `json:"slot_ipv6,omitempty"`
	SandboxInstanceUID string              `json:"sandbox_instance_uid"`
	Generation         uint64              `json:"generation"`
	Policy             Policy              `json:"policy"`
	Secrets            []SlotSecretBinding `json:"secrets,omitempty"`
	HITLRules          []HITLRule          `json:"hitl_rules,omitempty"`
	MITMEnabled        bool                `json:"mitm_enabled,omitempty"`
}

type DeregisterSlotRequest struct {
	SlotIPv4           string `json:"slot_ipv4,omitempty"`
	SlotIPv6           string `json:"slot_ipv6,omitempty"`
	SandboxInstanceUID string `json:"sandbox_instance_uid,omitempty"`
	Generation         uint64 `json:"generation"`
}

type DenialStats struct {
	SandboxInstanceUID string                  `json:"sandbox_instance_uid"`
	Generation         uint64                  `json:"generation"`
	LastReason         DenialReason            `json:"last_reason,omitempty"`
	LastTarget         string                  `json:"last_target,omitempty"`
	LastAt             time.Time               `json:"last_at,omitzero"`
	Counts             map[DenialReason]uint64 `json:"counts"`
}

type SlotSnapshot struct {
	SlotIP             netip.Addr
	SandboxInstanceUID string
	Generation         uint64
	Policy             Policy
	Compiled           *CompiledPolicy
	Secrets            []SlotSecretBinding
	HITLRules          []HITLRule
	MITMEnabled        bool
}
