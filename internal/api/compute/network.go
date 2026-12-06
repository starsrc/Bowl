package compute

import (
	"fmt"
	"maps"

	"google.golang.org/protobuf/types/known/timestamppb"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/sandbox"
)

const maxProtoEgressPort = 65535

func fromProtoNetworkMode(mode computev1.NetworkMode) (sandbox.NetworkMode, error) {
	switch mode {
	case computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED:
		return "", nil
	case computev1.NetworkMode_NETWORK_MODE_NONE:
		return sandbox.NetworkModeNone, nil
	case computev1.NetworkMode_NETWORK_MODE_EGRESS:
		return sandbox.NetworkModeEgress, nil
	default:
		return "", fmt.Errorf("%w: unsupported network_mode %v", sandbox.ErrInvalidNetworkMode, mode)
	}
}

func toProtoNetworkMode(mode sandbox.NetworkMode) computev1.NetworkMode {
	switch mode {
	case sandbox.NetworkModeEgress:
		return computev1.NetworkMode_NETWORK_MODE_EGRESS
	case sandbox.NetworkModeNone, "":
		return computev1.NetworkMode_NETWORK_MODE_NONE
	default:
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED
	}
}

func fromProtoPorts(label string, ports []uint32) ([]uint16, error) {
	if len(ports) == 0 {
		return nil, nil
	}
	out := make([]uint16, 0, len(ports))
	for _, p := range ports {
		if p == 0 || p > maxProtoEgressPort {
			return nil, fmt.Errorf("%w: %s port %d must be in [1, %d]", sandbox.ErrInvalidRequest, label, p, maxProtoEgressPort)
		}
		out = append(out, uint16(p))
	}
	return out, nil
}

func toProtoPorts(ports []uint16) []uint32 {
	if len(ports) == 0 {
		return nil
	}
	out := make([]uint32, 0, len(ports))
	for _, p := range ports {
		out = append(out, uint32(p))
	}
	return out
}

func fromProtoEgressPolicy(pb *computev1.EgressPolicy) (*sandbox.EgressPolicy, error) {
	if pb == nil {
		return nil, nil
	}
	allowPorts, err := fromProtoPorts("allow_ports", pb.GetAllowPorts())
	if err != nil {
		return nil, err
	}
	denyPorts, err := fromProtoPorts("deny_ports", pb.GetDenyPorts())
	if err != nil {
		return nil, err
	}
	return &sandbox.EgressPolicy{
		DefaultDeny:     pb.GetDefaultDeny(),
		AllowedCIDRs:    append([]string(nil), pb.GetAllowCidrs()...),
		DeniedCIDRs:     append([]string(nil), pb.GetDenyCidrs()...),
		AllowedDomains:  append([]string(nil), pb.GetAllowDomains()...),
		DeniedDomains:   append([]string(nil), pb.GetDenyDomains()...),
		AllowedPorts:    allowPorts,
		DeniedPorts:     denyPorts,
		RateBytesPerSec: pb.GetRateBytesPerSec(),
		MaxConns:        int(pb.GetMaxConns()),
		MaxDNSQPS:       int(pb.GetMaxDnsQps()),
	}, nil
}

func toProtoEgressPolicy(p *sandbox.EgressPolicy) *computev1.EgressPolicy {
	if p == nil || p.IsEmpty() {
		return nil
	}
	return &computev1.EgressPolicy{
		DefaultDeny:     p.DefaultDeny,
		AllowCidrs:      append([]string(nil), p.AllowedCIDRs...),
		DenyCidrs:       append([]string(nil), p.DeniedCIDRs...),
		AllowDomains:    append([]string(nil), p.AllowedDomains...),
		DenyDomains:     append([]string(nil), p.DeniedDomains...),
		AllowPorts:      toProtoPorts(p.AllowedPorts),
		DenyPorts:       toProtoPorts(p.DeniedPorts),
		RateBytesPerSec: p.RateBytesPerSec,
		MaxConns:        uint32(max(p.MaxConns, 0)),
		MaxDnsQps:       uint32(max(p.MaxDNSQPS, 0)),
	}
}

func toProtoNetworkDenials(d *sandbox.NetworkDenialStats) *computev1.NetworkDenialStats {
	if d == nil || (d.LastReason == "" && d.LastTarget == "" && len(d.Counts) == 0) {
		return nil
	}
	pb := &computev1.NetworkDenialStats{
		LastReason: SanitizeText(d.LastReason, nil, nil),
		LastTarget: SanitizeText(d.LastTarget, nil, nil),
	}
	if !d.LastAt.IsZero() {
		pb.LastAt = timestamppb.New(d.LastAt.UTC())
	}
	if len(d.Counts) > 0 {
		pb.Counts = maps.Clone(d.Counts)
	}
	return pb
}

func toProtoNetworkStatus(info sandbox.Info) *computev1.NetworkStatus {
	return &computev1.NetworkStatus{
		Mode:     toProtoNetworkMode(info.NetworkMode),
		SlotIpv4: info.SlotIPv4,
		SlotIpv6: info.SlotIPv6,
		TapName:  info.TapName,
		Policy:   toProtoEgressPolicy(info.EgressPolicy),
		Denials:  toProtoNetworkDenials(info.NetworkDenials),
	}
}
