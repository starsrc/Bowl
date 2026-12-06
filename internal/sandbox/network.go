package sandbox

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/computestore"
)

type NetworkMode = computestore.NetworkMode

const (
	NetworkModeNone   = computestore.NetworkModeNone
	NetworkModeEgress = computestore.NetworkModeEgress
)

type EgressPolicy = computestore.EgressPolicy

type NetworkAllocateRequest struct {
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	JailerUID          uint32
	JailerGID          uint32
	EgressPolicy       *EgressPolicy
	Secrets            []BoundSecret
	HITLRules          []HITLRule
	MITMEnabled        bool
}

type NetworkAllocation struct {
	SandboxInstanceUID uuid.UUID
	TapName            string
	SlotIPv4           string
	SlotIPv6           string
	GuestMAC           string
	Generation         uint64
	EgressPolicy       *EgressPolicy
	Secrets            []BoundSecret
	HITLRules          []HITLRule
	MITMEnabled        bool
}

type NetworkDenialStats struct {
	LastReason string
	LastTarget string
	LastAt     time.Time
	Counts     map[string]uint64
}

func (s NetworkDenialStats) Clone() *NetworkDenialStats {
	cp := s
	if s.Counts != nil {
		cp.Counts = maps.Clone(s.Counts)
	}
	return &cp
}

type NetworkController interface {
	NetNSPath() string
	Healthy() error
	Allocate(ctx context.Context, req NetworkAllocateRequest) (NetworkAllocation, error)
	BatchRegister(ctx context.Context, allocs []NetworkAllocation) error
	Release(ctx context.Context, alloc NetworkAllocation) error
	GetDenialStats(ctx context.Context, sandboxInstanceUID uuid.UUID) (NetworkDenialStats, error)
	CleanOrphanTAP(ctx context.Context, tapName string) error
}

func effectiveNetworkMode(modes ...NetworkMode) NetworkMode {
	for _, raw := range modes {
		trimmed := NetworkMode(strings.TrimSpace(string(raw)))
		if trimmed != "" {
			return trimmed
		}
	}
	return NetworkModeNone
}

func (m *Manager) ensureEgressHealthy() error {
	if m.opts.Network == nil {
		return ErrNetworkDisabled
	}
	if err := m.opts.Network.Healthy(); err != nil {
		return fmt.Errorf("%w: %w", ErrNetworkUnavailable, err)
	}
	return nil
}

func (m *Manager) validateCreateNetwork(mode NetworkMode, policy *EgressPolicy) (netMode NetworkMode, netPolicy *EgressPolicy, err error) {
	trimmed := NetworkMode(strings.TrimSpace(string(mode)))
	if trimmed == "" {
		trimmed = NetworkModeNone
	}
	if !trimmed.IsValid() {
		return "", nil, fmt.Errorf("%w: %q", ErrInvalidNetworkMode, mode)
	}
	if trimmed == NetworkModeNone {
		if !policy.IsEmpty() {
			return "", nil, fmt.Errorf("%w: egress policy is not allowed when network_mode is none", ErrInvalidRequest)
		}
		return NetworkModeNone, nil, nil
	}
	if err := m.ensureEgressHealthy(); err != nil {
		return "", nil, err
	}
	return NetworkModeEgress, policy.Clone(), nil
}

func (m *Manager) resolveForkNetwork(
	baseMode NetworkMode,
	basePolicy *EgressPolicy,
	reqMode NetworkMode,
	reqPolicy *EgressPolicy,
	sourceLabel string,
) (netMode NetworkMode, netPolicy *EgressPolicy, err error) {
	resolvedBase := effectiveNetworkMode(baseMode)
	trimmedReq := NetworkMode(strings.TrimSpace(string(reqMode)))
	if trimmedReq != "" {
		if !trimmedReq.IsValid() {
			return "", nil, fmt.Errorf("%w: %q", ErrInvalidNetworkMode, reqMode)
		}
		if trimmedReq != resolvedBase {
			return "", nil, fmt.Errorf("%w: %s uses %q, cannot fork as %q", ErrNetworkModeToggleForbidden, sourceLabel, resolvedBase, trimmedReq)
		}
	}
	if resolvedBase == NetworkModeNone {
		if !reqPolicy.IsEmpty() {
			return "", nil, fmt.Errorf("%w: egress policy override is not allowed when network_mode is none", ErrInvalidRequest)
		}
		return NetworkModeNone, nil, nil
	}
	if err := m.ensureEgressHealthy(); err != nil {
		return "", nil, err
	}
	if reqPolicy != nil {
		return NetworkModeEgress, reqPolicy.Clone(), nil
	}
	return NetworkModeEgress, basePolicy.Clone(), nil
}

func (m *Manager) releaseInstanceNetwork(ctx context.Context, inst *activeSandbox) error {
	if inst == nil || inst.networkAlloc == nil || m.opts.Network == nil {
		return nil
	}
	alloc := *inst.networkAlloc
	err := callWithRecover("release network "+inst.sandboxID, func() error {
		return m.opts.Network.Release(ctx, alloc)
	})
	if err == nil {
		inst.networkAlloc = nil
	}
	return err
}
