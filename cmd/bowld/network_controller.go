package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/bowlvs"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/sandbox"
)

const bowldNetNSRunDir = "/run/netns"

type managedNetworkController interface {
	sandbox.NetworkController
	Close(ctx context.Context) error
}

type egressSupervisor interface {
	ChildPID() int
	BatchUpsertSlots(ctx context.Context, bindings []egress.SlotBinding) error
	DeregisterSlot(ctx context.Context, req egress.DeregisterSlotRequest) error
	GetDenialStats(ctx context.Context, sandboxInstanceUID string) ([]egress.DenialStats, error)
	Close(ctx context.Context) error
}

type bowldNetworkController struct {
	netnsPath        string
	dp               bowlvs.DataPlane
	sup              egressSupervisor
	defaultRateBPS   uint64
	defaultMaxConns  int
	defaultMaxDNSQPS int
	genSeq           atomic.Uint64
	tapSeq           atomic.Uint64
	closed           atomic.Bool
}

var _ managedNetworkController = (*bowldNetworkController)(nil)

func newBowldNetworkControllerWithCallbacks(
	ctx context.Context,
	cfg config.ComputeConfig,
	logger *slog.Logger,
	callbacks *bowldSecurityCallbacks,
) (managedNetworkController, error) {
	netnsName := strings.TrimSpace(cfg.NetworkNetNS())
	if netnsName == "" {
		netnsName = bowlvs.DefaultNetNSName
	}

	dp, err := bowlvs.NewController(ctx, bowlvs.ControllerConfig{
		NetNSName:              netnsName,
		IPv4CIDR:               cfg.NetworkCIDR(),
		IPv6CIDR:               cfg.NetworkIPv6CIDR(),
		SlotCooldown:           cfg.NetworkSlotCooldown(),
		DefaultRateBytesPerSec: cfg.EgressDefaultBPS(),
	})
	if err != nil {
		return nil, fmt.Errorf("init bowlvs controller: %w", err)
	}

	exePath, err := os.Executable()
	if err != nil {
		_ = dp.Close()
		return nil, fmt.Errorf("resolve bowld executable for egress supervisor: %w", err)
	}

	mitmCA, err := egress.NewEphemeralCA()
	if err != nil {
		_ = dp.Close()
		return nil, fmt.Errorf("create ephemeral mitm ca: %w", err)
	}

	supCfg := egress.SupervisorConfig{
		BinaryPath:      exePath,
		Args:            []string{"egress"},
		EgressUID:       cfg.EgressUID(),
		EgressGID:       cfg.EgressGID(),
		PreBoundSockets: dp.PreBoundSockets(),
		CA:              mitmCA,
		Logger:          logger,
	}
	if callbacks != nil {
		supCfg.OnCanaryLeak = callbacks.handleCanaryLeak
		supCfg.OnHITLRequest = callbacks.evaluateHITL
	}

	sup, err := egress.NewSupervisor(supCfg)
	if err != nil {
		_ = dp.Close()
		return nil, fmt.Errorf("create egress supervisor: %w", err)
	}
	if err := sup.Start(ctx); err != nil {
		_ = sup.Close(context.Background())
		_ = dp.Close()
		return nil, fmt.Errorf("start egress supervisor: %w", err)
	}

	return newBowldNetworkControllerWithDeps(
		netnsName,
		dp,
		sup,
		cfg.EgressDefaultBPS(),
		cfg.EgressMaxConnsPerSandbox(),
		cfg.EgressMaxDNSQPSPerSandbox(),
	), nil
}

func newBowldNetworkControllerWithDeps(
	netnsName string,
	dp bowlvs.DataPlane,
	sup egressSupervisor,
	defaultRateBPS uint64,
	defaultMaxConns int,
	defaultMaxDNSQPS int,
) *bowldNetworkController {
	trimmed := strings.TrimSpace(netnsName)
	if trimmed == "" {
		trimmed = bowlvs.DefaultNetNSName
	}
	return &bowldNetworkController{
		netnsPath:        filepath.Join(bowldNetNSRunDir, trimmed),
		dp:               dp,
		sup:              sup,
		defaultRateBPS:   defaultRateBPS,
		defaultMaxConns:  defaultMaxConns,
		defaultMaxDNSQPS: defaultMaxDNSQPS,
	}
}

func (c *bowldNetworkController) NetNSPath() string {
	return c.netnsPath
}

func (c *bowldNetworkController) Healthy() error {
	if c.closed.Load() {
		return errors.New("network controller is closed")
	}
	if c.sup == nil || c.sup.ChildPID() <= 0 {
		return errors.New("bowld egress proxy child is not healthy")
	}
	return nil
}

func (c *bowldNetworkController) tapNameForInstance(uid uuid.UUID) string {
	if uid == uuid.Nil {
		return fmt.Sprintf("btap%010x", c.tapSeq.Add(1))
	}
	return fmt.Sprintf("btap%x", uid[11:16])
}

func (c *bowldNetworkController) toEgressPolicy(p *sandbox.EgressPolicy) egress.Policy {
	out := egress.Policy{
		MaxConns:  c.defaultMaxConns,
		MaxDNSQPS: c.defaultMaxDNSQPS,
	}
	if p == nil {
		return out
	}
	out.DefaultDeny = p.DefaultDeny
	out.AllowedCIDRs = append([]string(nil), p.AllowedCIDRs...)
	out.DeniedCIDRs = append([]string(nil), p.DeniedCIDRs...)
	out.AllowedDomains = append([]string(nil), p.AllowedDomains...)
	out.DeniedDomains = append([]string(nil), p.DeniedDomains...)
	out.AllowedPorts = append([]uint16(nil), p.AllowedPorts...)
	out.DeniedPorts = append([]uint16(nil), p.DeniedPorts...)
	if p.MaxConns > 0 {
		out.MaxConns = p.MaxConns
	}
	if p.MaxDNSQPS > 0 {
		out.MaxDNSQPS = p.MaxDNSQPS
	}
	return out
}

func cloneSandboxSecrets(in []sandbox.BoundSecret) []sandbox.BoundSecret {
	if len(in) == 0 {
		return nil
	}
	out := make([]sandbox.BoundSecret, len(in))
	for i := range in {
		out[i] = sandbox.BoundSecret{
			Name:         in[i].Name,
			Placeholder:  in[i].Placeholder,
			RealValue:    append([]byte(nil), in[i].RealValue...),
			AllowedHosts: append([]string(nil), in[i].AllowedHosts...),
			IsCanary:     in[i].IsCanary,
		}
	}
	return out
}

func cloneSandboxHITLRules(in []sandbox.HITLRule) []sandbox.HITLRule {
	if len(in) == 0 {
		return nil
	}
	out := make([]sandbox.HITLRule, len(in))
	for i := range in {
		out[i] = sandbox.HITLRule{
			DomainPatterns: append([]string(nil), in[i].DomainPatterns...),
			Action:         in[i].Action,
			Timeout:        in[i].Timeout,
		}
	}
	return out
}

func toEgressSecretBindings(in []sandbox.BoundSecret) []egress.SlotSecretBinding {
	if len(in) == 0 {
		return nil
	}
	out := make([]egress.SlotSecretBinding, len(in))
	for i := range in {
		out[i] = egress.SlotSecretBinding{
			Name:         in[i].Name,
			Placeholder:  in[i].Placeholder,
			RealValue:    append([]byte(nil), in[i].RealValue...),
			AllowedHosts: append([]string(nil), in[i].AllowedHosts...),
			IsCanary:     in[i].IsCanary,
		}
	}
	return out
}

func toEgressHITLRules(in []sandbox.HITLRule) []egress.HITLRule {
	if len(in) == 0 {
		return nil
	}
	out := make([]egress.HITLRule, len(in))
	for i := range in {
		out[i] = egress.HITLRule{
			DomainPatterns: append([]string(nil), in[i].DomainPatterns...),
			Action:         egress.HITLAction(in[i].Action),
			Timeout:        in[i].Timeout,
		}
	}
	return out
}

func zeroizeEgressSlotBindings(bindings []egress.SlotBinding) {
	for i := range bindings {
		for j := range bindings[i].Secrets {
			bindings[i].Secrets[j].Zeroize()
		}
	}
}

func (c *bowldNetworkController) Allocate(ctx context.Context, req sandbox.NetworkAllocateRequest) (sandbox.NetworkAllocation, error) {
	if err := c.Healthy(); err != nil {
		return sandbox.NetworkAllocation{}, err
	}
	rateBPS := c.defaultRateBPS
	if req.EgressPolicy != nil && req.EgressPolicy.RateBytesPerSec > 0 {
		rateBPS = req.EgressPolicy.RateBytesPerSec
	}
	tapName := c.tapNameForInstance(req.SandboxInstanceUID)
	tapAlloc, err := c.dp.ProvisionTAP(ctx, bowlvs.ProvisionTAPRequest{
		TapName:         tapName,
		JailerUID:       req.JailerUID,
		JailerGID:       req.JailerGID,
		RateBytesPerSec: rateBPS,
	})
	if err != nil {
		return sandbox.NetworkAllocation{}, err
	}
	return sandbox.NetworkAllocation{
		SandboxInstanceUID: req.SandboxInstanceUID,
		TapName:            tapAlloc.TapName,
		SlotIPv4:           tapAlloc.Slot.NATIPv4.String(),
		SlotIPv6:           tapAlloc.Slot.NATIPv6.String(),
		GuestMAC:           net.HardwareAddr(tapAlloc.Slot.GuestMAC[:]).String(),
		Generation:         c.genSeq.Add(1),
		EgressPolicy:       req.EgressPolicy.Clone(),
		Secrets:            cloneSandboxSecrets(req.Secrets),
		HITLRules:          cloneSandboxHITLRules(req.HITLRules),
		MITMEnabled:        req.MITMEnabled,
	}, nil
}

func (c *bowldNetworkController) BatchRegister(ctx context.Context, allocs []sandbox.NetworkAllocation) error {
	if len(allocs) == 0 {
		return nil
	}
	if err := c.Healthy(); err != nil {
		return err
	}
	bindings := make([]egress.SlotBinding, 0, len(allocs))
	for i := range allocs {
		a := allocs[i]
		bindings = append(bindings, egress.SlotBinding{
			SlotIPv4:           a.SlotIPv4,
			SlotIPv6:           a.SlotIPv6,
			SandboxInstanceUID: a.SandboxInstanceUID.String(),
			Generation:         a.Generation,
			Policy:             c.toEgressPolicy(a.EgressPolicy),
			Secrets:            toEgressSecretBindings(a.Secrets),
			HITLRules:          toEgressHITLRules(a.HITLRules),
			MITMEnabled:        a.MITMEnabled,
		})
	}
	defer zeroizeEgressSlotBindings(bindings)
	return c.sup.BatchUpsertSlots(ctx, bindings)
}

func (c *bowldNetworkController) Release(ctx context.Context, alloc sandbox.NetworkAllocation) error {
	var deregErr error
	if c.sup != nil && (alloc.SlotIPv4 != "" || alloc.SlotIPv6 != "" || alloc.SandboxInstanceUID != uuid.Nil) {
		err := c.sup.DeregisterSlot(ctx, egress.DeregisterSlotRequest{
			SlotIPv4:           alloc.SlotIPv4,
			SlotIPv6:           alloc.SlotIPv6,
			SandboxInstanceUID: alloc.SandboxInstanceUID.String(),
			Generation:         alloc.Generation,
		})
		if err != nil && !errors.Is(err, egress.ErrUnknownSlot) {
			deregErr = err
		}
	}
	var tapErr error
	if c.dp != nil && alloc.TapName != "" {
		tapErr = c.dp.ReleaseTAP(ctx, alloc.TapName, bowlvs.ReleaseOptions{})
	}
	return errors.Join(deregErr, tapErr)
}

func (c *bowldNetworkController) GetDenialStats(ctx context.Context, sandboxInstanceUID uuid.UUID) (sandbox.NetworkDenialStats, error) {
	if err := c.Healthy(); err != nil {
		return sandbox.NetworkDenialStats{}, err
	}
	entries, err := c.sup.GetDenialStats(ctx, sandboxInstanceUID.String())
	if err != nil {
		return sandbox.NetworkDenialStats{}, err
	}
	if len(entries) == 0 {
		return sandbox.NetworkDenialStats{}, nil
	}
	best := entries[0]
	for i := 1; i < len(entries); i++ {
		if entries[i].Generation >= best.Generation {
			best = entries[i]
		}
	}
	var counts map[string]uint64
	if len(best.Counts) > 0 {
		counts = make(map[string]uint64, len(best.Counts))
		for reason, count := range best.Counts {
			counts[string(reason)] = count
		}
	}
	return sandbox.NetworkDenialStats{
		LastReason: string(best.LastReason),
		LastTarget: best.LastTarget,
		LastAt:     best.LastAt,
		Counts:     counts,
	}, nil
}

func (c *bowldNetworkController) CleanOrphanTAP(ctx context.Context, tapName string) error {
	if c.dp == nil || strings.TrimSpace(tapName) == "" {
		return nil
	}
	return c.dp.CleanOrphanTAP(ctx, tapName)
}

func (c *bowldNetworkController) Close(ctx context.Context) error {
	if c.closed.Swap(true) {
		return nil
	}
	var supErr error
	if c.sup != nil {
		supErr = c.sup.Close(ctx)
	}
	var dpErr error
	if c.dp != nil {
		dpErr = c.dp.Close()
	}
	return errors.Join(supErr, dpErr)
}
