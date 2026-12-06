package bowlvs

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"strings"
	"sync"
	"time"
)

const maxLinuxIfNameLen = 15

type ProvisionTAPRequest struct {
	TapName         string
	JailerUID       uint32
	JailerGID       uint32
	RateBytesPerSec uint64
	RestoredSlot    *Slot
}

type TAPAllocation struct {
	TapName     string
	IfIndex     uint32
	Slot        Slot
	GuestIPv4   netip.Addr
	GatewayIPv4 netip.Addr
	GuestIPv6   netip.Addr
	GatewayIPv6 netip.Addr
	GatewayMAC  [6]byte
}

type ReleaseOptions struct {
	Immediate bool
}

type DataPlane interface {
	PreBoundSockets() PreBoundSockets
	ProvisionTAP(ctx context.Context, req ProvisionTAPRequest) (TAPAllocation, error)
	ReleaseTAP(ctx context.Context, tapName string, opts ReleaseOptions) error
	CleanOrphanTAP(ctx context.Context, tapName string) error
	RestoreSlot(slot Slot) error
	UpdateRateLimit(ctx context.Context, tapName string, rateBytesPerSec uint64) error
	Close() error
}

type BackendInitConfig struct {
	NetNSName       string
	DNSListenerIPv4 netip.Addr
	DNSListenerIPv6 netip.Addr
	TCPProxyPort    uint16
	ProxyConfig     ProxyConfig
}

type BackendCreateTAPRequest struct {
	TapName   string
	JailerUID uint32
	JailerGID uint32
	Slot      Slot
	TapConfig TapConfig
}

type Backend interface {
	Init(ctx context.Context, cfg BackendInitConfig) (PreBoundSockets, error)
	CreateTAP(ctx context.Context, req BackendCreateTAPRequest) (uint32, error)
	UpdateTAPRate(ctx context.Context, ifIndex uint32, cfg TapConfig) error
	DestroyTAP(ctx context.Context, tapName string, ifIndex uint32, slot Slot) error
	CleanOrphanTAP(ctx context.Context, tapName string) error
	Close() error
}

type ControllerConfig struct {
	NetNSName              string
	IPv4CIDR               string
	IPv6CIDR               string
	SlotCooldown           time.Duration
	DefaultRateBytesPerSec uint64
	TCPProxyPort           uint16
	Now                    func() time.Time
	Backend                Backend
}

type trackedTAP struct {
	ifIndex uint32
	slot    Slot
	tapCfg  TapConfig
}

type Controller struct {
	mu          sync.Mutex
	cfg         ControllerConfig
	proxyCfg    ProxyConfig
	guestIPv4   netip.Addr
	gatewayIPv4 netip.Addr
	guestIPv6   netip.Addr
	gatewayIPv6 netip.Addr
	ipam        *IPAM
	backend     Backend
	sockets     PreBoundSockets
	taps        map[string]*trackedTAP
	closed      bool
}

var _ DataPlane = (*Controller)(nil)

func validateTapName(name string) error {
	if name == "" || len(name) > maxLinuxIfNameLen {
		return fmt.Errorf("%w: tap name %q must be 1..%d bytes", ErrInvalidConfig, name, maxLinuxIfNameLen)
	}
	if strings.ContainsAny(name, "/ \t\r\n\x00") {
		return fmt.Errorf("%w: tap name %q contains invalid characters", ErrInvalidConfig, name)
	}
	return nil
}

func NewController(ctx context.Context, cfg ControllerConfig) (*Controller, error) {
	netnsName := strings.TrimSpace(cfg.NetNSName)
	if netnsName == "" {
		netnsName = DefaultNetNSName
	}
	if strings.Contains(netnsName, "/") || netnsName == "." || netnsName == ".." {
		return nil, fmt.Errorf("%w: invalid netns name %q", ErrInvalidConfig, netnsName)
	}
	cfg.NetNSName = netnsName

	if cfg.TCPProxyPort == 0 {
		cfg.TCPProxyPort = DefaultTCPProxyPort
	}

	ipam, err := NewIPAM(IPAMConfig{
		IPv4CIDR: cfg.IPv4CIDR,
		IPv6CIDR: cfg.IPv6CIDR,
		Cooldown: cfg.SlotCooldown,
		Now:      cfg.Now,
	})
	if err != nil {
		return nil, err
	}

	proxyCfg := DefaultProxyConfig()
	proxyCfg.DNSListenerIPv4 = ipam.DNSListenerIPv4().As4()
	proxyCfg.DNSListenerIPv6 = ipam.DNSListenerIPv6().As16()
	proxyCfg.TCPProxyPort = cfg.TCPProxyPort

	backend := cfg.Backend
	if backend == nil {
		backend = newPlatformBackend()
	}

	sockets, err := backend.Init(ctx, BackendInitConfig{
		NetNSName:       cfg.NetNSName,
		DNSListenerIPv4: ipam.DNSListenerIPv4(),
		DNSListenerIPv6: ipam.DNSListenerIPv6(),
		TCPProxyPort:    cfg.TCPProxyPort,
		ProxyConfig:     proxyCfg,
	})
	if err != nil {
		_ = backend.Close()
		return nil, err
	}

	return &Controller{
		cfg:         cfg,
		proxyCfg:    proxyCfg,
		guestIPv4:   netip.MustParseAddr(DefaultGuestIPv4),
		gatewayIPv4: netip.MustParseAddr(DefaultGatewayIPv4),
		guestIPv6:   netip.MustParseAddr(DefaultGuestIPv6),
		gatewayIPv6: netip.MustParseAddr(DefaultGatewayIPv6ULA),
		ipam:        ipam,
		backend:     backend,
		sockets:     sockets,
		taps:        make(map[string]*trackedTAP),
	}, nil
}

func (c *Controller) PreBoundSockets() PreBoundSockets {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sockets
}

func (c *Controller) RestoreSlot(slot Slot) error {
	return c.ipam.Restore(slot)
}

func (c *Controller) ProvisionTAP(ctx context.Context, req ProvisionTAPRequest) (TAPAllocation, error) {
	if err := validateTapName(req.TapName); err != nil {
		return TAPAllocation{}, err
	}
	if req.JailerUID == 0 || req.JailerGID == 0 {
		return TAPAllocation{}, fmt.Errorf("%w: jailer uid/gid must be non-zero", ErrInvalidConfig)
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return TAPAllocation{}, ErrWorkerClosed
	}
	if _, dup := c.taps[req.TapName]; dup {
		c.mu.Unlock()
		return TAPAllocation{}, fmt.Errorf("%w: tap %q already provisioned", ErrSlotConflict, req.TapName)
	}
	c.mu.Unlock()

	var (
		slot        Slot
		freshlyHeld bool
		err         error
	)
	if req.RestoredSlot != nil {
		slot = *req.RestoredSlot
		if err = c.ipam.Restore(slot); err != nil && !errors.Is(err, ErrSlotConflict) {
			return TAPAllocation{}, err
		}
		if err == nil {
			freshlyHeld = true
		}
	} else {
		slot, err = c.ipam.Allocate()
		if err != nil {
			return TAPAllocation{}, err
		}
		freshlyHeld = true
	}

	rateBPS := req.RateBytesPerSec
	if rateBPS == 0 {
		rateBPS = c.cfg.DefaultRateBytesPerSec
	}

	tapCfg := TapConfig{
		GuestIPv4:       c.guestIPv4.As4(),
		NATIPv4:         slot.NATIPv4.As4(),
		GuestIPv6:       c.guestIPv6.As16(),
		NATIPv6:         slot.NATIPv6.As16(),
		GuestMAC:        slot.GuestMAC,
		GatewayMAC:      c.proxyCfg.GatewayMAC,
		RateBytesPerSec: rateBPS,
	}

	ifIndex, err := c.backend.CreateTAP(ctx, BackendCreateTAPRequest{
		TapName:   req.TapName,
		JailerUID: req.JailerUID,
		JailerGID: req.JailerGID,
		Slot:      slot,
		TapConfig: tapCfg,
	})
	if err != nil {
		if freshlyHeld {
			c.ipam.ReleaseImmediately(slot)
		}
		return TAPAllocation{}, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = c.backend.DestroyTAP(ctx, req.TapName, ifIndex, slot)
		if freshlyHeld {
			c.ipam.ReleaseImmediately(slot)
		}
		return TAPAllocation{}, ErrWorkerClosed
	}
	c.taps[req.TapName] = &trackedTAP{
		ifIndex: ifIndex,
		slot:    slot,
		tapCfg:  tapCfg,
	}
	c.mu.Unlock()

	return TAPAllocation{
		TapName:     req.TapName,
		IfIndex:     ifIndex,
		Slot:        slot,
		GuestIPv4:   c.guestIPv4,
		GatewayIPv4: c.gatewayIPv4,
		GuestIPv6:   c.guestIPv6,
		GatewayIPv6: c.gatewayIPv6,
		GatewayMAC:  c.proxyCfg.GatewayMAC,
	}, nil
}

func (c *Controller) UpdateRateLimit(ctx context.Context, tapName string, rateBytesPerSec uint64) error {
	if err := validateTapName(tapName); err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrWorkerClosed
	}
	tracked, ok := c.taps[tapName]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("%w: unknown tap %q", ErrInvalidSlot, tapName)
	}
	updatedCfg := tracked.tapCfg
	updatedCfg.RateBytesPerSec = rateBytesPerSec
	c.mu.Unlock()

	if err := c.backend.UpdateTAPRate(ctx, tracked.ifIndex, updatedCfg); err != nil {
		return err
	}

	c.mu.Lock()
	if cur, exists := c.taps[tapName]; exists {
		cur.tapCfg = updatedCfg
		c.taps[tapName] = cur
	}
	c.mu.Unlock()
	return nil
}

func (c *Controller) ReleaseTAP(ctx context.Context, tapName string, opts ReleaseOptions) error {
	if err := validateTapName(tapName); err != nil {
		return err
	}

	c.mu.Lock()
	tracked, ok := c.taps[tapName]
	if ok {
		delete(c.taps, tapName)
	}
	c.mu.Unlock()

	if !ok {
		return c.backend.CleanOrphanTAP(ctx, tapName)
	}

	destroyErr := c.backend.DestroyTAP(ctx, tapName, tracked.ifIndex, tracked.slot)
	if opts.Immediate {
		c.ipam.ReleaseImmediately(tracked.slot)
	} else {
		c.ipam.Release(tracked.slot)
	}
	return destroyErr
}

func (c *Controller) CleanOrphanTAP(ctx context.Context, tapName string) error {
	if err := validateTapName(tapName); err != nil {
		return err
	}
	c.mu.Lock()
	if tracked, ok := c.taps[tapName]; ok {
		delete(c.taps, tapName)
		c.ipam.Release(tracked.slot)
	}
	c.mu.Unlock()
	return c.backend.CleanOrphanTAP(ctx, tapName)
}

func (c *Controller) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	remaining := make(map[string]*trackedTAP, len(c.taps))
	maps.Copy(remaining, c.taps)
	c.taps = make(map[string]*trackedTAP)
	c.mu.Unlock()

	var errs []error
	ctx := context.Background()
	for tapName, tracked := range remaining {
		if err := c.backend.DestroyTAP(ctx, tapName, tracked.ifIndex, tracked.slot); err != nil {
			errs = append(errs, err)
		}
		c.ipam.ReleaseImmediately(tracked.slot)
	}
	if err := c.sockets.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := c.backend.Close(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
