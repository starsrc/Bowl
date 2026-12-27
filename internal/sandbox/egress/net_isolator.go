package egress

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/netip"
	"sync"
)

const (
	DefaultTAPBaseCIDR   = "10.200.0.0/16"
	DefaultTAPNamePrefix = "btap"

	minTAPBasePrefixBits = 8
	maxTAPBasePrefixBits = 30
	sandboxSubnetBits    = 30
	sandboxSubnetSize    = 4
)

type NetworkAllocation struct {
	DeviceName string
	HostIP     string
	GuestIP    string
	SubnetCIDR string
	GuestMAC   string
}

type NetIsolator interface {
	Setup(ctx context.Context, sandboxID string) (NetworkAllocation, error)
	Activate(ctx context.Context, sandboxID string, proxyPort uint16) error
	Teardown(ctx context.Context, sandboxID string) error
	Close() error
}

type TAPIsolatorOptions struct {
	BaseCIDR   string
	NamePrefix string
	OwnerUID   int
	OwnerGID   int
}

type SubnetAllocator struct {
	baseIP   uint32
	maxSlots int

	mu   sync.Mutex
	used map[int]struct{}
	byID map[string]int
}

func NewSubnetAllocator(baseCIDR string) (*SubnetAllocator, error) {
	if baseCIDR == "" {
		baseCIDR = DefaultTAPBaseCIDR
	}
	pfx, err := netip.ParsePrefix(baseCIDR)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid base CIDR %q: %w", ErrInvalidInput, baseCIDR, err)
	}
	if !pfx.Addr().Is4() {
		return nil, fmt.Errorf("%w: TAP base CIDR must be IPv4: %q", ErrInvalidInput, baseCIDR)
	}
	addr := pfx.Masked().Addr()
	bits := pfx.Bits()
	if bits > maxTAPBasePrefixBits || bits < minTAPBasePrefixBits {
		return nil, fmt.Errorf("%w: TAP base CIDR prefix length must be between /%d and /%d: %q", ErrInvalidInput, minTAPBasePrefixBits, maxTAPBasePrefixBits, baseCIDR)
	}
	b := addr.As4()
	base := binary.BigEndian.Uint32(b[:])
	maxSlots := 1 << (sandboxSubnetBits - bits)
	return &SubnetAllocator{
		baseIP:   base,
		maxSlots: maxSlots,
		used:     make(map[int]struct{}),
		byID:     make(map[string]int),
	}, nil
}

func (a *SubnetAllocator) Allocate(sandboxID string) (int, NetworkAllocation, error) {
	if sandboxID == "" {
		return 0, NetworkAllocation{}, fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, exists := a.byID[sandboxID]; exists {
		return 0, NetworkAllocation{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, sandboxID)
	}
	slot := -1
	for i := range a.maxSlots {
		if _, taken := a.used[i]; !taken {
			slot = i
			break
		}
	}
	if slot < 0 {
		return 0, NetworkAllocation{}, fmt.Errorf("%w: no free /30 subnets available", ErrInvalidInput)
	}
	a.used[slot] = struct{}{}
	a.byID[sandboxID] = slot

	netIP := a.baseIP + uint32(slot*sandboxSubnetSize)
	hostIP := uint32ToIPv4(netIP + 1)
	guestIP := uint32ToIPv4(netIP + 2)
	networkAddr := uint32ToIPv4(netIP)
	mac := fmt.Sprintf("02:42:0a:%02x:%02x:%02x", (slot>>16)&0xff, (slot>>8)&0xff, slot&0xff)

	return slot, NetworkAllocation{
		HostIP:     hostIP.String(),
		GuestIP:    guestIP.String(),
		SubnetCIDR: netip.PrefixFrom(networkAddr, sandboxSubnetBits).String(),
		GuestMAC:   mac,
	}, nil
}

func (a *SubnetAllocator) Release(sandboxID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	slot, ok := a.byID[sandboxID]
	if !ok {
		return
	}
	delete(a.byID, sandboxID)
	delete(a.used, slot)
}

func uint32ToIPv4(v uint32) netip.Addr {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return netip.AddrFrom4(b)
}

type LoopbackIsolator struct {
	mu     sync.Mutex
	active map[string]NetworkAllocation
}

func NewLoopbackIsolator() *LoopbackIsolator {
	return &LoopbackIsolator{
		active: make(map[string]NetworkAllocation),
	}
}

func (li *LoopbackIsolator) Setup(ctx context.Context, sandboxID string) (NetworkAllocation, error) {
	if ctx == nil {
		return NetworkAllocation{}, ErrNilContext
	}
	if sandboxID == "" {
		return NetworkAllocation{}, fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	li.mu.Lock()
	defer li.mu.Unlock()
	if _, exists := li.active[sandboxID]; exists {
		return NetworkAllocation{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, sandboxID)
	}
	alloc := NetworkAllocation{
		HostIP:     "127.0.0.1",
		GuestIP:    "127.0.0.1",
		SubnetCIDR: "127.0.0.1/32",
	}
	li.active[sandboxID] = alloc
	return alloc, nil
}

func (li *LoopbackIsolator) Activate(ctx context.Context, sandboxID string, proxyPort uint16) error {
	if ctx == nil {
		return ErrNilContext
	}
	if sandboxID == "" {
		return fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	if proxyPort == 0 {
		return fmt.Errorf("%w: proxy port must not be zero", ErrInvalidInput)
	}
	li.mu.Lock()
	defer li.mu.Unlock()
	if _, exists := li.active[sandboxID]; !exists {
		return fmt.Errorf("%w: %s", ErrNotAttached, sandboxID)
	}
	return nil
}

func (li *LoopbackIsolator) Teardown(ctx context.Context, sandboxID string) error {
	if ctx == nil {
		return ErrNilContext
	}
	li.mu.Lock()
	defer li.mu.Unlock()
	delete(li.active, sandboxID)
	return nil
}

func (li *LoopbackIsolator) Close() error {
	li.mu.Lock()
	defer li.mu.Unlock()
	clear(li.active)
	return nil
}
