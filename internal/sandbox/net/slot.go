package net

import (
	"errors"
	"fmt"
	"net/netip"
)

const (
	GuestIP         = "169.254.0.21"
	TapGatewayIP    = "169.254.0.22"
	GuestPrefix     = 30
	GuestCIDR       = "169.254.0.21/30"
	GuestMAC        = "02:FC:00:00:00:05"
	TapHostMAC      = "02:FC:00:00:00:06"
	TapName         = "tap0"
	VpeerName       = "eth0"
	VethPrefix      = "bowl-"
	NetNSPrefix     = "bowl-sb-"
	DefaultHostCIDR = "10.11.0.0/16"
	DefaultVrtCIDR  = "10.12.0.0/16"
	DefaultMaxSlots = 64
)

var ErrNoSlotAvailable = errors.New("net: no slot available")

type Slot struct {
	Idx       int
	NetNSName string
	VethName  string
	VethIP    netip.Addr
	VpeerIP   netip.Addr
	HostIP    netip.Addr
}

type SlotAllocator struct {
	hostBase uint32
	vrtBase  uint32
	free     chan int
}

func NewSlotAllocator(hostCIDR, vrtCIDR netip.Prefix, maxSlots int) (*SlotAllocator, error) {
	if maxSlots <= 0 {
		return nil, fmt.Errorf("net: maxSlots must be positive, got %d", maxSlots)
	}
	if !hostCIDR.IsValid() || !hostCIDR.Addr().Is4() {
		return nil, fmt.Errorf("net: invalid IPv4 host_cidr %q", hostCIDR)
	}
	if !vrtCIDR.IsValid() || !vrtCIDR.Addr().Is4() {
		return nil, fmt.Errorf("net: invalid IPv4 vrt_cidr %q", vrtCIDR)
	}
	hostCap := uint64(1) << (32 - hostCIDR.Bits())
	if hostCap < 2 || hostCap-2 < uint64(maxSlots) {
		return nil, fmt.Errorf("net: host_cidr %s too small for %d slots", hostCIDR, maxSlots)
	}
	vrtCap := uint64(1) << (32 - vrtCIDR.Bits())
	if vrtCap/2 < 2 || vrtCap/2-2 < uint64(maxSlots) {
		return nil, fmt.Errorf("net: vrt_cidr %s too small for %d slots", vrtCIDR, maxSlots)
	}
	if len(fmt.Sprintf("%s%d", VethPrefix, maxSlots)) > 15 {
		return nil, fmt.Errorf("net: veth name exceeds IFNAMSIZ for maxSlots %d", maxSlots)
	}

	free := make(chan int, maxSlots)
	for i := 1; i <= maxSlots; i++ {
		free <- i
	}
	return &SlotAllocator{
		hostBase: ipv4ToUint32(hostCIDR.Masked().Addr()),
		vrtBase:  ipv4ToUint32(vrtCIDR.Masked().Addr()),
		free:     free,
	}, nil
}

func (a *SlotAllocator) Acquire() (Slot, error) {
	select {
	case idx := <-a.free:
		return Slot{
			Idx:       idx,
			NetNSName: fmt.Sprintf("%s%d", NetNSPrefix, idx),
			VethName:  fmt.Sprintf("%s%d", VethPrefix, idx),
			VethIP:    uint32ToIPv4(a.vrtBase + uint32(idx)*2),
			VpeerIP:   uint32ToIPv4(a.vrtBase + uint32(idx)*2 + 1),
			HostIP:    uint32ToIPv4(a.hostBase + uint32(idx)),
		}, nil
	default:
		return Slot{}, ErrNoSlotAvailable
	}
}

func (a *SlotAllocator) Release(idx int) {
	a.free <- idx
}
