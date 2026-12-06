package bowlvs

import (
	"encoding/binary"
	"fmt"
	"net/netip"
	"sync"
	"time"
)

type Slot struct {
	Index    uint32
	NATIPv4  netip.Addr
	NATIPv6  netip.Addr
	GuestMAC [6]byte
}

type IPAMConfig struct {
	IPv4CIDR string
	IPv6CIDR string
	Cooldown time.Duration
	Now      func() time.Time
}

type cooldownEntry struct {
	index   uint32
	readyAt time.Time
}

type IPAM struct {
	mu           sync.Mutex
	v4Base       uint32
	v6BaseHi     uint64
	v6BaseLo     uint64
	maxIndex     uint32
	nextFresh    uint32
	cooldown     time.Duration
	nowFn        func() time.Time
	active       map[uint32]struct{}
	cooldownSet  map[uint32]struct{}
	cooldownFIFO []cooldownEntry
	readyQueue   []uint32
}

func NewIPAM(cfg IPAMConfig) (*IPAM, error) {
	v4Prefix, err := netip.ParsePrefix(cfg.IPv4CIDR)
	if err != nil || !v4Prefix.Addr().Is4() || v4Prefix.Bits() > 30 {
		return nil, fmt.Errorf("%w: invalid ipv4 cidr %q", ErrInvalidConfig, cfg.IPv4CIDR)
	}
	v6Prefix, err := netip.ParsePrefix(cfg.IPv6CIDR)
	if err != nil || !v6Prefix.Addr().Is6() || v6Prefix.Addr().Is4In6() || v6Prefix.Bits() > 126 {
		return nil, fmt.Errorf("%w: invalid ipv6 cidr %q", ErrInvalidConfig, cfg.IPv6CIDR)
	}
	if cfg.Cooldown < 0 {
		return nil, fmt.Errorf("%w: negative cooldown %s", ErrInvalidConfig, cfg.Cooldown)
	}

	v4Masked := v4Prefix.Masked().Addr().As4()
	v4Base := binary.BigEndian.Uint32(v4Masked[:])
	hostBits := 32 - v4Prefix.Bits()
	totalAddrs := uint64(1) << hostBits
	if totalAddrs < 4 {
		return nil, fmt.Errorf("%w: ipv4 cidr %q too small", ErrInvalidConfig, cfg.IPv4CIDR)
	}
	maxIndex := uint32(totalAddrs - 2)

	v6Masked := v6Prefix.Masked().Addr().As16()
	v6BaseHi := binary.BigEndian.Uint64(v6Masked[0:8])
	v6BaseLo := binary.BigEndian.Uint64(v6Masked[8:16])

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &IPAM{
		v4Base:      v4Base,
		v6BaseHi:    v6BaseHi,
		v6BaseLo:    v6BaseLo,
		maxIndex:    maxIndex,
		nextFresh:   2,
		cooldown:    cfg.Cooldown,
		nowFn:       nowFn,
		active:      make(map[uint32]struct{}),
		cooldownSet: make(map[uint32]struct{}),
	}, nil
}

func (a *IPAM) DNSListenerIPv4() netip.Addr {
	return a.addr4(1)
}

func (a *IPAM) DNSListenerIPv6() netip.Addr {
	return a.addr6(1)
}

func (a *IPAM) Capacity() int {
	if a.maxIndex < 2 {
		return 0
	}
	return int(a.maxIndex - 1)
}

func (a *IPAM) SlotForIndex(index uint32) (Slot, error) {
	if index < 2 || index > a.maxIndex {
		return Slot{}, ErrInvalidSlot
	}
	return a.makeSlot(index), nil
}

func (a *IPAM) Allocate() (Slot, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	now := a.nowFn()
	a.drainExpiredLocked(now)

	for a.nextFresh <= a.maxIndex {
		idx := a.nextFresh
		a.nextFresh++
		if _, busy := a.active[idx]; busy {
			continue
		}
		if _, cooling := a.cooldownSet[idx]; cooling {
			continue
		}
		a.active[idx] = struct{}{}
		return a.makeSlot(idx), nil
	}

	if len(a.readyQueue) > 0 {
		idx := a.readyQueue[0]
		a.readyQueue = a.readyQueue[1:]
		a.active[idx] = struct{}{}
		return a.makeSlot(idx), nil
	}

	return Slot{}, ErrIPAMExhausted
}

func (a *IPAM) Release(slot Slot) {
	a.mu.Lock()
	defer a.mu.Unlock()

	idx := slot.Index
	if idx < 2 || idx > a.maxIndex {
		return
	}
	if _, ok := a.active[idx]; !ok {
		return
	}
	delete(a.active, idx)

	if a.cooldown == 0 {
		a.readyQueue = append(a.readyQueue, idx)
		return
	}

	a.cooldownSet[idx] = struct{}{}
	a.cooldownFIFO = append(a.cooldownFIFO, cooldownEntry{
		index:   idx,
		readyAt: a.nowFn().Add(a.cooldown),
	})
}

func (a *IPAM) ReleaseImmediately(slot Slot) {
	a.mu.Lock()
	defer a.mu.Unlock()

	idx := slot.Index
	if idx < 2 || idx > a.maxIndex {
		return
	}
	if _, ok := a.active[idx]; ok {
		delete(a.active, idx)
		a.readyQueue = append(a.readyQueue, idx)
		return
	}
	if _, cooling := a.cooldownSet[idx]; cooling {
		delete(a.cooldownSet, idx)
		filtered := a.cooldownFIFO[:0]
		for _, entry := range a.cooldownFIFO {
			if entry.index != idx {
				filtered = append(filtered, entry)
			}
		}
		a.cooldownFIFO = filtered
		a.readyQueue = append(a.readyQueue, idx)
	}
}

func (a *IPAM) Restore(slot Slot) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	idx := slot.Index
	if idx < 2 || idx > a.maxIndex {
		return ErrInvalidSlot
	}
	expected := a.makeSlot(idx)
	if slot.NATIPv4.IsValid() && slot.NATIPv4 != expected.NATIPv4 {
		return ErrInvalidSlot
	}
	if slot.NATIPv6.IsValid() && slot.NATIPv6 != expected.NATIPv6 {
		return ErrInvalidSlot
	}
	if _, busy := a.active[idx]; busy {
		return ErrSlotConflict
	}
	if _, cooling := a.cooldownSet[idx]; cooling {
		delete(a.cooldownSet, idx)
		filtered := a.cooldownFIFO[:0]
		for _, entry := range a.cooldownFIFO {
			if entry.index != idx {
				filtered = append(filtered, entry)
			}
		}
		a.cooldownFIFO = filtered
	}
	filteredReady := a.readyQueue[:0]
	for _, rIdx := range a.readyQueue {
		if rIdx != idx {
			filteredReady = append(filteredReady, rIdx)
		}
	}
	a.readyQueue = filteredReady
	a.active[idx] = struct{}{}
	return nil
}

func (a *IPAM) drainExpiredLocked(now time.Time) {
	consumed := 0
	for consumed < len(a.cooldownFIFO) {
		entry := a.cooldownFIFO[consumed]
		if now.Before(entry.readyAt) {
			break
		}
		delete(a.cooldownSet, entry.index)
		a.readyQueue = append(a.readyQueue, entry.index)
		consumed++
	}
	if consumed > 0 {
		remaining := copy(a.cooldownFIFO, a.cooldownFIFO[consumed:])
		a.cooldownFIFO = a.cooldownFIFO[:remaining]
	}
}

func (a *IPAM) makeSlot(index uint32) Slot {
	var mac [6]byte
	mac[0] = 0x02
	mac[1] = 0xb0
	binary.BigEndian.PutUint32(mac[2:6], index)
	return Slot{
		Index:    index,
		NATIPv4:  a.addr4(index),
		NATIPv6:  a.addr6(index),
		GuestMAC: mac,
	}
}

func (a *IPAM) addr4(offset uint32) netip.Addr {
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], a.v4Base+offset)
	return netip.AddrFrom4(raw)
}

func (a *IPAM) addr6(offset uint32) netip.Addr {
	var raw [16]byte
	binary.BigEndian.PutUint64(raw[0:8], a.v6BaseHi)
	binary.BigEndian.PutUint64(raw[8:16], a.v6BaseLo+uint64(offset))
	return netip.AddrFrom16(raw)
}
