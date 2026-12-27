//go:build linux

package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"github.com/starsrc/bowl/internal/sandbox/egress/bpf"
	"golang.org/x/sys/unix"
)

const maxTAPPrefixLen = 8

type guardAttachment struct {
	tcxLink     link.Link
	usingClsact bool
}

type tapEntry struct {
	alloc   NetworkAllocation
	ifindex int
	rule    bpf.TAPRule
	guard   guardAttachment
}

type tapIsolator struct {
	prefix    string
	ownerUID  int
	ownerGID  int
	allocator *SubnetAllocator
	rulesMap  *ebpf.Map
	prog      *ebpf.Program

	mu        sync.Mutex
	closed    bool
	entries   map[string]tapEntry
	settingUp map[string]struct{}
	inflight  sync.WaitGroup
}

func NewTAPIsolator(opts TAPIsolatorOptions) (NetIsolator, error) {
	prefix := opts.NamePrefix
	if prefix == "" {
		prefix = DefaultTAPNamePrefix
	}
	if len(prefix) > maxTAPPrefixLen {
		return nil, fmt.Errorf("%w: TAP name prefix %q exceeds %d characters", ErrInvalidInput, prefix, maxTAPPrefixLen)
	}
	if opts.OwnerUID < 0 || opts.OwnerGID < 0 {
		return nil, fmt.Errorf("%w: TAP owner UID/GID must be >= 0", ErrInvalidInput)
	}
	alloc, err := NewSubnetAllocator(opts.BaseCIDR)
	if err != nil {
		return nil, err
	}

	sweepStaleTAPInterfaces(prefix)

	rulesMap, err := ebpf.NewMap(bpf.RulesMapSpec())
	if err != nil {
		return nil, fmt.Errorf("egress: create eBPF rules map: %w", err)
	}
	prog, err := ebpf.NewProgram(bpf.NewTAPGuardProgramSpec(rulesMap.FD()))
	if err != nil {
		_ = rulesMap.Close()
		return nil, fmt.Errorf("egress: load eBPF tap guard program: %w", err)
	}

	return &tapIsolator{
		prefix:    prefix,
		ownerUID:  opts.OwnerUID,
		ownerGID:  opts.OwnerGID,
		allocator: alloc,
		rulesMap:  rulesMap,
		prog:      prog,
		entries:   make(map[string]tapEntry),
		settingUp: make(map[string]struct{}),
	}, nil
}

func (t *tapIsolator) Setup(ctx context.Context, sandboxID string) (NetworkAllocation, error) {
	if ctx == nil {
		return NetworkAllocation{}, ErrNilContext
	}
	if sandboxID == "" {
		return NetworkAllocation{}, fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return NetworkAllocation{}, ErrClosed
	}
	if _, exists := t.entries[sandboxID]; exists {
		t.mu.Unlock()
		return NetworkAllocation{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, sandboxID)
	}
	if _, pending := t.settingUp[sandboxID]; pending {
		t.mu.Unlock()
		return NetworkAllocation{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, sandboxID)
	}
	t.settingUp[sandboxID] = struct{}{}
	t.inflight.Add(1)
	t.mu.Unlock()

	var (
		allocated  bool
		devCreated bool
		devName    string
		ifindex    int
		mapWritten bool
		guard      guardAttachment
		committed  bool
	)
	defer func() {
		if !committed {
			if mapWritten && ifindex > 0 {
				_ = t.rulesMap.Delete(uint32(ifindex))
			}
			if guard.tcxLink != nil {
				_ = guard.tcxLink.Close()
			} else if guard.usingClsact && ifindex > 0 {
				_ = detachClsact(ifindex)
			}
			if devCreated {
				_ = destroyPersistentTAP(devName)
			}
			if allocated {
				t.allocator.Release(sandboxID)
			}
			t.mu.Lock()
			delete(t.settingUp, sandboxID)
			t.mu.Unlock()
		}
		t.inflight.Done()
	}()

	slot, alloc, err := t.allocator.Allocate(sandboxID)
	if err != nil {
		return NetworkAllocation{}, err
	}
	allocated = true

	devName = fmt.Sprintf("%s%d", t.prefix, slot)
	alloc.DeviceName = devName

	rule, err := tapRuleFromAllocation(alloc, 0)
	if err != nil {
		return NetworkAllocation{}, err
	}

	if err := createPersistentTAP(devName, t.ownerUID, t.ownerGID); err != nil {
		return NetworkAllocation{}, err
	}
	devCreated = true

	if err := disableInterfaceIPv6AndForwarding(devName); err != nil {
		return NetworkAllocation{}, err
	}

	iface, err := net.InterfaceByName(devName)
	if err != nil {
		return NetworkAllocation{}, fmt.Errorf("egress: lookup interface %s: %w", devName, err)
	}
	ifindex = iface.Index

	if err := t.rulesMap.Put(uint32(ifindex), rule); err != nil {
		return NetworkAllocation{}, fmt.Errorf("egress: write eBPF rule for %s (ifindex %d): %w", devName, ifindex, err)
	}
	mapWritten = true

	guard, err = t.attachGuard(ifindex, devName)
	if err != nil {
		return NetworkAllocation{}, err
	}

	if err := configureTAPInterface(devName, alloc.HostIP); err != nil {
		return NetworkAllocation{}, err
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return NetworkAllocation{}, ErrClosed
	}
	delete(t.settingUp, sandboxID)
	t.entries[sandboxID] = tapEntry{
		alloc:   alloc,
		ifindex: ifindex,
		rule:    rule,
		guard:   guard,
	}
	committed = true
	t.mu.Unlock()
	return alloc, nil
}

func (t *tapIsolator) attachGuard(ifindex int, devName string) (guardAttachment, error) {
	tcxLink, err := link.AttachTCX(link.TCXOptions{
		Interface: ifindex,
		Program:   t.prog,
		Attach:    ebpf.AttachTCXIngress,
	})
	if err == nil {
		return guardAttachment{tcxLink: tcxLink}, nil
	}
	if !shouldFallbackToClsact(err) {
		return guardAttachment{}, fmt.Errorf("egress: attach TCX on %s: %w", devName, err)
	}
	if err := attachClsactBPF(ifindex, t.prog.FD()); err != nil {
		return guardAttachment{}, fmt.Errorf("egress: attach clsact BPF on %s: %w", devName, err)
	}
	return guardAttachment{usingClsact: true}, nil
}

func (t *tapIsolator) Activate(ctx context.Context, sandboxID string, proxyPort uint16) error {
	if ctx == nil {
		return ErrNilContext
	}
	if sandboxID == "" {
		return fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	if proxyPort == 0 {
		return fmt.Errorf("%w: proxy port must not be zero", ErrInvalidInput)
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrClosed
	}
	entry, ok := t.entries[sandboxID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotAttached, sandboxID)
	}
	rule := entry.rule
	rule.SetProxyPort(proxyPort)
	if err := t.rulesMap.Put(uint32(entry.ifindex), rule); err != nil {
		return fmt.Errorf("egress: activate eBPF rule for %s (port %d): %w", entry.alloc.DeviceName, proxyPort, err)
	}
	entry.rule = rule
	t.entries[sandboxID] = entry
	return nil
}

func (t *tapIsolator) Teardown(ctx context.Context, sandboxID string) error {
	if ctx == nil {
		return ErrNilContext
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	entry, ok := t.entries[sandboxID]
	if !ok {
		t.mu.Unlock()
		return nil
	}
	delete(t.entries, sandboxID)
	t.inflight.Add(1)
	t.mu.Unlock()
	defer t.inflight.Done()

	err := t.teardownEntry(entry)
	t.allocator.Release(sandboxID)
	return err
}

func (t *tapIsolator) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	snapshot := t.entries
	t.entries = nil
	t.mu.Unlock()

	var errs []error
	for id, entry := range snapshot {
		errs = append(errs, t.teardownEntry(entry))
		t.allocator.Release(id)
	}
	t.inflight.Wait()
	if t.prog != nil {
		errs = append(errs, t.prog.Close())
	}
	if t.rulesMap != nil {
		errs = append(errs, t.rulesMap.Close())
	}
	return errors.Join(errs...)
}

func (t *tapIsolator) teardownEntry(entry tapEntry) error {
	var errs []error
	if t.rulesMap != nil && entry.ifindex > 0 {
		if err := t.rulesMap.Delete(uint32(entry.ifindex)); err != nil && !errors.Is(err, ebpf.ErrKeyNotExist) {
			errs = append(errs, err)
		}
	}
	if entry.guard.tcxLink != nil {
		errs = append(errs, entry.guard.tcxLink.Close())
	} else if entry.guard.usingClsact && entry.ifindex > 0 {
		errs = append(errs, detachClsact(entry.ifindex))
	}
	errs = append(errs, destroyPersistentTAP(entry.alloc.DeviceName))
	return errors.Join(errs...)
}

func tapRuleFromAllocation(alloc NetworkAllocation, proxyPort uint16) (bpf.TAPRule, error) {
	hw, err := net.ParseMAC(alloc.GuestMAC)
	if err != nil || len(hw) != 6 {
		return bpf.TAPRule{}, fmt.Errorf("%w: invalid guest MAC %q", ErrInvalidInput, alloc.GuestMAC)
	}
	guestIP, err := netip.ParseAddr(alloc.GuestIP)
	if err != nil || !guestIP.Is4() {
		return bpf.TAPRule{}, fmt.Errorf("%w: invalid guest IPv4 %q", ErrInvalidInput, alloc.GuestIP)
	}
	hostIP, err := netip.ParseAddr(alloc.HostIP)
	if err != nil || !hostIP.Is4() {
		return bpf.TAPRule{}, fmt.Errorf("%w: invalid host IPv4 %q", ErrInvalidInput, alloc.HostIP)
	}
	var mac [6]byte
	copy(mac[:], hw)
	return bpf.NewTAPRule(mac, proxyPort, guestIP.As4(), hostIP.As4()), nil
}

func shouldFallbackToClsact(err error) bool {
	return errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.EINVAL) ||
		errors.Is(err, ebpf.ErrNotSupported)
}
