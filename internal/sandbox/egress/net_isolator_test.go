package egress

import (
	"errors"
	"net"
	"testing"
)

func TestSubnetAllocator(t *testing.T) {
	t.Parallel()

	if _, err := NewSubnetAllocator("::ffff:10.200.0.0/120"); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("NewSubnetAllocator(ipv4-mapped ipv6) = %v, want ErrInvalidInput", err)
	}

	alloc, err := NewSubnetAllocator("10.200.0.0/28")
	if err != nil {
		t.Fatalf("NewSubnetAllocator: %v", err)
	}

	slot0, net0, err := alloc.Allocate("sb-1")
	if err != nil {
		t.Fatalf("Allocate sb-1: %v", err)
	}
	if slot0 != 0 || net0.HostIP != "10.200.0.1" || net0.GuestIP != "10.200.0.2" || net0.SubnetCIDR != "10.200.0.0/30" {
		t.Errorf("slot0 allocation = (%d, %+v), want (0, 10.200.0.1/10.200.0.2/10.200.0.0/30)", slot0, net0)
	}
	if net0.GuestMAC != "02:42:0a:00:00:00" {
		t.Errorf("slot0 GuestMAC = %q, want 02:42:0a:00:00:00", net0.GuestMAC)
	}
	if _, err := net.ParseMAC(net0.GuestMAC); err != nil {
		t.Errorf("invalid GuestMAC %q: %v", net0.GuestMAC, err)
	}

	if _, _, err := alloc.Allocate("sb-1"); !errors.Is(err, ErrAlreadyAttached) {
		t.Errorf("duplicate Allocate = %v, want ErrAlreadyAttached", err)
	}

	slot1, net1, err := alloc.Allocate("sb-2")
	if err != nil {
		t.Fatalf("Allocate sb-2: %v", err)
	}
	if slot1 != 1 || net1.HostIP != "10.200.0.5" || net1.GuestIP != "10.200.0.6" || net1.GuestMAC != "02:42:0a:00:00:01" {
		t.Errorf("slot1 allocation = (%d, %+v)", slot1, net1)
	}

	alloc.Release("sb-1")
	slotReused, _, err := alloc.Allocate("sb-3")
	if err != nil {
		t.Fatalf("Allocate sb-3: %v", err)
	}
	if slotReused != 0 {
		t.Errorf("reused slot = %d, want 0", slotReused)
	}
}

func TestSubnetAllocator24BitMAC(t *testing.T) {
	t.Parallel()

	alloc, err := NewSubnetAllocator("10.0.0.0/8")
	if err != nil {
		t.Fatalf("NewSubnetAllocator: %v", err)
	}

	const targetSlot = 0x010203
	for i := range targetSlot {
		alloc.used[i] = struct{}{}
	}
	slot, netAlloc, err := alloc.Allocate("sb-high-slot")
	if err != nil {
		t.Fatalf("Allocate: %v", err)
	}
	if slot != targetSlot {
		t.Errorf("slot = 0x%x, want 0x%x", slot, targetSlot)
	}
	if netAlloc.GuestMAC != "02:42:0a:01:02:03" {
		t.Errorf("GuestMAC = %q, want 02:42:0a:01:02:03", netAlloc.GuestMAC)
	}
}

func TestLoopbackIsolator(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	iso := NewLoopbackIsolator()
	if err := iso.Activate(ctx, "sb-loop", 8080); !errors.Is(err, ErrNotAttached) {
		t.Errorf("Activate before Setup = %v, want ErrNotAttached", err)
	}
	la, err := iso.Setup(ctx, "sb-loop")
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if la.HostIP != "127.0.0.1" {
		t.Errorf("HostIP = %q, want 127.0.0.1", la.HostIP)
	}
	if err := iso.Activate(ctx, "sb-loop", 0); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("Activate port 0 = %v, want ErrInvalidInput", err)
	}
	if err := iso.Activate(ctx, "sb-loop", 31280); err != nil {
		t.Errorf("Activate: %v", err)
	}
	if _, err := iso.Setup(ctx, "sb-loop"); !errors.Is(err, ErrAlreadyAttached) {
		t.Errorf("duplicate Setup = %v, want ErrAlreadyAttached", err)
	}
	if err := iso.Teardown(ctx, "sb-loop"); err != nil {
		t.Errorf("Teardown: %v", err)
	}
	if err := iso.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}
