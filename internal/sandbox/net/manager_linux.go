//go:build linux

package net

import (
	"context"
	"errors"
	"fmt"
	stdnet "net"
	"net/netip"
	"os"
	"sync"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

type Manager struct {
	alloc        *SlotAllocator
	hostFW       *hostFirewall
	dockerFwd    *dockerFwd
	globalDeny   []netip.Prefix
	dnsUpstreams []string
}

type SandboxNet struct {
	Slot Slot

	mgr       *Manager
	nsFD      int
	fw        *Firewall
	dns       *DNSProxy
	closeOnce sync.Once
}

func NewManager(cfg ManagerConfig) (*Manager, error) {
	if err := Preflight(); err != nil {
		return nil, err
	}
	hostCIDR, vrtCIDR, maxSlots, err := normalizeManagerConfig(cfg)
	if err != nil {
		return nil, err
	}
	alloc, err := NewSlotAllocator(hostCIDR, vrtCIDR, maxSlots)
	if err != nil {
		return nil, err
	}
	globalDeny, err := buildGlobalDeny(cfg.GlobalDenyOut)
	if err != nil {
		return nil, err
	}
	upstreams, err := resolveDNSUpstreams(cfg.DNSUpstreams)
	if err != nil {
		return nil, err
	}
	gwIface, err := defaultGatewayIface()
	if err != nil {
		return nil, err
	}

	cleanupOrphans(hostCIDR)

	hostFW, err := newHostFirewall(hostCIDR, gwIface)
	if err != nil {
		return nil, err
	}

	var df *dockerFwd
	if cfg.ManageDockerFwd {
		df, err = setupDockerFwd(gwIface)
		if err != nil {
			_ = hostFW.close()
			return nil, err
		}
	}

	return &Manager{
		alloc:        alloc,
		hostFW:       hostFW,
		dockerFwd:    df,
		globalDeny:   globalDeny,
		dnsUpstreams: upstreams,
	}, nil
}

func (m *Manager) CompilePolicy(p Policy) (CompiledPolicy, error) {
	return CompilePolicy(p, m.globalDeny)
}

func (m *Manager) Setup(ctx context.Context, p Policy) (*SandboxNet, error) {
	cp, err := m.CompilePolicy(p)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	slot, err := m.alloc.Acquire()
	if err != nil {
		return nil, err
	}

	sn := &SandboxNet{Slot: slot, mgr: m, nsFD: -1}
	ok := false
	defer func() {
		if !ok {
			_ = sn.Close()
		}
	}()

	nsFD, err := createNamedNetNS(slot.NetNSName)
	if err != nil {
		return nil, err
	}
	sn.nsFD = nsFD

	veth := &netlink.Veth{
		LinkAttrs:     netlink.LinkAttrs{Name: slot.VethName},
		PeerName:      VpeerName,
		PeerNamespace: netlink.NsFd(nsFD),
	}
	if err := netlink.LinkAdd(veth); err != nil {
		return nil, fmt.Errorf("net: create veth %s: %w", slot.VethName, err)
	}
	vethIP := &netlink.Addr{IPNet: &stdnet.IPNet{IP: slot.VethIP.AsSlice(), Mask: stdnet.CIDRMask(31, 32)}}
	if err := netlink.AddrAdd(veth, vethIP); err != nil {
		return nil, fmt.Errorf("net: addr %s: %w", slot.VethName, err)
	}
	if err := netlink.LinkSetUp(veth); err != nil {
		return nil, fmt.Errorf("net: up %s: %w", slot.VethName, err)
	}

	if err := configureSandboxNS(nsFD, slot); err != nil {
		return nil, err
	}

	hostRoute := &netlink.Route{
		LinkIndex: veth.Attrs().Index,
		Dst:       &stdnet.IPNet{IP: slot.HostIP.AsSlice(), Mask: stdnet.CIDRMask(32, 32)},
		Gw:        slot.VpeerIP.AsSlice(),
	}
	if err := netlink.RouteReplace(hostRoute); err != nil {
		return nil, fmt.Errorf("net: host route %s: %w", slot.HostIP, err)
	}
	if err := m.hostFW.addVeth(slot.VethName); err != nil {
		return nil, err
	}

	fw, err := NewFirewall(nsFD, slot, cp)
	if err != nil {
		return nil, err
	}
	sn.fw = fw

	dnsProxy, err := StartDNSProxy(nsFD, fw, cp, m.dnsUpstreams)
	if err != nil {
		return nil, err
	}
	sn.dns = dnsProxy

	ok = true
	return sn, nil
}

func (m *Manager) Close() error {
	m.dockerFwd.close()
	return m.hostFW.close()
}

func (sn *SandboxNet) NetNSFD() int {
	return sn.nsFD
}

func (sn *SandboxNet) UpdatePolicy(p Policy) error {
	cp, err := sn.mgr.CompilePolicy(p)
	if err != nil {
		return err
	}
	return sn.dns.UpdatePolicy(cp)
}

func (sn *SandboxNet) Close() error {
	var closeErr error
	sn.closeOnce.Do(func() {
		var errs []error
		if sn.dns != nil {
			errs = append(errs, sn.dns.Close())
		}
		if sn.fw != nil {
			errs = append(errs, sn.fw.Close())
		}
		if err := sn.mgr.hostFW.delVeth(sn.Slot.VethName); err != nil {
			errs = append(errs, err)
		}
		hostRoute := &netlink.Route{
			Dst: &stdnet.IPNet{IP: sn.Slot.HostIP.AsSlice(), Mask: stdnet.CIDRMask(32, 32)},
			Gw:  sn.Slot.VpeerIP.AsSlice(),
		}
		if err := netlink.RouteDel(hostRoute); err != nil && !errors.Is(err, unix.ESRCH) && !errors.Is(err, unix.ENOENT) {
			errs = append(errs, err)
		}
		if link, err := netlink.LinkByName(sn.Slot.VethName); err == nil {
			if err := netlink.LinkDel(link); err != nil {
				errs = append(errs, err)
			}
		}
		if sn.nsFD >= 0 {
			_ = unix.Close(sn.nsFD)
			sn.nsFD = -1
		}
		if err := deleteNamedNetNS(sn.Slot.NetNSName); err != nil {
			errs = append(errs, err)
		}
		sn.mgr.alloc.Release(sn.Slot.Idx)
		closeErr = errors.Join(errs...)
	})
	return closeErr
}

func StartDNSProxy(nsFD int, fw *Firewall, cp CompiledPolicy, upstreams []string) (*DNSProxy, error) {
	var udpConn stdnet.PacketConn
	var tcpLn stdnet.Listener
	addr := TapGatewayIP + ":53"

	err := runInNetNS(nsFD, func() error {
		var err error
		udpConn, err = stdnet.ListenPacket("udp4", addr)
		if err != nil {
			return fmt.Errorf("net: listen dns udp %s: %w", addr, err)
		}
		tcpLn, err = stdnet.Listen("tcp4", addr)
		if err != nil {
			_ = udpConn.Close()
			return fmt.Errorf("net: listen dns tcp %s: %w", addr, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return newDNSProxy(udpConn, tcpLn, fw, cp, upstreams), nil
}

var (
	tapHostMAC = stdnet.HardwareAddr{0x02, 0xFC, 0x00, 0x00, 0x00, 0x06}
	guestMAC   = stdnet.HardwareAddr{0x02, 0xFC, 0x00, 0x00, 0x00, 0x05}
)

func configureSandboxNS(nsFD int, slot Slot) error {
	return runInNetNS(nsFD, func() error {
		if err := os.WriteFile("/proc/sys/net/ipv4/ip_forward", []byte("1"), 0o644); err != nil {
			return fmt.Errorf("net: enable netns ip_forward: %w", err)
		}

		lo, err := netlink.LinkByName("lo")
		if err != nil {
			return fmt.Errorf("net: find lo: %w", err)
		}
		if err := netlink.LinkSetUp(lo); err != nil {
			return fmt.Errorf("net: up lo: %w", err)
		}

		vpeer, err := netlink.LinkByName(VpeerName)
		if err != nil {
			return fmt.Errorf("net: find %s: %w", VpeerName, err)
		}
		vpeerAddr := &netlink.Addr{IPNet: &stdnet.IPNet{IP: slot.VpeerIP.AsSlice(), Mask: stdnet.CIDRMask(31, 32)}}
		if err := netlink.AddrAdd(vpeer, vpeerAddr); err != nil {
			return fmt.Errorf("net: addr %s: %w", VpeerName, err)
		}
		if err := netlink.LinkSetUp(vpeer); err != nil {
			return fmt.Errorf("net: up %s: %w", VpeerName, err)
		}
		if err := netlink.RouteAdd(&netlink.Route{
			LinkIndex: vpeer.Attrs().Index,
			Gw:        slot.VethIP.AsSlice(),
		}); err != nil {
			return fmt.Errorf("net: default route in netns: %w", err)
		}

		tap := &netlink.Tuntap{
			LinkAttrs: netlink.LinkAttrs{Name: TapName},
			Mode:      netlink.TUNTAP_MODE_TAP,
			Flags:     netlink.TUNTAP_NO_PI | netlink.TUNTAP_VNET_HDR | netlink.TUNTAP_ONE_QUEUE,
		}
		if err := netlink.LinkAdd(tap); err != nil {
			return fmt.Errorf("net: create %s: %w", TapName, err)
		}
		if err := netlink.LinkSetHardwareAddr(tap, tapHostMAC); err != nil {
			return fmt.Errorf("net: set %s mac: %w", TapName, err)
		}
		tapAddr := &netlink.Addr{IPNet: &stdnet.IPNet{IP: tapGWIP4[:], Mask: stdnet.CIDRMask(GuestPrefix, 32)}}
		if err := netlink.AddrAdd(tap, tapAddr); err != nil {
			return fmt.Errorf("net: addr %s: %w", TapName, err)
		}
		if err := netlink.LinkSetUp(tap); err != nil {
			return fmt.Errorf("net: up %s: %w", TapName, err)
		}

		if err := netlink.NeighSet(&netlink.Neigh{
			LinkIndex:    tap.Attrs().Index,
			Family:       unix.AF_INET,
			State:        netlink.NUD_PERMANENT,
			IP:           guestIP4[:],
			HardwareAddr: guestMAC,
		}); err != nil {
			return fmt.Errorf("net: set static guest ARP on %s: %w", TapName, err)
		}
		return nil
	})
}
