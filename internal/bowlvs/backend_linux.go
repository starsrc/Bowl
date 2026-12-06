//go:build linux

package bowlvs

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"golang.org/x/sys/unix"
)

const tunDevicePath = "/dev/net/tun"

type tapLinks struct {
	ingress link.Link
	egress  link.Link
}

type linuxBackend struct {
	mu     sync.Mutex
	worker *NetNSWorker
	coll   *ebpf.Collection
	links  map[string]tapLinks
	nlSeq  atomic.Uint32
	closed bool
}

func newPlatformBackend() Backend {
	return &linuxBackend{
		links: make(map[string]tapLinks),
	}
}

func (b *linuxBackend) nextSeq() uint32 {
	return b.nlSeq.Add(1)
}

func (b *linuxBackend) sendNetlink(msg []byte, ignoreErrnos ...unix.Errno) error {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_ROUTE)
	if err != nil {
		return fmt.Errorf("socket AF_NETLINK: %w", err)
	}
	defer func() {
		_ = unix.Close(fd)
	}()

	sa := &unix.SockaddrNetlink{Family: unix.AF_NETLINK}
	if err = unix.Bind(fd, sa); err != nil {
		return fmt.Errorf("bind AF_NETLINK: %w", err)
	}
	if err = unix.Sendto(fd, msg, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return fmt.Errorf("sendto AF_NETLINK: %w", err)
	}

	buf := make([]byte, 4096)
	n, _, err := unix.Recvfrom(fd, buf, 0)
	if err != nil {
		return fmt.Errorf("recvfrom AF_NETLINK: %w", err)
	}
	code, err := ParseNetlinkAck(buf[:n])
	if err != nil {
		return err
	}
	if code == 0 {
		return nil
	}
	errno := unix.Errno(-code)
	if slices.Contains(ignoreErrnos, errno) {
		return nil
	}
	return fmt.Errorf("netlink error: %w", errno)
}

func (b *linuxBackend) Init(ctx context.Context, cfg BackendInitConfig) (PreBoundSockets, error) {
	worker, err := NewNetNSWorker(cfg.NetNSName)
	if err != nil {
		return NewClosedPreBoundSockets(), err
	}
	b.worker = worker

	spec, err := BuildCollectionSpec(cfg.ProxyConfig)
	if err != nil {
		_ = worker.Close()
		return NewClosedPreBoundSockets(), err
	}

	sockets := NewClosedPreBoundSockets()
	var coll *ebpf.Collection

	initErr := worker.Do(ctx, func() error {
		lo, loErr := net.InterfaceByName("lo")
		if loErr != nil {
			return fmt.Errorf("lookup lo in netns %s: %w", cfg.NetNSName, loErr)
		}
		if err := b.sendNetlink(BuildLinkUpMessage(int32(lo.Index), b.nextSeq())); err != nil {
			return fmt.Errorf("bring lo up: %w", err)
		}

		v4Prefix := netip.PrefixFrom(cfg.DNSListenerIPv4, 32)
		if err := b.sendNetlink(BuildAddAddrMessage(uint32(lo.Index), v4Prefix, b.nextSeq()), unix.EEXIST); err != nil {
			return fmt.Errorf("add dns v4 addr on lo: %w", err)
		}
		v6Prefix := netip.PrefixFrom(cfg.DNSListenerIPv6, 128)
		if err := b.sendNetlink(BuildAddAddrMessage(uint32(lo.Index), v6Prefix, b.nextSeq()), unix.EEXIST); err != nil {
			return fmt.Errorf("add dns v6 addr on lo: %w", err)
		}

		if err := b.sendNetlink(BuildLocalDefaultRouteMessage(AFInet, uint32(lo.Index), PolicyRouteTableID, b.nextSeq()), unix.EEXIST); err != nil {
			return fmt.Errorf("install v4 local policy route: %w", err)
		}
		if err := b.sendNetlink(BuildPolicyRuleMessage(AFInet, PolicyRulePriority, PolicyRouteTableID, b.nextSeq()), unix.EEXIST); err != nil {
			return fmt.Errorf("install v4 policy rule: %w", err)
		}
		if err := b.sendNetlink(BuildLocalDefaultRouteMessage(AFInet6, uint32(lo.Index), PolicyRouteTableID, b.nextSeq()), unix.EEXIST); err != nil {
			return fmt.Errorf("install v6 local policy route: %w", err)
		}
		if err := b.sendNetlink(BuildPolicyRuleMessage(AFInet6, PolicyRulePriority, PolicyRouteTableID, b.nextSeq()), unix.EEXIST); err != nil {
			return fmt.Errorf("install v6 policy rule: %w", err)
		}

		var bindErr error
		sockets, bindErr = prebindSocketsInNetNS(cfg)
		if bindErr != nil {
			return bindErr
		}

		loaded, loadErr := ebpf.NewCollectionWithOptions(spec, ebpf.CollectionOptions{})
		if loadErr != nil {
			_ = sockets.Close()
			return fmt.Errorf("load bowlvs bpf collection: %w", loadErr)
		}
		coll = loaded
		return nil
	})
	if initErr != nil {
		_ = sockets.Close()
		_ = worker.Close()
		return NewClosedPreBoundSockets(), initErr
	}

	b.mu.Lock()
	b.coll = coll
	b.mu.Unlock()
	return sockets, nil
}

func prebindSocketsInNetNS(cfg BackendInitConfig) (PreBoundSockets, error) {
	pbs := NewClosedPreBoundSockets()

	tcp4FD, err := bindTransparentTCPv4(cfg.DNSListenerIPv4, cfg.TCPProxyPort)
	if err != nil {
		return pbs, err
	}
	pbs.TCPv4FD = tcp4FD
	pbs.TCPv4Port = cfg.TCPProxyPort

	tcp6FD, err := bindTransparentTCPv6(cfg.DNSListenerIPv6, cfg.TCPProxyPort)
	if err != nil {
		_ = pbs.Close()
		return NewClosedPreBoundSockets(), err
	}
	pbs.TCPv6FD = tcp6FD
	pbs.TCPv6Port = cfg.TCPProxyPort

	udp4FD, err := bindFixedLocalUDPv4(cfg.DNSListenerIPv4, cfg.ProxyConfig.DNSListenerPort)
	if err != nil {
		_ = pbs.Close()
		return NewClosedPreBoundSockets(), err
	}
	pbs.UDPv4DNSFD = udp4FD
	pbs.DNSv4Addr = netip.AddrPortFrom(cfg.DNSListenerIPv4, cfg.ProxyConfig.DNSListenerPort)

	udp6FD, err := bindFixedLocalUDPv6(cfg.DNSListenerIPv6, cfg.ProxyConfig.DNSListenerPort)
	if err != nil {
		_ = pbs.Close()
		return NewClosedPreBoundSockets(), err
	}
	pbs.UDPv6DNSFD = udp6FD
	pbs.DNSv6Addr = netip.AddrPortFrom(cfg.DNSListenerIPv6, cfg.ProxyConfig.DNSListenerPort)

	return pbs, nil
}

func bindTransparentTCPv4(addr netip.Addr, port uint16) (int, error) {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, unix.IPPROTO_TCP)
	if err != nil {
		return -1, fmt.Errorf("socket tcp4: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("setsockopt SO_REUSEADDR tcp4: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_IP, unix.IP_TRANSPARENT, 1); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("setsockopt IP_TRANSPARENT tcp4: %w", err)
	}
	sa := &unix.SockaddrInet4{Port: int(port), Addr: addr.As4()}
	if err := unix.Bind(fd, sa); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("bind transparent tcp4 %s:%d: %w", addr, port, err)
	}
	if err := unix.Listen(fd, 1024); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("listen transparent tcp4: %w", err)
	}
	return fd, nil
}

func bindTransparentTCPv6(addr netip.Addr, port uint16) (int, error) {
	fd, err := unix.Socket(unix.AF_INET6, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, unix.IPPROTO_TCP)
	if err != nil {
		return -1, fmt.Errorf("socket tcp6: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("setsockopt SO_REUSEADDR tcp6: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_IPV6, unix.IPV6_V6ONLY, 1); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("setsockopt IPV6_V6ONLY tcp6: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_IPV6, unix.IPV6_TRANSPARENT, 1); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("setsockopt IPV6_TRANSPARENT tcp6: %w", err)
	}
	sa := &unix.SockaddrInet6{Port: int(port), Addr: addr.As16()}
	if err := unix.Bind(fd, sa); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("bind transparent tcp6 [%s]:%d: %w", addr, port, err)
	}
	if err := unix.Listen(fd, 1024); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("listen transparent tcp6: %w", err)
	}
	return fd, nil
}

func bindFixedLocalUDPv4(addr netip.Addr, port uint16) (int, error) {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, unix.IPPROTO_UDP)
	if err != nil {
		return -1, fmt.Errorf("socket udp4 dns: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("setsockopt SO_REUSEADDR udp4 dns: %w", err)
	}
	sa := &unix.SockaddrInet4{Port: int(port), Addr: addr.As4()}
	if err := unix.Bind(fd, sa); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("bind udp4 dns %s:%d: %w", addr, port, err)
	}
	return fd, nil
}

func bindFixedLocalUDPv6(addr netip.Addr, port uint16) (int, error) {
	fd, err := unix.Socket(unix.AF_INET6, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, unix.IPPROTO_UDP)
	if err != nil {
		return -1, fmt.Errorf("socket udp6 dns: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("setsockopt SO_REUSEADDR udp6 dns: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_IPV6, unix.IPV6_V6ONLY, 1); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("setsockopt IPV6_V6ONLY udp6 dns: %w", err)
	}
	sa := &unix.SockaddrInet6{Port: int(port), Addr: addr.As16()}
	if err := unix.Bind(fd, sa); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("bind udp6 dns [%s]:%d: %w", addr, port, err)
	}
	return fd, nil
}

type tunIfReq struct {
	name  [16]byte
	flags uint16
	pad   [22]byte
}

func createPersistentTAP(tapName string, ownerUID, ownerGID uint32) error {
	fd, err := unix.Open(tunDevicePath, unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", tunDevicePath, err)
	}
	defer func() {
		_ = unix.Close(fd)
	}()

	var req tunIfReq
	copy(req.name[:], tapName)
	req.flags = unix.IFF_TAP | unix.IFF_NO_PI

	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), uintptr(unix.TUNSETIFF), uintptr(unsafe.Pointer(&req)))
	if errno != 0 {
		return fmt.Errorf("ioctl TUNSETIFF %s: %w", tapName, errno)
	}
	if err := unix.IoctlSetInt(fd, unix.TUNSETOWNER, int(ownerUID)); err != nil {
		return fmt.Errorf("ioctl TUNSETOWNER %s (%d): %w", tapName, ownerUID, err)
	}
	if err := unix.IoctlSetInt(fd, unix.TUNSETGROUP, int(ownerGID)); err != nil {
		return fmt.Errorf("ioctl TUNSETGROUP %s (%d): %w", tapName, ownerGID, err)
	}
	if err := unix.IoctlSetInt(fd, unix.TUNSETPERSIST, 1); err != nil {
		return fmt.Errorf("ioctl TUNSETPERSIST %s: %w", tapName, err)
	}
	return nil
}

func (b *linuxBackend) CreateTAP(ctx context.Context, req BackendCreateTAPRequest) (uint32, error) {
	var ifIndex uint32
	err := b.worker.Do(ctx, func() error {
		if err := createPersistentTAP(req.TapName, req.JailerUID, req.JailerGID); err != nil {
			return err
		}
		iface, err := net.InterfaceByName(req.TapName)
		if err != nil {
			_ = b.sendNetlink(BuildDelLinkByNameMessage(req.TapName, b.nextSeq()), unix.ENODEV, unix.ENOENT)
			return fmt.Errorf("lookup tap %s: %w", req.TapName, err)
		}
		ifIndex = uint32(iface.Index)

		cleanupOnErr := func() {
			_ = b.sendNetlink(BuildDelLinkByNameMessage(req.TapName, b.nextSeq()), unix.ENODEV, unix.ENOENT)
		}

		var ignoreFQ []unix.Errno
		if req.TapConfig.RateBytesPerSec == 0 {
			ignoreFQ = []unix.Errno{unix.ENOENT}
		}
		if err = b.sendNetlink(BuildFQRootQdiscMessage(int32(ifIndex), b.nextSeq()), ignoreFQ...); err != nil {
			cleanupOnErr()
			return fmt.Errorf("attach sch_fq on %s: %w", req.TapName, err)
		}

		if err = b.populateTapMaps(ifIndex, req.Slot, req.TapConfig); err != nil {
			cleanupOnErr()
			return err
		}

		b.mu.Lock()
		coll := b.coll
		b.mu.Unlock()
		if coll == nil {
			cleanupOnErr()
			return ErrWorkerClosed
		}

		inLink, err := link.AttachTCX(link.TCXOptions{
			Interface: int(ifIndex),
			Program:   coll.Programs[ProgTCXIngress],
			Attach:    ebpf.AttachTCXIngress,
		})
		if err != nil {
			b.deleteTapMaps(ifIndex, req.Slot)
			cleanupOnErr()
			return fmt.Errorf("attach tcx ingress on %s: %w", req.TapName, err)
		}

		egLink, err := link.AttachTCX(link.TCXOptions{
			Interface: int(ifIndex),
			Program:   coll.Programs[ProgTCXEgress],
			Attach:    ebpf.AttachTCXEgress,
		})
		if err != nil {
			_ = inLink.Close()
			b.deleteTapMaps(ifIndex, req.Slot)
			cleanupOnErr()
			return fmt.Errorf("attach tcx egress on %s: %w", req.TapName, err)
		}

		if err := b.sendNetlink(BuildSetLinkMACMessage(int32(ifIndex), req.TapConfig.GatewayMAC, b.nextSeq())); err != nil {
			_ = egLink.Close()
			_ = inLink.Close()
			b.deleteTapMaps(ifIndex, req.Slot)
			cleanupOnErr()
			return fmt.Errorf("set tap %s gateway mac: %w", req.TapName, err)
		}

		if err := b.sendNetlink(BuildLinkUpMessage(int32(ifIndex), b.nextSeq())); err != nil {
			_ = egLink.Close()
			_ = inLink.Close()
			b.deleteTapMaps(ifIndex, req.Slot)
			cleanupOnErr()
			return fmt.Errorf("bring tap %s up: %w", req.TapName, err)
		}

		if err := b.sendNetlink(BuildHostRouteMessage(req.Slot.NATIPv4, ifIndex, b.nextSeq()), unix.EEXIST); err != nil {
			_ = egLink.Close()
			_ = inLink.Close()
			b.deleteTapMaps(ifIndex, req.Slot)
			cleanupOnErr()
			return fmt.Errorf("install v4 host route for %s: %w", req.TapName, err)
		}

		if err := b.sendNetlink(BuildHostRouteMessage(req.Slot.NATIPv6, ifIndex, b.nextSeq()), unix.EEXIST); err != nil {
			_ = b.sendNetlink(BuildDelHostRouteMessage(req.Slot.NATIPv4, ifIndex, b.nextSeq()), unix.ENOENT, unix.ESRCH, unix.ENODEV)
			_ = egLink.Close()
			_ = inLink.Close()
			b.deleteTapMaps(ifIndex, req.Slot)
			cleanupOnErr()
			return fmt.Errorf("install v6 host route for %s: %w", req.TapName, err)
		}

		if err := b.sendNetlink(BuildPermanentNeighborMessage(int32(ifIndex), req.Slot.NATIPv4, req.Slot.GuestMAC, b.nextSeq()), unix.EEXIST); err != nil {
			_ = egLink.Close()
			_ = inLink.Close()
			b.deleteTapMaps(ifIndex, req.Slot)
			cleanupOnErr()
			return fmt.Errorf("install v4 permanent neighbor for %s: %w", req.TapName, err)
		}

		if err := b.sendNetlink(BuildPermanentNeighborMessage(int32(ifIndex), req.Slot.NATIPv6, req.Slot.GuestMAC, b.nextSeq()), unix.EEXIST); err != nil {
			_ = egLink.Close()
			_ = inLink.Close()
			b.deleteTapMaps(ifIndex, req.Slot)
			cleanupOnErr()
			return fmt.Errorf("install v6 permanent neighbor for %s: %w", req.TapName, err)
		}

		b.mu.Lock()
		b.links[req.TapName] = tapLinks{ingress: inLink, egress: egLink}
		b.mu.Unlock()
		return nil
	})
	if err != nil {
		return 0, err
	}
	return ifIndex, nil
}

func (b *linuxBackend) populateTapMaps(ifIndex uint32, slot Slot, tapCfg TapConfig) error {
	b.mu.Lock()
	coll := b.coll
	b.mu.Unlock()
	if coll == nil {
		return ErrWorkerClosed
	}

	var keyIf [4]byte
	binary.LittleEndian.PutUint32(keyIf[:], ifIndex)

	cfgBytes, err := tapCfg.MarshalBinary()
	if err != nil {
		return err
	}
	if err = coll.Maps[MapTapConfig].Put(keyIf[:], cfgBytes); err != nil {
		return fmt.Errorf("update tap_config: %w", err)
	}

	nat4 := slot.NATIPv4.As4()
	if err = coll.Maps[MapNAT4ToTap].Put(nat4[:], keyIf[:]); err != nil {
		return fmt.Errorf("update nat4_to_tap: %w", err)
	}

	nat6 := slot.NATIPv6.As16()
	if err = coll.Maps[MapNAT6ToTap].Put(nat6[:], keyIf[:]); err != nil {
		return fmt.Errorf("update nat6_to_tap: %w", err)
	}

	rateBytes, err := (RateState{}).MarshalBinary()
	if err != nil {
		return err
	}
	if err = coll.Maps[MapRateState].Put(keyIf[:], rateBytes); err != nil {
		return fmt.Errorf("update rate_state: %w", err)
	}
	return nil
}

func (b *linuxBackend) deleteTapMaps(ifIndex uint32, slot Slot) {
	b.mu.Lock()
	coll := b.coll
	b.mu.Unlock()
	if coll == nil {
		return
	}
	var keyIf [4]byte
	binary.LittleEndian.PutUint32(keyIf[:], ifIndex)
	_ = coll.Maps[MapTapConfig].Delete(keyIf[:])
	_ = coll.Maps[MapRateState].Delete(keyIf[:])
	if slot.NATIPv4.IsValid() {
		nat4 := slot.NATIPv4.As4()
		_ = coll.Maps[MapNAT4ToTap].Delete(nat4[:])
	}
	if slot.NATIPv6.IsValid() {
		nat6 := slot.NATIPv6.As16()
		_ = coll.Maps[MapNAT6ToTap].Delete(nat6[:])
	}
}

func (b *linuxBackend) UpdateTAPRate(_ context.Context, ifIndex uint32, cfg TapConfig) error {
	b.mu.Lock()
	coll := b.coll
	b.mu.Unlock()
	if coll == nil {
		return ErrWorkerClosed
	}
	var keyIf [4]byte
	binary.LittleEndian.PutUint32(keyIf[:], ifIndex)
	cfgBytes, err := cfg.MarshalBinary()
	if err != nil {
		return err
	}
	return coll.Maps[MapTapConfig].Put(keyIf[:], cfgBytes)
}

func (b *linuxBackend) DestroyTAP(ctx context.Context, tapName string, ifIndex uint32, slot Slot) error {
	b.mu.Lock()
	tl, hasLinks := b.links[tapName]
	delete(b.links, tapName)
	b.mu.Unlock()

	var errs []error
	if hasLinks {
		if tl.ingress != nil {
			if err := tl.ingress.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if tl.egress != nil {
			if err := tl.egress.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}

	b.deleteTapMaps(ifIndex, slot)

	if b.worker != nil {
		err := b.worker.Do(ctx, func() error {
			return b.sendNetlink(BuildDelLinkByNameMessage(tapName, b.nextSeq()), unix.ENODEV, unix.ENOENT)
		})
		if err != nil && !errors.Is(err, ErrWorkerClosed) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (b *linuxBackend) CleanOrphanTAP(ctx context.Context, tapName string) error {
	b.mu.Lock()
	tl, hasLinks := b.links[tapName]
	delete(b.links, tapName)
	b.mu.Unlock()

	if hasLinks {
		if tl.ingress != nil {
			_ = tl.ingress.Close()
		}
		if tl.egress != nil {
			_ = tl.egress.Close()
		}
	}
	if b.worker == nil {
		return nil
	}
	return b.worker.Do(ctx, func() error {
		return b.sendNetlink(BuildDelLinkByNameMessage(tapName, b.nextSeq()), unix.ENODEV, unix.ENOENT)
	})
}

func (b *linuxBackend) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	links := b.links
	b.links = make(map[string]tapLinks)
	coll := b.coll
	b.coll = nil
	worker := b.worker
	b.mu.Unlock()

	var errs []error
	for _, tl := range links {
		if tl.ingress != nil {
			if err := tl.ingress.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if tl.egress != nil {
			if err := tl.egress.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if coll != nil {
		coll.Close()
	}
	if worker != nil {
		if err := worker.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
