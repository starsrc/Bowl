//go:build linux

package egress

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

func sweepStaleTAPInterfaces(prefix string) {
	entries, err := os.ReadDir("/sys/class/net")
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !isPrefixedSlotName(name, prefix) {
			continue
		}
		_ = destroyPersistentTAP(name)
	}
}

func isPrefixedSlotName(name, prefix string) bool {
	if !strings.HasPrefix(name, prefix) || len(name) <= len(prefix) {
		return false
	}
	for i := len(prefix); i < len(name); i++ {
		if name[i] < '0' || name[i] > '9' {
			return false
		}
	}
	return true
}

func createPersistentTAP(devName string, ownerUID, ownerGID int) error {
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("egress: open /dev/net/tun: %w", err)
	}
	defer unix.Close(fd)

	ifr, err := unix.NewIfreq(devName)
	if err != nil {
		return fmt.Errorf("egress: build ifreq %s: %w", devName, err)
	}
	ifr.SetUint16(unix.IFF_TAP | unix.IFF_NO_PI)

	if err := unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr); err != nil {
		return fmt.Errorf("egress: TUNSETIFF %s: %w", devName, err)
	}
	if err := applyTAPOwnership(fd, devName, ownerUID, ownerGID, unix.IoctlSetInt); err != nil {
		return err
	}
	if err := unix.IoctlSetInt(fd, unix.TUNSETPERSIST, 1); err != nil {
		return fmt.Errorf("egress: TUNSETPERSIST %s: %w", devName, err)
	}
	return nil
}

func applyTAPOwnership(fd int, devName string, ownerUID, ownerGID int, ioctlSetInt func(int, uint, int) error) error {
	if ownerUID > 0 {
		if err := ioctlSetInt(fd, unix.TUNSETOWNER, ownerUID); err != nil {
			return fmt.Errorf("egress: TUNSETOWNER %s uid=%d: %w", devName, ownerUID, err)
		}
	}
	if ownerGID > 0 {
		if err := ioctlSetInt(fd, unix.TUNSETGROUP, ownerGID); err != nil {
			return fmt.Errorf("egress: TUNSETGROUP %s gid=%d: %w", devName, ownerGID, err)
		}
	}
	return nil
}

func destroyPersistentTAP(devName string) error {
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("egress: open /dev/net/tun for teardown: %w", err)
	}
	defer unix.Close(fd)

	ifr, err := unix.NewIfreq(devName)
	if err != nil {
		return fmt.Errorf("egress: build ifreq %s for teardown: %w", devName, err)
	}
	ifr.SetUint16(unix.IFF_TAP | unix.IFF_NO_PI)

	if err := unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr); err != nil {
		return fmt.Errorf("egress: attach %s for teardown: %w", devName, err)
	}
	if err := unix.IoctlSetInt(fd, unix.TUNSETPERSIST, 0); err != nil {
		return fmt.Errorf("egress: clear TUNSETPERSIST %s: %w", devName, err)
	}
	return nil
}

func configureTAPInterface(devName, hostIP string) error {
	addr, err := netip.ParseAddr(hostIP)
	if err != nil || !addr.Is4() {
		return fmt.Errorf("%w: invalid IPv4 host IP %q", ErrInvalidInput, hostIP)
	}
	sock, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("egress: open ioctl socket: %w", err)
	}
	defer unix.Close(sock)

	addr4 := addr.As4()
	addrReq, err := unix.NewIfreq(devName)
	if err != nil {
		return fmt.Errorf("egress: build addr ifreq %s: %w", devName, err)
	}
	if err := addrReq.SetInet4Addr(addr4[:]); err != nil {
		return fmt.Errorf("egress: set addr ifreq %s=%s: %w", devName, hostIP, err)
	}
	if err := unix.IoctlIfreq(sock, unix.SIOCSIFADDR, addrReq); err != nil {
		return fmt.Errorf("egress: SIOCSIFADDR %s=%s: %w", devName, hostIP, err)
	}

	maskReq, err := unix.NewIfreq(devName)
	if err != nil {
		return fmt.Errorf("egress: build mask ifreq %s: %w", devName, err)
	}
	if err := maskReq.SetInet4Addr([]byte{255, 255, 255, 252}); err != nil {
		return fmt.Errorf("egress: set mask ifreq %s: %w", devName, err)
	}
	if err := unix.IoctlIfreq(sock, unix.SIOCSIFNETMASK, maskReq); err != nil {
		return fmt.Errorf("egress: SIOCSIFNETMASK %s: %w", devName, err)
	}

	flagsReq, err := unix.NewIfreq(devName)
	if err != nil {
		return fmt.Errorf("egress: build flags ifreq %s: %w", devName, err)
	}
	if err := unix.IoctlIfreq(sock, unix.SIOCGIFFLAGS, flagsReq); err != nil {
		return fmt.Errorf("egress: SIOCGIFFLAGS %s: %w", devName, err)
	}
	flagsReq.SetUint16(flagsReq.Uint16() | unix.IFF_UP | unix.IFF_RUNNING)
	if err := unix.IoctlIfreq(sock, unix.SIOCSIFFLAGS, flagsReq); err != nil {
		return fmt.Errorf("egress: SIOCSIFFLAGS %s: %w", devName, err)
	}
	return nil
}

func disableInterfaceIPv6AndForwarding(devName string) error {
	ipv6Path := filepath.Join("/proc/sys/net/ipv6/conf", devName, "disable_ipv6")
	if err := os.WriteFile(ipv6Path, []byte("1\n"), 0o644); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("egress: disable IPv6 on %s: %w", devName, err)
	}
	fwdPath := filepath.Join("/proc/sys/net/ipv4/conf", devName, "forwarding")
	if err := os.WriteFile(fwdPath, []byte("0\n"), 0o644); err != nil {
		return fmt.Errorf("egress: disable forwarding on %s: %w", devName, err)
	}
	return nil
}
