//go:build linux

package net

import (
	"errors"
	"fmt"
	stdnet "net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netns"
	"golang.org/x/sys/unix"
)

const (
	hostTableName = "bowl_host"
	netnsRunDir   = "/run/netns"
)

func Preflight() error {
	if err := unix.Access("/dev/net/tun", unix.R_OK|unix.W_OK); err != nil {
		return fmt.Errorf("net: /dev/net/tun unavailable: %w", err)
	}
	raw, err := os.ReadFile("/proc/sys/net/ipv4/ip_forward")
	if err != nil {
		return fmt.Errorf("net: read ip_forward: %w", err)
	}
	if strings.TrimSpace(string(raw)) != "1" {
		return errors.New("net: net.ipv4.ip_forward must be 1")
	}
	conn, err := nftables.New()
	if err != nil {
		return fmt.Errorf("net: nftables unavailable: %w", err)
	}
	if _, err := conn.ListTables(); err != nil {
		return fmt.Errorf("net: nf_tables kernel subsystem unavailable: %w", err)
	}
	return nil
}

type hostFirewall struct {
	mu       sync.Mutex
	conn     *nftables.Conn
	table    *nftables.Table
	vethsSet *nftables.Set
	closed   bool
}

func newHostFirewall(hostCIDR netip.Prefix, gwIface string) (*hostFirewall, error) {
	conn, err := nftables.New(nftables.AsLasting())
	if err != nil {
		return nil, fmt.Errorf("net: open host nftables: %w", err)
	}

	table := conn.AddTable(&nftables.Table{
		Family: nftables.TableFamilyINet,
		Name:   hostTableName,
	})
	vethsSet := &nftables.Set{
		Table:   table,
		Name:    "veths",
		KeyType: nftables.TypeIFName,
	}
	if err := conn.AddSet(vethsSet, nil); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: add host veths set: %w", err)
	}

	acceptPolicy := nftables.ChainPolicyAccept
	fwd := conn.AddChain(&nftables.Chain{
		Name:     "forward",
		Table:    table,
		Type:     nftables.ChainTypeFilter,
		Hooknum:  nftables.ChainHookForward,
		Priority: nftables.ChainPriorityFilter,
		Policy:   &acceptPolicy,
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwd,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
			&expr.Lookup{SourceRegister: 1, SetName: vethsSet.Name, SetID: vethsSet.ID},
			&expr.Meta{Key: expr.MetaKeyOIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(gwIface)},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: fwd,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(gwIface)},
			&expr.Meta{Key: expr.MetaKeyOIFNAME, Register: 1},
			&expr.Lookup{SourceRegister: 1, SetName: vethsSet.Name, SetID: vethsSet.ID},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})

	maskBytes, netBytes := cidrMaskBytes(hostCIDR)
	post := conn.AddChain(&nftables.Chain{
		Name:     "postrouting",
		Table:    table,
		Type:     nftables.ChainTypeNAT,
		Hooknum:  nftables.ChainHookPostrouting,
		Priority: nftables.ChainPriorityNATSource,
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: post,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyNFPROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.NFPROTO_IPV4}},
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 12, Len: 4},
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 4, Mask: maskBytes[:], Xor: []byte{0, 0, 0, 0}},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: netBytes[:]},
			&expr.Meta{Key: expr.MetaKeyOIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: ifnameCmp(gwIface)},
			&expr.Masq{},
		},
	})

	if err := conn.Flush(); err != nil {
		_ = conn.CloseLasting()
		return nil, fmt.Errorf("net: flush host nftables: %w", err)
	}
	return &hostFirewall{conn: conn, table: table, vethsSet: vethsSet}, nil
}

func (hf *hostFirewall) addVeth(name string) error {
	hf.mu.Lock()
	defer hf.mu.Unlock()
	if err := hf.ensureConnLocked(); err != nil {
		return err
	}
	if err := hf.conn.SetAddElements(hf.vethsSet, []nftables.SetElement{{Key: ifnameSetKey(name)}}); err != nil {
		hf.resetConnLocked()
		return fmt.Errorf("net: stage host veth %s: %w", name, err)
	}
	if err := hf.conn.Flush(); err != nil {
		hf.resetConnLocked()
		return fmt.Errorf("net: add host veth %s: %w", name, err)
	}
	return nil
}

func (hf *hostFirewall) delVeth(name string) error {
	hf.mu.Lock()
	defer hf.mu.Unlock()
	if err := hf.ensureConnLocked(); err != nil {
		return err
	}
	if err := hf.conn.SetDeleteElements(hf.vethsSet, []nftables.SetElement{{Key: ifnameSetKey(name)}}); err != nil {
		hf.resetConnLocked()
		return err
	}
	if err := hf.conn.Flush(); err != nil {
		hf.resetConnLocked()
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return fmt.Errorf("net: delete host veth %s: %w", name, err)
	}
	return nil
}

func (hf *hostFirewall) close() error {
	hf.mu.Lock()
	defer hf.mu.Unlock()
	if hf.closed {
		return nil
	}
	hf.closed = true
	if err := hf.ensureConnLocked(); err != nil {
		return err
	}
	hf.conn.DelTable(hf.table)
	err := hf.conn.Flush()
	if errors.Is(err, unix.ENOENT) {
		err = nil
	}
	closeErr := hf.conn.CloseLasting()
	hf.conn = nil
	return errors.Join(err, closeErr)
}

func (hf *hostFirewall) ensureConnLocked() error {
	if hf.conn != nil {
		return nil
	}
	conn, err := nftables.New(nftables.AsLasting())
	if err != nil {
		return fmt.Errorf("net: reconnect host nftables: %w", err)
	}
	hf.conn = conn
	return nil
}

func (hf *hostFirewall) resetConnLocked() {
	if hf.conn != nil {
		_ = hf.conn.CloseLasting()
		hf.conn = nil
	}
}

type dockerFwd struct {
	chain string
	rules [][]string
}

func setupDockerFwd(gwIface string) (*dockerFwd, error) {
	if _, err := exec.LookPath("iptables"); err != nil {
		return nil, nil
	}
	out, err := exec.Command("iptables", "-S", "FORWARD").CombinedOutput()
	if err != nil || !strings.Contains(string(out), "-P FORWARD DROP") {
		return nil, nil
	}

	chain := "FORWARD"
	if exec.Command("iptables", "-S", "DOCKER-USER").Run() == nil {
		chain = "DOCKER-USER"
	}

	rules := [][]string{
		{"-i", VethPrefix + "+", "-o", gwIface, "-j", "ACCEPT"},
		{"-i", gwIface, "-o", VethPrefix + "+", "-m", "conntrack", "--ctstate", "RELATED,ESTABLISHED", "-j", "ACCEPT"},
	}
	for _, spec := range rules {
		checkArgs := append([]string{"-C", chain}, spec...)
		if exec.Command("iptables", checkArgs...).Run() == nil {
			continue
		}
		insArgs := append([]string{"-I", chain, "1"}, spec...)
		if out, err := exec.Command("iptables", insArgs...).CombinedOutput(); err != nil {
			return nil, fmt.Errorf("net: iptables insert %s: %w (%s)", chain, err, strings.TrimSpace(string(out)))
		}
	}
	return &dockerFwd{chain: chain, rules: rules}, nil
}

func (d *dockerFwd) close() {
	if d == nil {
		return
	}
	for _, spec := range d.rules {
		delArgs := append([]string{"-D", d.chain}, spec...)
		_ = exec.Command("iptables", delArgs...).Run()
	}
}

func defaultGatewayIface() (string, error) {
	routes, err := netlink.RouteList(nil, netlink.FAMILY_V4)
	if err != nil {
		return "", fmt.Errorf("net: list host IPv4 routes: %w", err)
	}
	var best *netlink.Route
	for i := range routes {
		r := &routes[i]
		if r.LinkIndex <= 0 {
			continue
		}
		isDefault := r.Dst == nil
		if !isDefault {
			ones, _ := r.Dst.Mask.Size()
			isDefault = ones == 0 && r.Dst.IP.Equal(stdnet.IPv4zero)
		}
		if !isDefault {
			continue
		}
		if best == nil || r.Priority < best.Priority {
			best = r
		}
	}
	if best == nil {
		return "", errors.New("net: no default IPv4 gateway route found")
	}
	link, err := netlink.LinkByIndex(best.LinkIndex)
	if err != nil {
		return "", fmt.Errorf("net: lookup default gateway link %d: %w", best.LinkIndex, err)
	}
	return link.Attrs().Name, nil
}

func cleanupOrphans(hostCIDR netip.Prefix) {

	if routes, err := netlink.RouteList(nil, netlink.FAMILY_V4); err == nil {
		for i := range routes {
			r := &routes[i]
			if r.Dst == nil {
				continue
			}
			ones, bits := r.Dst.Mask.Size()
			ip4 := r.Dst.IP.To4()
			if ones == 32 && bits == 32 && ip4 != nil && hostCIDR.Contains(netip.AddrFrom4([4]byte(ip4))) {
				_ = netlink.RouteDel(r)
			}
		}
	}

	if links, err := netlink.LinkList(); err == nil {
		for _, l := range links {
			if strings.HasPrefix(l.Attrs().Name, VethPrefix) {
				_ = netlink.LinkDel(l)
			}
		}
	}

	if conn, err := nftables.New(); err == nil {
		conn.DelTable(&nftables.Table{Family: nftables.TableFamilyINet, Name: hostTableName})
		_ = conn.Flush()
	}

	if entries, err := os.ReadDir(netnsRunDir); err == nil {
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), NetNSPrefix) {
				_ = deleteNamedNetNS(e.Name())
			}
		}
	}
}

func runInNetNS(nsFD int, fn func() error) error {
	errCh := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		origNS, err := netns.Get()
		if err != nil {
			runtime.UnlockOSThread()
			errCh <- fmt.Errorf("net: get host netns: %w", err)
			return
		}
		if err := netns.Set(netns.NsHandle(nsFD)); err != nil {
			_ = origNS.Close()
			runtime.UnlockOSThread()
			errCh <- fmt.Errorf("net: setns %d: %w", nsFD, err)
			return
		}
		fnErr := fn()
		restoreErr := netns.Set(origNS)
		_ = origNS.Close()
		if restoreErr != nil {

			errCh <- errors.Join(fnErr, fmt.Errorf("net: restore host netns: %w", restoreErr))
			return
		}
		runtime.UnlockOSThread()
		errCh <- fnErr
	}()
	return <-errCh
}

func createNamedNetNS(name string) (int, error) {
	type result struct {
		fd  int
		err error
	}
	ch := make(chan result, 1)
	go func() {
		runtime.LockOSThread()
		origNS, err := netns.Get()
		if err != nil {
			runtime.UnlockOSThread()
			ch <- result{err: fmt.Errorf("net: get host netns: %w", err)}
			return
		}
		newNS, err := netns.NewNamed(name)
		restoreErr := netns.Set(origNS)
		_ = origNS.Close()
		if restoreErr != nil {

			if newNS.IsOpen() {
				_ = newNS.Close()
			}
			ch <- result{err: errors.Join(err, fmt.Errorf("net: restore host netns: %w", restoreErr))}
			return
		}
		runtime.UnlockOSThread()
		if err != nil {
			ch <- result{err: fmt.Errorf("net: create netns %s: %w", name, err)}
			return
		}
		ch <- result{fd: int(newNS)}
	}()
	res := <-ch
	return res.fd, res.err
}

func deleteNamedNetNS(name string) error {
	p := filepath.Join(netnsRunDir, name)
	err := unix.Unmount(p, unix.MNT_DETACH)
	if err != nil && !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("net: unmount %s: %w", p, err)
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("net: remove %s: %w", p, err)
	}
	return nil
}
