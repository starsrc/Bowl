//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

func platformSetClock(unixTimeNano int64) error {
	ts := unix.NsecToTimespec(unixTimeNano)
	return unix.ClockSettime(unix.CLOCK_REALTIME, &ts)
}

func platformConfigureNet(cfg *agentproto.GuestNetConfig) error {
	link, err := netlink.LinkByName("eth0")
	if err != nil {
		return fmt.Errorf("bowl-agent: link eth0: %w", err)
	}
	addr, err := netlink.ParseAddr(cfg.IP)
	if err != nil {
		return fmt.Errorf("bowl-agent: parse ip %q: %w", cfg.IP, err)
	}
	if err := netlink.AddrReplace(link, addr); err != nil {
		return fmt.Errorf("bowl-agent: eth0 addr: %w", err)
	}
	if err := netlink.LinkSetUp(link); err != nil {
		return fmt.Errorf("bowl-agent: eth0 up: %w", err)
	}
	if err := netlink.RouteReplace(&netlink.Route{
		LinkIndex: link.Attrs().Index,
		Gw:        net.ParseIP(cfg.Gateway),
	}); err != nil {
		return fmt.Errorf("bowl-agent: default route: %w", err)
	}
	return nil
}

func applyCgroupFD(attr *syscall.SysProcAttr, fd int) {
	if fd >= 0 {
		attr.UseCgroupFD = true
		attr.CgroupFD = fd
	}
}

type vsockAddr struct {
	cid  uint32
	port uint32
}

func (a vsockAddr) Network() string { return "vsock" }
func (a vsockAddr) String() string  { return fmt.Sprintf("%d:%d", a.cid, a.port) }

type vsockConn struct {
	*os.File
	local  vsockAddr
	remote vsockAddr
}

func (c *vsockConn) LocalAddr() net.Addr  { return c.local }
func (c *vsockConn) RemoteAddr() net.Addr { return c.remote }

type vsockListener struct {
	file *os.File
	addr vsockAddr
}

func (l *vsockListener) Accept() (net.Conn, error) {
	rc, err := l.file.SyscallConn()
	if err != nil {
		return nil, err
	}
	var nfd int
	var sa unix.Sockaddr
	var acceptErr error
	if err := rc.Read(func(fd uintptr) bool {
		nfd, sa, acceptErr = unix.Accept4(int(fd), unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
		return acceptErr != unix.EAGAIN && acceptErr != unix.EWOULDBLOCK
	}); err != nil {
		return nil, err
	}
	if acceptErr != nil {
		return nil, acceptErr
	}
	svm := sa.(*unix.SockaddrVM)
	return &vsockConn{
		File:   os.NewFile(uintptr(nfd), "vsock-conn"),
		local:  l.addr,
		remote: vsockAddr{cid: svm.CID, port: svm.Port},
	}, nil
}

func (l *vsockListener) Close() error   { return l.file.Close() }
func (l *vsockListener) Addr() net.Addr { return l.addr }

func main() {
	mounts := []struct {
		target string
		fstype string
	}{
		{"/proc", "proc"},
		{"/sys", "sysfs"},
		{"/dev/pts", "devpts"},
		{"/dev/shm", "tmpfs"},
		{"/run", "tmpfs"},
		{"/sys/fs/cgroup", "cgroup2"},
	}
	for _, m := range mounts {
		if err := os.MkdirAll(m.target, 0o755); err != nil {
			log.Fatalf("bowl-agent: mkdir %s: %v", m.target, err)
		}
		if err := unix.Mount(m.fstype, m.target, m.fstype, 0, ""); err != nil && !errors.Is(err, unix.EBUSY) {
			log.Fatalf("bowl-agent: mount %s: %v", m.target, err)
		}
	}

	lo, err := netlink.LinkByName("lo")
	if err != nil {
		log.Fatalf("bowl-agent: link lo: %v", err)
	}
	if err := netlink.LinkSetUp(lo); err != nil {
		log.Fatalf("bowl-agent: lo up: %v", err)
	}

	if ctrls, err := os.ReadFile("/sys/fs/cgroup/cgroup.controllers"); err == nil {
		var enable []string
		for _, c := range strings.Fields(string(ctrls)) {
			if c == "cpu" || c == "memory" {
				enable = append(enable, "+"+c)
			}
		}
		if len(enable) > 0 {
			if err := os.WriteFile("/sys/fs/cgroup/cgroup.subtree_control", []byte(strings.Join(enable, " ")), 0o644); err != nil {
				log.Fatalf("bowl-agent: enable cgroup controllers: %v", err)
			}
		}
	}
	if err := os.MkdirAll("/sys/fs/cgroup/workload", 0o755); err != nil {
		log.Fatalf("bowl-agent: mkdir workload cgroup: %v", err)
	}
	cgFD, err := unix.Open("/sys/fs/cgroup/workload", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		log.Fatalf("bowl-agent: open workload cgroup: %v", err)
	}
	defer unix.Close(cgFD)

	reaper := &childReaper{waiters: make(map[int]chan unix.WaitStatus)}
	sigCh := make(chan os.Signal, 16)
	signal.Notify(sigCh, unix.SIGCHLD)
	go func() {
		for range sigCh {
			reaper.mu.Lock()
			for {
				var ws unix.WaitStatus
				pid, _ := unix.Wait4(-1, &ws, unix.WNOHANG, nil)
				if pid <= 0 {
					break
				}
				if ch, ok := reaper.waiters[pid]; ok {
					ch <- ws
					delete(reaper.waiters, pid)
				}
			}
			reaper.mu.Unlock()
		}
	}()

	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		log.Fatalf("bowl-agent: vsock socket: %v", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_ANY, Port: agentproto.VsockControlPort}); err != nil {
		log.Fatalf("bowl-agent: vsock bind: %v", err)
	}
	if err := unix.Listen(fd, unix.SOMAXCONN); err != nil {
		log.Fatalf("bowl-agent: vsock listen: %v", err)
	}
	ln := &vsockListener{
		file: os.NewFile(uintptr(fd), "vsock-listener"),
		addr: vsockAddr{cid: unix.VMADDR_CID_ANY, port: agentproto.VsockControlPort},
	}

	ag := newAgent()
	ag.workloadCgroupFD = cgFD
	ag.reaper = reaper

	srv := &http.Server{Handler: ag.handler()}
	go func() {
		<-ag.shutdownCh
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("bowl-agent: serve: %v", err)
	}
}
