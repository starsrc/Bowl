//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/pkg/sftp"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

func platformSetClock(unixTimeNano int64) error {
	ts := unix.NsecToTimespec(unixTimeNano)
	return unix.ClockSettime(unix.CLOCK_REALTIME, &ts)
}

func platformSetHostname(hostname string) error {
	return unix.Sethostname([]byte(hostname))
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

func (c *vsockConn) CloseWrite() error {
	rc, err := c.SyscallConn()
	if err != nil {
		return err
	}
	var shutErr error
	if err := rc.Control(func(fd uintptr) {
		shutErr = unix.Shutdown(int(fd), unix.SHUT_WR)
	}); err != nil {
		return err
	}
	return shutErr
}

type vsockListener struct {
	file *os.File
	addr vsockAddr
}

func (l *vsockListener) Accept() (net.Conn, error) {
	rc, err := l.file.SyscallConn()
	if err != nil {
		return nil, err
	}
	for {
		var nfd int
		var sa unix.Sockaddr
		var acceptErr error
		if err := rc.Read(func(fd uintptr) bool {
			nfd, sa, acceptErr = unix.Accept4(int(fd), unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
			return acceptErr != unix.EAGAIN && acceptErr != unix.EWOULDBLOCK
		}); err != nil {
			return nil, &net.OpError{Op: "accept", Net: "vsock", Addr: l.addr, Err: err}
		}
		if acceptErr != nil {
			if errors.Is(acceptErr, unix.ECONNABORTED) || errors.Is(acceptErr, unix.ECONNRESET) || errors.Is(acceptErr, unix.EPROTO) || errors.Is(acceptErr, unix.EINTR) {
				continue
			}
			return nil, &net.OpError{Op: "accept", Net: "vsock", Addr: l.addr, Err: acceptErr}
		}
		svm := sa.(*unix.SockaddrVM)
		if svm.CID != unix.VMADDR_CID_HOST {
			_ = unix.Close(nfd)
			continue
		}
		return &vsockConn{
			File:   os.NewFile(uintptr(nfd), "vsock-conn"),
			local:  l.addr,
			remote: vsockAddr{cid: svm.CID, port: svm.Port},
		}, nil
	}
}

func (l *vsockListener) Close() error   { return l.file.Close() }
func (l *vsockListener) Addr() net.Addr { return l.addr }

const (
	buildBaseDir    = "/run/bowl-build"
	buildDiffDir    = buildBaseDir + "/diff"
	buildUpperDir   = buildDiffDir + "/upper"
	buildWorkDir    = buildDiffDir + "/work"
	buildMergedDir  = buildBaseDir + "/merged"
	buildResolvHost = buildBaseDir + "/resolv.conf"
)

type buildEnv struct {
	resolvTarget      string
	submounts         []string
	resolvPlaceholder bool
}

func setupBuildEnv() (*buildEnv, error) {
	for _, dir := range []string{buildDiffDir, buildMergedDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("bowl-agent: mkdir %s: %w", dir, err)
		}
	}
	if err := unix.Mount("/dev/vdb", buildDiffDir, "ext4", 0, ""); err != nil {
		return nil, fmt.Errorf("bowl-agent: mount /dev/vdb: %w", err)
	}
	for _, dir := range []string{buildUpperDir, buildWorkDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("bowl-agent: mkdir %s: %w", dir, err)
		}
	}
	opts := fmt.Sprintf("lowerdir=/,upperdir=%s,workdir=%s,redirect_dir=off,metacopy=off,index=off", buildUpperDir, buildWorkDir)
	if err := unix.Mount("overlay", buildMergedDir, "overlay", 0, opts); err != nil {
		return nil, fmt.Errorf("bowl-agent: mount overlay: %w", err)
	}

	b := &buildEnv{resolvTarget: filepath.Join(buildMergedDir, "etc/resolv.conf")}
	for _, p := range []string{"/proc", "/sys", "/dev", "/dev/pts", "/dev/shm"} {
		target := filepath.Join(buildMergedDir, p)
		if err := os.MkdirAll(target, 0o755); err != nil {
			return nil, fmt.Errorf("bowl-agent: mkdir %s: %w", target, err)
		}
		if err := unix.Mount(p, target, "", unix.MS_BIND, ""); err != nil {
			return nil, fmt.Errorf("bowl-agent: bind mount %s: %w", target, err)
		}
		b.submounts = append(b.submounts, target)
	}
	for _, t := range []struct {
		rel  string
		data string
	}{
		{"tmp", "mode=1777"},
		{"run", "mode=0755"},
	} {
		target := filepath.Join(buildMergedDir, t.rel)
		if err := os.MkdirAll(target, 0o755); err != nil {
			return nil, fmt.Errorf("bowl-agent: mkdir %s: %w", target, err)
		}
		if err := unix.Mount("tmpfs", target, "tmpfs", 0, t.data); err != nil {
			return nil, fmt.Errorf("bowl-agent: mount tmpfs %s: %w", target, err)
		}
		b.submounts = append(b.submounts, target)
	}
	return b, nil
}

func (b *buildEnv) writeResolvConf(content string) error {
	if err := os.WriteFile(buildResolvHost, []byte(content), 0o644); err != nil {
		return fmt.Errorf("bowl-agent: write build resolv.conf: %w", err)
	}
	fi, err := os.Lstat(b.resolvTarget)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(b.resolvTarget), 0o755); err != nil {
			return fmt.Errorf("bowl-agent: mkdir resolv parent: %w", err)
		}
		if err := os.WriteFile(b.resolvTarget, nil, 0o644); err != nil {
			return fmt.Errorf("bowl-agent: create resolv placeholder: %w", err)
		}
		b.resolvPlaceholder = true
	} else if err != nil {
		return fmt.Errorf("bowl-agent: lstat resolv.conf: %w", err)
	} else if fi.Mode()&os.ModeSymlink != 0 {
		link, err := os.Readlink(b.resolvTarget)
		if err != nil {
			return fmt.Errorf("bowl-agent: readlink resolv.conf: %w", err)
		}
		resolved := filepath.Join(filepath.Dir(b.resolvTarget), link)
		if filepath.IsAbs(link) {
			resolved = filepath.Join(buildMergedDir, link)
		}
		if !strings.HasPrefix(resolved, buildMergedDir+"/") {
			return fmt.Errorf("bowl-agent: resolv.conf symlink escapes root: %s", link)
		}
		b.resolvTarget = resolved
		if _, err := os.Lstat(resolved); errors.Is(err, os.ErrNotExist) {
			if err := os.MkdirAll(filepath.Dir(resolved), 0o755); err != nil {
				return fmt.Errorf("bowl-agent: mkdir resolv target parent: %w", err)
			}
			if err := os.WriteFile(resolved, nil, 0o644); err != nil {
				return fmt.Errorf("bowl-agent: create resolv target: %w", err)
			}
			if !strings.HasPrefix(resolved, filepath.Join(buildMergedDir, "run")+"/") &&
				!strings.HasPrefix(resolved, filepath.Join(buildMergedDir, "tmp")+"/") {
				b.resolvPlaceholder = true
			}
		} else if err != nil {
			return fmt.Errorf("bowl-agent: lstat resolv target: %w", err)
		}
	}
	if err := unix.Mount(buildResolvHost, b.resolvTarget, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bowl-agent: bind mount resolv.conf: %w", err)
	}
	if err := unix.Mount("", b.resolvTarget, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
		return fmt.Errorf("bowl-agent: remount ro resolv.conf: %w", err)
	}
	b.submounts = append(b.submounts, b.resolvTarget)
	return nil
}

func (b *buildEnv) cleanup() error {
	for i := len(b.submounts) - 1; i >= 0; i-- {
		if err := unix.Unmount(b.submounts[i], 0); err != nil {
			return fmt.Errorf("bowl-agent: unmount %s: %w", b.submounts[i], err)
		}
	}
	if err := unix.Unmount(buildMergedDir, 0); err != nil {
		return fmt.Errorf("bowl-agent: unmount merged: %w", err)
	}
	if b.resolvPlaceholder {
		if rel, err := filepath.Rel(buildMergedDir, b.resolvTarget); err == nil {
			p := filepath.Join(buildUpperDir, rel)
			_ = os.Remove(p)
			for dir := filepath.Dir(p); dir != buildUpperDir; dir = filepath.Dir(dir) {
				if os.Remove(dir) != nil {
					break
				}
			}
		}
	}
	if err := unix.Unmount(buildDiffDir, 0); err != nil {
		return fmt.Errorf("bowl-agent: unmount diff: %w", err)
	}
	return nil
}

type stdioRWC struct {
	r io.ReadCloser
	w io.WriteCloser
}

func (s *stdioRWC) Read(p []byte) (int, error)  { return s.r.Read(p) }
func (s *stdioRWC) Write(p []byte) (int, error) { return s.w.Write(p) }
func (s *stdioRWC) Close() error                { return errors.Join(s.w.Close(), s.r.Close()) }

func runSFTPSubprocess() error {
	srv, err := sftp.NewServer(&stdioRWC{r: os.Stdin, w: os.Stdout})
	if err != nil {
		return err
	}
	defer srv.Close()
	if err := srv.Serve(); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "--sftp-server" {
		if err := runSFTPSubprocess(); err != nil {
			log.Fatalf("bowl-agent: sftp-server: %v", err)
		}
		return
	}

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

	cmdline, err := os.ReadFile("/proc/cmdline")
	if err != nil {
		log.Fatalf("bowl-agent: read /proc/cmdline: %v", err)
	}
	if slices.Contains(strings.Fields(string(cmdline)), "bowl.mode=build") {
		be, err := setupBuildEnv()
		if err != nil {
			log.Fatalf("bowl-agent: setup build env: %v", err)
		}
		ag.buildRoot = buildMergedDir
		ag.writeResolvConf = be.writeResolvConf
		ag.onShutdown = be.cleanup
	}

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
