package vmm

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	jailedKernelName     = "vmlinux"
	jailedKernelPath     = "/vmlinux"
	jailedRootfsSockName = "blk.sock"
	jailedRootfsSockPath = "/blk.sock"
	jailedVsockPath      = "/vsock.sock"
)

type jailerPermConfig struct {
	chrootDir  string
	runDir     string
	rootfsSock string
	uid        int
	gid        int
	isRoot     bool
	chownFn    func(string, int, int) error
}

func (d *FirecrackerDriver) SandboxRuntimePaths(sandboxID string) RuntimePaths {
	if d.opts.JailerPath == "" {
		return RuntimePaths{UseJailer: false}
	}
	execName := filepath.Base(d.opts.BinaryPath)
	chrootRoot := filepath.Join(d.opts.ChrootBaseDir, execName, sandboxID, "root")
	return RuntimePaths{
		UseJailer:       true,
		GID:             d.opts.GID,
		ChrootDir:       chrootRoot,
		HostRootfsSock:  filepath.Join(chrootRoot, jailedRootfsSockName),
		HostVsockPath:   filepath.Join(chrootRoot, defaultVsockFilename),
		GuestVsockPath:  jailedVsockPath,
		HostAPISockPath: filepath.Join(chrootRoot, "run", "firecracker.socket"),
	}
}

func (d *FirecrackerDriver) prepareJailerLaunch(cfg StartConfig) (launchSpec, error) {
	paths := d.SandboxRuntimePaths(cfg.SandboxID)
	chrootInstanceDir := filepath.Dir(paths.ChrootDir)
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(chrootInstanceDir)
		}
	}()

	if err := os.MkdirAll(paths.ChrootDir, 0o750); err != nil {
		return launchSpec{}, fmt.Errorf("create jailer chroot dir: %w", err)
	}
	runDir := filepath.Join(paths.ChrootDir, "run")
	if err := os.MkdirAll(runDir, 0o750); err != nil {
		return launchSpec{}, fmt.Errorf("create jailer chroot run dir: %w", err)
	}
	stagedKernel := filepath.Join(paths.ChrootDir, jailedKernelName)
	if err := stageReadOnlyFile(cfg.KernelImagePath, stagedKernel); err != nil {
		return launchSpec{}, fmt.Errorf("stage kernel into jailer chroot: %w", err)
	}

	apiRootfsSock, err := resolveChrootSocketPath(paths.ChrootDir, cfg.RootfsVhostSocket)
	if err != nil {
		return launchSpec{}, err
	}
	if err := prepareJailerPermissions(jailerPermConfig{
		chrootDir:  paths.ChrootDir,
		runDir:     runDir,
		rootfsSock: cfg.RootfsVhostSocket,
		uid:        d.opts.UID,
		gid:        d.opts.GID,
		isRoot:     os.Geteuid() == 0,
		chownFn:    os.Chown,
	}); err != nil {
		return launchSpec{}, err
	}

	cleanup = false
	return launchSpec{
		cmd:               exec.Command(d.opts.JailerPath, d.buildJailerArgs(cfg.SandboxID)...),
		apiSockPath:       paths.HostAPISockPath,
		hostVsockPath:     paths.HostVsockPath,
		apiKernelPath:     jailedKernelPath,
		apiRootfsSock:     apiRootfsSock,
		apiVsockPath:      paths.GuestVsockPath,
		chrootInstanceDir: chrootInstanceDir,
	}, nil
}

func (d *FirecrackerDriver) buildJailerArgs(sandboxID string) []string {
	args := []string{
		"--id", sandboxID,
		"--exec-file", d.opts.BinaryPath,
		"--uid", strconv.Itoa(d.opts.UID),
		"--gid", strconv.Itoa(d.opts.GID),
		"--chroot-base-dir", d.opts.ChrootBaseDir,
		"--cgroup-version", d.opts.CgroupVersion,
	}
	if d.opts.CgroupCPUQuota != "" {
		val := d.opts.CgroupCPUQuota
		if !strings.Contains(val, "=") {
			val = "cpu.max=" + val
		}
		args = append(args, "--cgroup", val)
	}
	if d.opts.CgroupMemoryMax != "" {
		val := d.opts.CgroupMemoryMax
		if !strings.Contains(val, "=") {
			val = "memory.max=" + val
		}
		args = append(args, "--cgroup", val)
	}
	if d.opts.CgroupPidsMax > 0 {
		args = append(args, "--cgroup", fmt.Sprintf("pids.max=%d", d.opts.CgroupPidsMax))
	}
	return args
}

func stageReadOnlyFile(src, dst string) error {
	_ = os.Remove(dst)
	if info, err := os.Stat(src); err == nil && info.Mode().Perm()&0o004 != 0 {
		if err := os.Link(src, dst); err == nil {
			return nil
		}
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o444)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Chmod(0o444); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dst)
		return err
	}
	return nil
}

func prepareJailerPermissions(cfg jailerPermConfig) error {
	chownFn := cfg.chownFn
	if chownFn == nil {
		chownFn = os.Chown
	}
	hostSock := cfg.rootfsSock != "" && cfg.rootfsSock != jailedRootfsSockPath
	if hostSock {
		if err := os.Chmod(cfg.rootfsSock, 0o660); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("chmod jailer rootfs socket: %w", err)
		}
	}
	if !cfg.isRoot {
		return nil
	}
	if err := chownFn(cfg.chrootDir, -1, cfg.gid); err != nil {
		return fmt.Errorf("chown jailer chroot dir: %w", err)
	}
	if err := chownFn(cfg.runDir, cfg.uid, cfg.gid); err != nil {
		return fmt.Errorf("chown jailer chroot run dir: %w", err)
	}
	if hostSock {
		if err := chownFn(cfg.rootfsSock, -1, cfg.gid); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("chown jailer rootfs socket: %w", err)
		}
	}
	return nil
}

func resolveChrootSocketPath(chrootDir, sockPath string) (string, error) {
	if sockPath == jailedRootfsSockPath {
		return jailedRootfsSockPath, nil
	}
	rel, err := filepath.Rel(chrootDir, sockPath)
	if err != nil || rel == "." || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("%w: rootfs socket %q must be inside jailer chroot %q", ErrInvalidConfig, sockPath, chrootDir)
	}
	return "/" + filepath.ToSlash(rel), nil
}
