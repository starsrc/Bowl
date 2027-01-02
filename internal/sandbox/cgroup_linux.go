//go:build linux

package sandbox

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
	"golang.org/x/sys/unix"
)

const (
	cgroupRoot         = "/sys/fs/cgroup"
	bowlCgroupSlice    = "/sys/fs/cgroup/bowl.slice"
	vcpuCgroupName     = "vcpu"
	hostVMMMemOverhead = 256
)

type cgroupHandle struct {
	path string
}

func preflightHost(firecrackerBin, kernelImagePath string) (string, error) {
	if err := unix.Access("/dev/kvm", unix.R_OK|unix.W_OK); err != nil {
		return "", fmt.Errorf("sandbox: /dev/kvm unavailable: %w", err)
	}
	if _, err := os.Stat(filepath.Join(cgroupRoot, "cgroup.controllers")); err != nil {
		return "", fmt.Errorf("sandbox: cgroup v2 unavailable: %w", err)
	}
	fcBin, err := exec.LookPath(firecrackerBin)
	if err != nil {
		return "", fmt.Errorf("sandbox: firecracker binary %q not executable: %w", firecrackerBin, err)
	}
	info, err := os.Stat(kernelImagePath)
	if err != nil || info.IsDir() {
		return "", fmt.Errorf("sandbox: kernel image %q unavailable", kernelImagePath)
	}
	if err := os.MkdirAll(bowlCgroupSlice, 0o755); err != nil {
		return "", fmt.Errorf("sandbox: create cgroup slice: %w", err)
	}
	_ = os.WriteFile(filepath.Join(cgroupRoot, "cgroup.subtree_control"), []byte("+cpu +memory"), 0o644)
	if err := os.WriteFile(filepath.Join(bowlCgroupSlice, "cgroup.subtree_control"), []byte("+cpu +memory"), 0o644); err != nil {
		return "", fmt.Errorf("sandbox: enable cgroup v2 controllers: %w", err)
	}
	if err := sbnet.Preflight(); err != nil {
		return "", fmt.Errorf("sandbox: %w", err)
	}
	return fcBin, nil
}

func createCgroup(id string, vcpu, memoryMB int) (*cgroupHandle, error) {
	cgPath := filepath.Join(bowlCgroupSlice, "sb-"+id+".scope")
	if err := os.Mkdir(cgPath, 0o755); err != nil {
		return nil, fmt.Errorf("sandbox: create cgroup %s: %w", cgPath, err)
	}
	if err := os.WriteFile(filepath.Join(cgPath, "cpu.max"), []byte(cgroupCPUMax(vcpu)), 0o644); err != nil {
		_ = os.Remove(cgPath)
		return nil, fmt.Errorf("sandbox: set cpu.max: %w", err)
	}
	memLimit := int64(memoryMB+max(hostVMMMemOverhead, memoryMB/4)) << 20
	if err := os.WriteFile(filepath.Join(cgPath, "memory.max"), []byte(strconv.FormatInt(memLimit, 10)), 0o644); err != nil {
		_ = os.Remove(cgPath)
		return nil, fmt.Errorf("sandbox: set memory.max: %w", err)
	}
	if err := os.WriteFile(filepath.Join(cgPath, "memory.swap.max"), []byte("0"), 0o644); err != nil && !errors.Is(err, os.ErrNotExist) {
		_ = os.Remove(cgPath)
		return nil, fmt.Errorf("sandbox: set memory.swap.max: %w", err)
	}
	return &cgroupHandle{path: cgPath}, nil
}

func startFirecracker(fcBin, apiSock string, cg *cgroupHandle, netnsFD int) (*exec.Cmd, error) {
	cgFD, err := unix.Open(cg.path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("sandbox: open cgroup dir: %w", err)
	}
	defer unix.Close(cgFD)

	cmd := exec.Command(fcBin, "--api-sock", filepath.Base(apiSock))
	cmd.Dir = filepath.Dir(apiSock)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		UseCgroupFD: true,
		CgroupFD:    cgFD,
		Pdeathsig:   syscall.SIGKILL,
	}
	if netnsFD < 0 {
		return nil, fmt.Errorf("sandbox: invalid netns fd %d", netnsFD)
	}

	errCh := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		origNS, err := unix.Open("/proc/thread-self/ns/net", unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			runtime.UnlockOSThread()
			errCh <- fmt.Errorf("sandbox: open host netns: %w", err)
			return
		}
		if err := unix.Setns(netnsFD, unix.CLONE_NEWNET); err != nil {
			_ = unix.Close(origNS)
			runtime.UnlockOSThread()
			errCh <- fmt.Errorf("sandbox: enter netns: %w", err)
			return
		}
		startErr := cmd.Start()
		restoreErr := unix.Setns(origNS, unix.CLONE_NEWNET)
		_ = unix.Close(origNS)
		if restoreErr != nil {

			errCh <- errors.Join(startErr, fmt.Errorf("sandbox: restore host netns: %w", restoreErr))
			return
		}
		runtime.UnlockOSThread()
		if startErr != nil {
			errCh <- fmt.Errorf("sandbox: start firecracker: %w", startErr)
			return
		}
		errCh <- nil
	}()
	if err := <-errCh; err != nil {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		return nil, err
	}
	return cmd, nil
}

func (c *cgroupHandle) isolateVCPUs(pid, vcpu int) error {
	taskDir := fmt.Sprintf("/proc/%d/task", pid)
	deadline := time.Now().Add(time.Second)
	var tids []string
	for {
		var err error
		tids, err = readVCPUTIDs(taskDir)
		if err != nil {
			return fmt.Errorf("sandbox: scan vcpu threads: %w", err)
		}
		if len(tids) >= vcpu {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("sandbox: found %d/%d fc_vcpu threads for pid %d", len(tids), vcpu, pid)
		}
		time.Sleep(10 * time.Millisecond)
	}

	vcpuPath := filepath.Join(c.path, vcpuCgroupName)
	if err := os.Mkdir(vcpuPath, 0o755); err != nil {
		return fmt.Errorf("sandbox: create vcpu cgroup: %w", err)
	}
	if err := os.WriteFile(filepath.Join(vcpuPath, "cgroup.type"), []byte("threaded"), 0o644); err != nil {
		return fmt.Errorf("sandbox: set vcpu cgroup.type: %w", err)
	}
	if err := os.WriteFile(filepath.Join(c.path, "cgroup.subtree_control"), []byte("+cpu"), 0o644); err != nil {
		return fmt.Errorf("sandbox: enable cpu subtree_control: %w", err)
	}
	if err := os.WriteFile(filepath.Join(vcpuPath, "cpu.max"), []byte(cgroupCPUMax(vcpu)), 0o644); err != nil {
		return fmt.Errorf("sandbox: set vcpu cpu.max: %w", err)
	}
	threadsPath := filepath.Join(vcpuPath, "cgroup.threads")
	for _, tid := range tids {
		if err := os.WriteFile(threadsPath, []byte(tid), 0o644); err != nil {
			return fmt.Errorf("sandbox: attach vcpu thread %s: %w", tid, err)
		}
	}
	if err := os.WriteFile(filepath.Join(c.path, "cpu.max"), []byte(fmt.Sprintf("max %d", cpuQuotaPeriodMicro)), 0o644); err != nil {
		return fmt.Errorf("sandbox: lift parent cpu.max: %w", err)
	}
	return nil
}

func (c *cgroupHandle) memoryCurrent() (int64, error) {
	raw, err := os.ReadFile(filepath.Join(c.path, "memory.current"))
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
}

func (c *cgroupHandle) oomKilled() bool {
	raw, err := os.ReadFile(filepath.Join(c.path, "memory.events"))
	if err != nil {
		return false
	}
	return parseMemoryEventsOOMKill(raw) > 0
}

func (c *cgroupHandle) remove() error {
	if err := os.Remove(filepath.Join(c.path, vcpuCgroupName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Remove(c.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func openMetricsFIFO(path string) (*os.File, error) {
	if err := unix.Mkfifo(path, 0o600); err != nil {
		return nil, fmt.Errorf("sandbox: mkfifo %s: %w", path, err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("sandbox: open metrics fifo: %w", err)
	}
	go func() {
		_, _ = io.Copy(io.Discard, f)
	}()
	return f, nil
}
