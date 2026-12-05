//go:build linux

package firecracker

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	prSchedCoreGet              uintptr = 0
	prSchedCoreCreate           uintptr = 1
	prSchedCoreScopeThread      uintptr = 0
	prSchedCoreScopeThreadGroup uintptr = 1
)

func DefaultHostProbe() HostProbe {
	return HostProbe{
		FirecrackerVersion: defaultFirecrackerVersion,
		KernelRelease:      defaultKernelRelease,
		CheckCgroupV2:      defaultCheckCgroupV2,
		DisableKSM:         defaultDisableKSM,
		CheckSchedCore:     defaultCheckSchedCore,
		IsolateCoreSched:   defaultIsolateCoreSched,
		DetectHostCPU:      defaultDetectHostCPU,
	}
}

func defaultKernelRelease() (string, error) {
	var uts unix.Utsname
	if err := unix.Uname(&uts); err != nil {
		return "", fmt.Errorf("uname: %w", err)
	}
	raw := uts.Release[:]
	if idx := bytes.IndexByte(raw, 0); idx >= 0 {
		raw = raw[:idx]
	}
	return string(raw), nil
}

func defaultCheckCgroupV2() error {
	var st unix.Statfs_t
	if err := unix.Statfs(DefaultCgroupRoot, &st); err != nil {
		return fmt.Errorf("statfs %s: %w", DefaultCgroupRoot, err)
	}
	if st.Type != unix.CGROUP2_SUPER_MAGIC {
		return fmt.Errorf("%s filesystem magic 0x%x is not cgroup2", DefaultCgroupRoot, st.Type)
	}
	controllersPath := filepath.Join(DefaultCgroupRoot, "cgroup.controllers")
	if _, err := os.ReadFile(controllersPath); err != nil {
		return fmt.Errorf("read %s: %w", controllersPath, err)
	}
	return nil
}

func defaultDisableKSM() error {
	if err := unix.Prctl(unix.PR_SET_MEMORY_MERGE, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("prctl PR_SET_MEMORY_MERGE=0: %w", err)
	}
	return nil
}

func defaultCheckSchedCore() error {
	var cookie uint64
	if err := unix.Prctl(
		unix.PR_SCHED_CORE,
		prSchedCoreGet,
		0,
		prSchedCoreScopeThread,
		uintptr(unsafe.Pointer(&cookie)),
	); err != nil {
		return fmt.Errorf("prctl PR_SCHED_CORE GET: %w", err)
	}
	return nil
}

func defaultIsolateCoreSched(pid int) error {
	if pid <= 0 {
		return fmt.Errorf("%w: invalid pid %d for PR_SCHED_CORE", ErrInvalidSpec, pid)
	}
	if err := unix.Prctl(
		unix.PR_SCHED_CORE,
		prSchedCoreCreate,
		uintptr(pid),
		prSchedCoreScopeThreadGroup,
		0,
	); err != nil {
		return fmt.Errorf("prctl PR_SCHED_CORE CREATE pid=%d: %w", pid, err)
	}
	return nil
}

func defaultDetectHostCPU() (HostCPUInfo, error) {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return HostCPUInfo{}, fmt.Errorf("read /proc/cpuinfo: %w", err)
	}
	return ParseCPUInfo(runtime.GOARCH, data), nil
}
