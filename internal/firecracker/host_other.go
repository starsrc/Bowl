//go:build !linux

package firecracker

import "fmt"

func DefaultHostProbe() HostProbe {
	return HostProbe{
		FirecrackerVersion: defaultFirecrackerVersion,
		KernelRelease: func() (string, error) {
			return "", fmt.Errorf("%w: kernel release probe", ErrUnsupportedPlatform)
		},
		CheckCgroupV2: func() error {
			return fmt.Errorf("%w: cgroups v2 probe", ErrUnsupportedPlatform)
		},
		DisableKSM: func() error {
			return fmt.Errorf("%w: PR_SET_MEMORY_MERGE", ErrUnsupportedPlatform)
		},
		CheckSchedCore: func() error {
			return fmt.Errorf("%w: PR_SCHED_CORE probe", ErrUnsupportedPlatform)
		},
		IsolateCoreSched: func(_ int) error {
			return fmt.Errorf("%w: PR_SCHED_CORE isolate", ErrUnsupportedPlatform)
		},
		DetectHostCPU: func() (HostCPUInfo, error) {
			return HostCPUInfo{}, fmt.Errorf("%w: /proc/cpuinfo probe", ErrUnsupportedPlatform)
		},
	}
}
