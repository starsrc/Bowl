package firecracker

import "errors"

var (
	ErrInvalidSpec              = errors.New("firecracker: invalid vm spec")
	ErrUnsupportedBaseMountMode = errors.New("firecracker: unsupported base mount mode")
	ErrInvalidCPUTemplatePolicy = errors.New("firecracker: invalid cpu template policy")
	ErrUnsupportedHostCPU       = errors.New("firecracker: unsupported host cpu for auto template selection")
	ErrIncompatibleCPUTemplate  = errors.New("firecracker: cpu template incompatible with host architecture")
	ErrUnsupportedPlatform      = errors.New("firecracker: unsupported platform (linux required)")
	ErrFirecrackerVersionTooOld = errors.New("firecracker: version below minimum required 1.17.0")
	ErrKernelVersionTooOld      = errors.New("firecracker: host linux kernel below minimum required 6.6")
	ErrCgroupV2Unavailable      = errors.New("firecracker: cgroups v2 unavailable")
	ErrKSMDisableFailed         = errors.New("firecracker: failed to disable KSM via PR_SET_MEMORY_MERGE")
	ErrSchedCoreUnavailable     = errors.New("firecracker: PR_SCHED_CORE isolation unavailable")
	ErrForbiddenVhostUser       = errors.New("firecracker: vhost-user devices are forbidden")
	ErrForbiddenSharedMemory    = errors.New("firecracker: shared memory backend (shared=on) is forbidden")
	ErrForbiddenBootArgs        = errors.New("firecracker: secrets or grant tokens are forbidden in kernel boot_args")
	ErrAPISocketTimeout         = errors.New("firecracker: timed out waiting for api socket")
	ErrVMExitedEarly            = errors.New("firecracker: vm process exited before api became ready")
	ErrUnsafeSnapshotArtifact   = errors.New("firecracker: unsafe snapshot artifact (symlink or non-regular file)")
	ErrCrossDeviceLink          = errors.New("firecracker: cross-device link (EXDEV) forbidden during restore staging")
)
