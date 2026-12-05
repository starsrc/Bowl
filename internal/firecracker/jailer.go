package firecracker

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	DefaultAPISocketChrootPath        = "/run/firecracker.socket"
	DefaultVsockChrootPath            = "/v.sock"
	DefaultKernelChrootPath           = "/vmlinux"
	DefaultInitrdChrootPath           = "/initrd.img"
	DefaultBaseEROFSChrootPath        = "/base.erofs"
	DefaultRootFSChrootPath           = "/rootfs.blk"
	DefaultBaseDeviceID               = "base"
	DefaultRootFSDeviceID             = "rootfs"
	DefaultGuestControlPort    uint32 = 9001
	DefaultCPUPeriodMicros     uint64 = 100000
	DefaultPIDsMax             uint64 = 64
	DefaultMemoryOverheadMiB          = 64
)

type VMSpec struct {
	VMID                 string
	FirecrackerBin       string
	JailerBin            string
	UID                  uint32
	GID                  uint32
	ChrootBaseDir        string
	ParentCgroup         string
	KernelPath           string
	InitrdPath           string
	BootArgs             string
	BaseEROFSPath        string
	BaseMountMode        string
	RootFSDevicePath     string
	RootFSIsRootDevice   bool
	CPUTemplatePolicy    string
	VCPUs                int
	MemSizeMiB           int
	SMT                  bool
	GuestCID             uint32
	CgroupCPUMax         string
	CgroupMemoryMaxBytes uint64
	CgroupPIDsMax        uint64
	SharedMemory         bool
	VhostUserDevices     []string
	ExtraFirecrackerArgs []string
}

type ChrootLayout struct {
	ChrootDir           string
	RootDir             string
	HostAPISocketPath   string
	ChrootAPISocketPath string
	HostVsockUDSPath    string
	ChrootVsockUDSPath  string
	HostKernelPath      string
	ChrootKernelPath    string
	HostInitrdPath      string
	ChrootInitrdPath    string
	HostBaseEROFSPath   string
	ChrootBaseEROFSPath string
	HostRootFSPath      string
	ChrootRootFSPath    string
	RelativeCgroupPath  string
	HostCgroupPath      string
}

type ChrootPreparer interface {
	Prepare(ctx context.Context, spec VMSpec, layout ChrootLayout) error
}

type ChrootPreparerFunc func(ctx context.Context, spec VMSpec, layout ChrootLayout) error

func (f ChrootPreparerFunc) Prepare(ctx context.Context, spec VMSpec, layout ChrootLayout) error {
	return f(ctx, spec, layout)
}

func VsockHostPortPath(hostUDSPath string, port uint32) string {
	return fmt.Sprintf("%s_%d", hostUDSPath, port)
}

func VsockGuestControlPortPath(hostUDSPath string) string {
	return VsockHostPortPath(hostUDSPath, DefaultGuestControlPort)
}

func validateVMID(id string) error {
	if id == "" || len(id) > 64 {
		return fmt.Errorf("%w: vm_id %q must be 1..64 characters", ErrInvalidSpec, id)
	}
	for i := range len(id) {
		ch := id[i]
		isLower := ch >= 'a' && ch <= 'z'
		isUpper := ch >= 'A' && ch <= 'Z'
		isDigit := ch >= '0' && ch <= '9'
		if !isLower && !isUpper && !isDigit && ch != '-' {
			return fmt.Errorf("%w: vm_id %q contains invalid character %q (jailer allows [A-Za-z0-9-])", ErrInvalidSpec, id, ch)
		}
	}
	return nil
}

func validateRequiredAbsPath(name, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.Contains(trimmed, "\x00") || !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("%w: %s %q must be a non-empty absolute path", ErrInvalidSpec, name, raw)
	}
	if containsVhostUserToken(trimmed) {
		return "", fmt.Errorf("%w: %s %q", ErrForbiddenVhostUser, name, raw)
	}
	return filepath.Clean(trimmed), nil
}

func validateParentCgroup(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.Contains(trimmed, "\x00") {
		return "", fmt.Errorf("%w: parent_cgroup must be non-empty", ErrInvalidSpec)
	}
	if strings.Trim(trimmed, "/") == "" {
		return "", fmt.Errorf("%w: parent_cgroup %q must not be root cgroup", ErrInvalidSpec, raw)
	}
	if slices.Contains(strings.Split(trimmed, "/"), "..") {
		return "", fmt.Errorf("%w: parent_cgroup %q must not contain '..'", ErrInvalidSpec, raw)
	}
	cleaned := strings.TrimPrefix(path.Clean("/"+trimmed), "/")
	if cleaned == "" || cleaned == "." {
		return "", fmt.Errorf("%w: invalid parent_cgroup %q", ErrInvalidSpec, raw)
	}
	return cleaned, nil
}

func validateVMSpec(spec VMSpec) (string, error) {
	if spec.SharedMemory {
		return "", fmt.Errorf("%w: vm spec enables shared memory", ErrForbiddenSharedMemory)
	}
	if len(spec.VhostUserDevices) > 0 {
		return "", fmt.Errorf("%w: vm spec requested %d vhost-user device(s)", ErrForbiddenVhostUser, len(spec.VhostUserDevices))
	}
	for _, arg := range spec.ExtraFirecrackerArgs {
		if containsVhostUserToken(arg) {
			return "", fmt.Errorf("%w: extra firecracker arg %q", ErrForbiddenVhostUser, arg)
		}
		if containsSharedMemoryToken(arg) {
			return "", fmt.Errorf("%w: extra firecracker arg %q", ErrForbiddenSharedMemory, arg)
		}
		if strings.Contains(arg, "\x00") {
			return "", fmt.Errorf("%w: extra firecracker arg contains NUL byte", ErrInvalidSpec)
		}
	}
	if err := ValidateBootArgs(spec.BootArgs); err != nil {
		return "", err
	}
	if err := validateVMID(spec.VMID); err != nil {
		return "", err
	}
	if _, err := validateRequiredAbsPath("firecracker_bin", spec.FirecrackerBin); err != nil {
		return "", err
	}
	if _, err := validateRequiredAbsPath("jailer_bin", spec.JailerBin); err != nil {
		return "", err
	}
	if _, err := validateRequiredAbsPath("chroot_base_dir", spec.ChrootBaseDir); err != nil {
		return "", err
	}
	if _, err := validateRequiredAbsPath("kernel_path", spec.KernelPath); err != nil {
		return "", err
	}
	if strings.TrimSpace(spec.InitrdPath) != "" {
		if _, err := validateRequiredAbsPath("initrd_path", spec.InitrdPath); err != nil {
			return "", err
		}
	}
	if _, err := validateRequiredAbsPath("base_erofs_path", spec.BaseEROFSPath); err != nil {
		return "", err
	}
	if _, err := validateRequiredAbsPath("rootfs_device_path", spec.RootFSDevicePath); err != nil {
		return "", err
	}
	if _, err := validateParentCgroup(spec.ParentCgroup); err != nil {
		return "", err
	}
	if spec.UID == 0 {
		return "", fmt.Errorf("%w: jailer uid must be > 0", ErrInvalidSpec)
	}
	if spec.GID == 0 {
		return "", fmt.Errorf("%w: jailer gid must be > 0", ErrInvalidSpec)
	}
	if spec.VCPUs <= 0 {
		return "", fmt.Errorf("%w: vcpus must be positive, got %d", ErrInvalidSpec, spec.VCPUs)
	}
	if spec.MemSizeMiB <= 0 {
		return "", fmt.Errorf("%w: mem_size_mib must be positive, got %d", ErrInvalidSpec, spec.MemSizeMiB)
	}
	if spec.GuestCID < 3 {
		return "", fmt.Errorf("%w: guest_cid must be >= 3, got %d", ErrInvalidSpec, spec.GuestCID)
	}
	if strings.ContainsAny(spec.CgroupCPUMax, "\x00\r\n") {
		return "", fmt.Errorf("%w: cgroup cpu.max must not contain NUL or newline characters", ErrInvalidSpec)
	}
	mountMode, err := NormalizeBaseMountMode(spec.BaseMountMode)
	if err != nil {
		return "", err
	}
	return mountMode, nil
}

func ComputeChrootLayout(spec VMSpec, cgroupRoot string) (ChrootLayout, error) {
	if err := validateVMID(spec.VMID); err != nil {
		return ChrootLayout{}, err
	}
	fcBin, err := validateRequiredAbsPath("firecracker_bin", spec.FirecrackerBin)
	if err != nil {
		return ChrootLayout{}, err
	}
	chrootBase, err := validateRequiredAbsPath("chroot_base_dir", spec.ChrootBaseDir)
	if err != nil {
		return ChrootLayout{}, err
	}
	parentCgroup, err := validateParentCgroup(spec.ParentCgroup)
	if err != nil {
		return ChrootLayout{}, err
	}

	resolvedCgroupRoot := strings.TrimSpace(cgroupRoot)
	if resolvedCgroupRoot == "" {
		resolvedCgroupRoot = DefaultCgroupRoot
	}
	resolvedCgroupRoot = filepath.Clean(resolvedCgroupRoot)

	chrootDir := filepath.Join(chrootBase, filepath.Base(fcBin), spec.VMID)
	rootDir := filepath.Join(chrootDir, "root")
	relCgroup := path.Join(parentCgroup, spec.VMID)

	layout := ChrootLayout{
		ChrootDir:           chrootDir,
		RootDir:             rootDir,
		HostAPISocketPath:   filepath.Join(rootDir, "run", "firecracker.socket"),
		ChrootAPISocketPath: DefaultAPISocketChrootPath,
		HostVsockUDSPath:    filepath.Join(rootDir, "v.sock"),
		ChrootVsockUDSPath:  DefaultVsockChrootPath,
		HostKernelPath:      filepath.Join(rootDir, "vmlinux"),
		ChrootKernelPath:    DefaultKernelChrootPath,
		HostBaseEROFSPath:   filepath.Join(rootDir, "base.erofs"),
		ChrootBaseEROFSPath: DefaultBaseEROFSChrootPath,
		HostRootFSPath:      filepath.Join(rootDir, "rootfs.blk"),
		ChrootRootFSPath:    DefaultRootFSChrootPath,
		RelativeCgroupPath:  relCgroup,
		HostCgroupPath:      filepath.Join(resolvedCgroupRoot, filepath.FromSlash(relCgroup)),
	}
	if strings.TrimSpace(spec.InitrdPath) != "" {
		layout.HostInitrdPath = filepath.Join(rootDir, "initrd.img")
		layout.ChrootInitrdPath = DefaultInitrdChrootPath
	}
	return layout, nil
}

func BuildJailerArgs(spec VMSpec) ([]string, error) {
	if _, err := validateVMSpec(spec); err != nil {
		return nil, err
	}
	fcBin := filepath.Clean(strings.TrimSpace(spec.FirecrackerBin))
	chrootBase := filepath.Clean(strings.TrimSpace(spec.ChrootBaseDir))
	parentCgroup, err := validateParentCgroup(spec.ParentCgroup)
	if err != nil {
		return nil, err
	}

	cpuMax := strings.TrimSpace(spec.CgroupCPUMax)
	if cpuMax == "" {
		quota := uint64(spec.VCPUs) * DefaultCPUPeriodMicros
		cpuMax = fmt.Sprintf("%d %d", quota, DefaultCPUPeriodMicros)
	}
	memMaxBytes := spec.CgroupMemoryMaxBytes
	if memMaxBytes == 0 {
		memMaxBytes = uint64(spec.MemSizeMiB+DefaultMemoryOverheadMiB) * 1024 * 1024
	}
	pidsMax := spec.CgroupPIDsMax
	if pidsMax == 0 {
		pidsMax = DefaultPIDsMax
	}

	args := []string{
		"--id", spec.VMID,
		"--exec-file", fcBin,
		"--uid", strconv.FormatUint(uint64(spec.UID), 10),
		"--gid", strconv.FormatUint(uint64(spec.GID), 10),
		"--chroot-base-dir", chrootBase,
		"--cgroup-version", "2",
		"--parent-cgroup", parentCgroup,
		"--cgroup", "cpu.max=" + cpuMax,
		"--cgroup", "memory.max=" + strconv.FormatUint(memMaxBytes, 10),
		"--cgroup", "pids.max=" + strconv.FormatUint(pidsMax, 10),
		"--",
		"--api-sock", DefaultAPISocketChrootPath,
	}
	if len(spec.ExtraFirecrackerArgs) > 0 {
		args = append(args, spec.ExtraFirecrackerArgs...)
	}
	return args, nil
}
