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
	TrackDirtyPages      bool
	EnableEntropy        bool
	GuestCID             uint32
	NetworkInterface     *NetworkInterface
	NetNSPath            string
	CgroupCPUMax         string
	CgroupMemoryMaxBytes uint64
	CgroupPIDsMax        uint64
	SharedMemory         bool
	VhostUserDevices     []string
	ExtraFirecrackerArgs []string
}

type RestoreSpec struct {
	VMID                 string
	FirecrackerBin       string
	JailerBin            string
	UID                  uint32
	GID                  uint32
	ChrootBaseDir        string
	ParentCgroup         string
	BaseEROFSPath        string
	BaseMountMode        string
	RootFSDevicePath     string
	CPUTemplatePolicy    string
	VCPUs                int
	MemSizeMiB           int
	VMStatePath          string
	MemBackendType       string
	MemFilePath          string
	IsDiffSnapshot       bool
	TrackDirtyPages      bool
	ResumeVM             bool
	DrivePatches         []DrivePatch
	NetworkOverrides     []NetworkOverride
	NetNSPath            string
	PrepareUFFD          func(ctx context.Context, layout RestoreChrootLayout) error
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

type RestoreChrootLayout struct {
	ChrootLayout
	HostVMStatePath      string
	ChrootVMStatePath    string
	HostMemFilePath      string
	ChrootMemFilePath    string
	HostUFFDSocketPath   string
	ChrootUFFDSocketPath string
}

type ChrootPreparer interface {
	Prepare(ctx context.Context, spec VMSpec, layout ChrootLayout) error
}

type ChrootPreparerFunc func(ctx context.Context, spec VMSpec, layout ChrootLayout) error

func (f ChrootPreparerFunc) Prepare(ctx context.Context, spec VMSpec, layout ChrootLayout) error {
	return f(ctx, spec, layout)
}

type RestoreChrootPreparer interface {
	PrepareRestore(ctx context.Context, spec RestoreSpec, layout RestoreChrootLayout) error
}

type RestoreChrootPreparerFunc func(ctx context.Context, spec RestoreSpec, layout RestoreChrootLayout) error

func (f RestoreChrootPreparerFunc) PrepareRestore(ctx context.Context, spec RestoreSpec, layout RestoreChrootLayout) error {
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
	if strings.TrimSpace(spec.NetNSPath) != "" {
		if _, err := validateRequiredAbsPath("netns_path", spec.NetNSPath); err != nil {
			return "", err
		}
	}
	if spec.NetworkInterface != nil {
		if _, err := validateNetworkInterface(*spec.NetworkInterface); err != nil {
			return "", err
		}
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

func NormalizeMemBackendType(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return MemBackendUffd, nil
	}
	if containsVhostUserToken(trimmed) {
		return "", fmt.Errorf("%w: mem_backend %q", ErrForbiddenVhostUser, raw)
	}
	if containsSharedMemoryToken(trimmed) {
		return "", fmt.Errorf("%w: mem_backend %q", ErrForbiddenSharedMemory, raw)
	}
	switch trimmed {
	case MemBackendUffd, MemBackendFile:
		return trimmed, nil
	default:
		return "", fmt.Errorf("%w: unsupported mem_backend %q (allowed: %q, %q)", ErrInvalidSpec, raw, MemBackendUffd, MemBackendFile)
	}
}

type validatedRestoreSpec struct {
	mountMode  string
	memBackend string
}

func validateRestoreSpec(spec RestoreSpec) (validatedRestoreSpec, error) {
	if spec.SharedMemory {
		return validatedRestoreSpec{}, fmt.Errorf("%w: restore spec enables shared memory", ErrForbiddenSharedMemory)
	}
	if len(spec.VhostUserDevices) > 0 {
		return validatedRestoreSpec{}, fmt.Errorf("%w: restore spec requested %d vhost-user device(s)", ErrForbiddenVhostUser, len(spec.VhostUserDevices))
	}
	for _, arg := range spec.ExtraFirecrackerArgs {
		if containsVhostUserToken(arg) {
			return validatedRestoreSpec{}, fmt.Errorf("%w: extra firecracker arg %q", ErrForbiddenVhostUser, arg)
		}
		if containsSharedMemoryToken(arg) {
			return validatedRestoreSpec{}, fmt.Errorf("%w: extra firecracker arg %q", ErrForbiddenSharedMemory, arg)
		}
		if strings.Contains(arg, "\x00") {
			return validatedRestoreSpec{}, fmt.Errorf("%w: extra firecracker arg contains NUL byte", ErrInvalidSpec)
		}
	}
	if err := validateVMID(spec.VMID); err != nil {
		return validatedRestoreSpec{}, err
	}
	if _, err := validateRequiredAbsPath("firecracker_bin", spec.FirecrackerBin); err != nil {
		return validatedRestoreSpec{}, err
	}
	if _, err := validateRequiredAbsPath("jailer_bin", spec.JailerBin); err != nil {
		return validatedRestoreSpec{}, err
	}
	if _, err := validateRequiredAbsPath("chroot_base_dir", spec.ChrootBaseDir); err != nil {
		return validatedRestoreSpec{}, err
	}
	if _, err := validateRequiredAbsPath("base_erofs_path", spec.BaseEROFSPath); err != nil {
		return validatedRestoreSpec{}, err
	}
	if _, err := validateRequiredAbsPath("rootfs_device_path", spec.RootFSDevicePath); err != nil {
		return validatedRestoreSpec{}, err
	}
	if _, err := validateDestArtifactPath("vmstate_path", spec.VMStatePath); err != nil {
		return validatedRestoreSpec{}, err
	}
	if _, err := validateParentCgroup(spec.ParentCgroup); err != nil {
		return validatedRestoreSpec{}, err
	}
	if spec.UID == 0 {
		return validatedRestoreSpec{}, fmt.Errorf("%w: jailer uid must be > 0", ErrInvalidSpec)
	}
	if spec.GID == 0 {
		return validatedRestoreSpec{}, fmt.Errorf("%w: jailer gid must be > 0", ErrInvalidSpec)
	}
	if spec.VCPUs <= 0 {
		return validatedRestoreSpec{}, fmt.Errorf("%w: vcpus must be positive, got %d", ErrInvalidSpec, spec.VCPUs)
	}
	if spec.MemSizeMiB <= 0 {
		return validatedRestoreSpec{}, fmt.Errorf("%w: mem_size_mib must be positive, got %d", ErrInvalidSpec, spec.MemSizeMiB)
	}
	if strings.ContainsAny(spec.CgroupCPUMax, "\x00\r\n") {
		return validatedRestoreSpec{}, fmt.Errorf("%w: cgroup cpu.max must not contain NUL or newline characters", ErrInvalidSpec)
	}
	mountMode, err := NormalizeBaseMountMode(spec.BaseMountMode)
	if err != nil {
		return validatedRestoreSpec{}, err
	}
	memBackend, err := NormalizeMemBackendType(spec.MemBackendType)
	if err != nil {
		return validatedRestoreSpec{}, err
	}
	switch memBackend {
	case MemBackendFile:
		if spec.IsDiffSnapshot {
			return validatedRestoreSpec{}, fmt.Errorf("%w: File memory backend supports single-layer Full snapshots only; use Uffd for Diff snapshots", ErrInvalidSpec)
		}
		if _, err := validateDestArtifactPath("mem_file_path", spec.MemFilePath); err != nil {
			return validatedRestoreSpec{}, err
		}
	case MemBackendUffd:
		if strings.TrimSpace(spec.MemFilePath) != "" {
			if _, err := validateDestArtifactPath("mem_file_path", spec.MemFilePath); err != nil {
				return validatedRestoreSpec{}, err
			}
		}
	}
	for _, patch := range spec.DrivePatches {
		if err := validateDeviceID("drive", patch.DriveID); err != nil {
			return validatedRestoreSpec{}, err
		}
		if _, err := validateAPIPathField("drive path_on_host", patch.PathOnHost); err != nil {
			return validatedRestoreSpec{}, err
		}
	}
	if strings.TrimSpace(spec.NetNSPath) != "" {
		if _, err := validateRequiredAbsPath("netns_path", spec.NetNSPath); err != nil {
			return validatedRestoreSpec{}, err
		}
	}
	for _, ov := range spec.NetworkOverrides {
		if _, err := validateNetworkOverride(ov); err != nil {
			return validatedRestoreSpec{}, err
		}
	}
	return validatedRestoreSpec{mountMode: mountMode, memBackend: memBackend}, nil
}

func ComputeRestoreChrootLayout(spec RestoreSpec, cgroupRoot string) (RestoreChrootLayout, error) {
	if err := validateVMID(spec.VMID); err != nil {
		return RestoreChrootLayout{}, err
	}
	fcBin, err := validateRequiredAbsPath("firecracker_bin", spec.FirecrackerBin)
	if err != nil {
		return RestoreChrootLayout{}, err
	}
	chrootBase, err := validateRequiredAbsPath("chroot_base_dir", spec.ChrootBaseDir)
	if err != nil {
		return RestoreChrootLayout{}, err
	}
	parentCgroup, err := validateParentCgroup(spec.ParentCgroup)
	if err != nil {
		return RestoreChrootLayout{}, err
	}
	memBackend, err := NormalizeMemBackendType(spec.MemBackendType)
	if err != nil {
		return RestoreChrootLayout{}, err
	}

	resolvedCgroupRoot := strings.TrimSpace(cgroupRoot)
	if resolvedCgroupRoot == "" {
		resolvedCgroupRoot = DefaultCgroupRoot
	}
	resolvedCgroupRoot = filepath.Clean(resolvedCgroupRoot)

	chrootDir := filepath.Join(chrootBase, filepath.Base(fcBin), spec.VMID)
	rootDir := filepath.Join(chrootDir, "root")
	relCgroup := path.Join(parentCgroup, spec.VMID)

	layout := RestoreChrootLayout{
		ChrootLayout: ChrootLayout{
			ChrootDir:           chrootDir,
			RootDir:             rootDir,
			HostAPISocketPath:   filepath.Join(rootDir, "run", "firecracker.socket"),
			ChrootAPISocketPath: DefaultAPISocketChrootPath,
			HostVsockUDSPath:    filepath.Join(rootDir, "v.sock"),
			ChrootVsockUDSPath:  DefaultVsockChrootPath,
			HostBaseEROFSPath:   filepath.Join(rootDir, "base.erofs"),
			ChrootBaseEROFSPath: DefaultBaseEROFSChrootPath,
			HostRootFSPath:      filepath.Join(rootDir, "rootfs.blk"),
			ChrootRootFSPath:    DefaultRootFSChrootPath,
			RelativeCgroupPath:  relCgroup,
			HostCgroupPath:      filepath.Join(resolvedCgroupRoot, filepath.FromSlash(relCgroup)),
		},
		HostVMStatePath:   filepath.Join(rootDir, "snapshot.vmstate"),
		ChrootVMStatePath: DefaultSnapshotVMStateChrootPath,
	}
	switch memBackend {
	case MemBackendUffd:
		layout.HostUFFDSocketPath = filepath.Join(rootDir, "run", "uffd.sock")
		layout.ChrootUFFDSocketPath = DefaultUFFDSocketChrootPath
	case MemBackendFile:
		layout.HostMemFilePath = filepath.Join(rootDir, "snapshot.mem")
		layout.ChrootMemFilePath = DefaultSnapshotMemChrootPath
	}
	return layout, nil
}

type jailerArgsInput struct {
	vmID                 string
	firecrackerBin       string
	uid                  uint32
	gid                  uint32
	chrootBaseDir        string
	parentCgroup         string
	vcpus                int
	memSizeMiB           int
	cgroupCPUMax         string
	cgroupMemoryMaxBytes uint64
	cgroupPIDsMax        uint64
	netnsPath            string
	extraFirecrackerArgs []string
}

func buildJailerArgsCore(in jailerArgsInput) ([]string, error) {
	fcBin := filepath.Clean(strings.TrimSpace(in.firecrackerBin))
	chrootBase := filepath.Clean(strings.TrimSpace(in.chrootBaseDir))
	parentCgroup, err := validateParentCgroup(in.parentCgroup)
	if err != nil {
		return nil, err
	}

	cpuMax := strings.TrimSpace(in.cgroupCPUMax)
	if cpuMax == "" {
		quota := uint64(in.vcpus) * DefaultCPUPeriodMicros
		cpuMax = fmt.Sprintf("%d %d", quota, DefaultCPUPeriodMicros)
	}
	memMaxBytes := in.cgroupMemoryMaxBytes
	if memMaxBytes == 0 {
		memMaxBytes = uint64(in.memSizeMiB+DefaultMemoryOverheadMiB) * 1024 * 1024
	}
	pidsMax := in.cgroupPIDsMax
	if pidsMax == 0 {
		pidsMax = DefaultPIDsMax
	}

	args := []string{
		"--id", in.vmID,
		"--exec-file", fcBin,
		"--uid", strconv.FormatUint(uint64(in.uid), 10),
		"--gid", strconv.FormatUint(uint64(in.gid), 10),
		"--chroot-base-dir", chrootBase,
		"--cgroup-version", "2",
		"--parent-cgroup", parentCgroup,
		"--cgroup", "cpu.max=" + cpuMax,
		"--cgroup", "memory.max=" + strconv.FormatUint(memMaxBytes, 10),
		"--cgroup", "pids.max=" + strconv.FormatUint(pidsMax, 10),
	}
	if netnsPath := strings.TrimSpace(in.netnsPath); netnsPath != "" {
		args = append(args, "--netns", filepath.Clean(netnsPath))
	}
	args = append(args,
		"--",
		"--api-sock", DefaultAPISocketChrootPath,
	)
	if len(in.extraFirecrackerArgs) > 0 {
		args = append(args, in.extraFirecrackerArgs...)
	}
	return args, nil
}

func BuildJailerArgs(spec VMSpec) ([]string, error) {
	if _, err := validateVMSpec(spec); err != nil {
		return nil, err
	}
	return buildJailerArgsCore(jailerArgsInput{
		vmID:                 spec.VMID,
		firecrackerBin:       spec.FirecrackerBin,
		uid:                  spec.UID,
		gid:                  spec.GID,
		chrootBaseDir:        spec.ChrootBaseDir,
		parentCgroup:         spec.ParentCgroup,
		vcpus:                spec.VCPUs,
		memSizeMiB:           spec.MemSizeMiB,
		cgroupCPUMax:         spec.CgroupCPUMax,
		cgroupMemoryMaxBytes: spec.CgroupMemoryMaxBytes,
		cgroupPIDsMax:        spec.CgroupPIDsMax,
		netnsPath:            spec.NetNSPath,
		extraFirecrackerArgs: spec.ExtraFirecrackerArgs,
	})
}

func BuildRestoreJailerArgs(spec RestoreSpec) ([]string, error) {
	if _, err := validateRestoreSpec(spec); err != nil {
		return nil, err
	}
	return buildJailerArgsCore(jailerArgsInput{
		vmID:                 spec.VMID,
		firecrackerBin:       spec.FirecrackerBin,
		uid:                  spec.UID,
		gid:                  spec.GID,
		chrootBaseDir:        spec.ChrootBaseDir,
		parentCgroup:         spec.ParentCgroup,
		vcpus:                spec.VCPUs,
		memSizeMiB:           spec.MemSizeMiB,
		cgroupCPUMax:         spec.CgroupCPUMax,
		cgroupMemoryMaxBytes: spec.CgroupMemoryMaxBytes,
		cgroupPIDsMax:        spec.CgroupPIDsMax,
		netnsPath:            spec.NetNSPath,
		extraFirecrackerArgs: spec.ExtraFirecrackerArgs,
	})
}
