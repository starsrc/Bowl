package config

import (
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	ComputeBaseMountModeVirtioPmem = "virtio-pmem"
	ComputeBaseMountModeVirtioBlk  = "virtio-blk"

	ComputeCPUTemplateAuto = "auto"
	ComputeCPUTemplateNone = "none"
	ComputeCPUTemplateT2S  = "T2S"
	ComputeCPUTemplateT2A  = "T2A"
	ComputeCPUTemplateV1N1 = "V1N1"

	DefaultComputeParentCgroup           = "bowl"
	DefaultComputeUIDPoolStart    uint32 = 100000
	DefaultComputeUIDPoolEnd      uint32 = 165535
	DefaultComputeVCPUs                  = 2
	DefaultComputeMemMiB                 = 512
	DefaultComputeStateDirName           = "compute-state"
	DefaultComputeSnapshotDirName        = "compute-snapshots"
	DefaultComputeREAPMaxBytes    uint64 = 64 << 20

	DefaultComputeREAPGlobalMaxBytes uint64 = 256 << 20

	DefaultComputeMaxForkFanout     = 16
	HardMaxComputeForkFanout        = 32
	DefaultComputeIdleTimeout       = 5 * time.Minute
	DefaultComputeMaxDiffChainDepth = 8
	DefaultComputeAutoCheckpoint    = false

	ComputeRestoreBackendUFFD = "uffd"
	ComputeRestoreBackendFile = "file"
)

type ComputeConfig struct {
	EnabledVal            bool          `env:"BOWL_COMPUTE_ENABLED" envDefault:"false"`
	FirecrackerBinVal     string        `env:"BOWL_COMPUTE_FIRECRACKER_BIN"`
	JailerBinVal          string        `env:"BOWL_COMPUTE_JAILER_BIN"`
	KernelPathVal         string        `env:"BOWL_COMPUTE_KERNEL_PATH"`
	BaseEROFSPathVal      string        `env:"BOWL_COMPUTE_BASE_EROFS_PATH"`
	ChrootBaseDirVal      string        `env:"BOWL_COMPUTE_CHROOT_BASE_DIR"`
	ParentCgroupVal       string        `env:"BOWL_COMPUTE_PARENT_CGROUP" envDefault:"bowl"`
	UIDPoolStartVal       uint32        `env:"BOWL_COMPUTE_UID_POOL_START" envDefault:"100000"`
	UIDPoolEndVal         uint32        `env:"BOWL_COMPUTE_UID_POOL_END" envDefault:"165535"`
	BaseMountModeVal      string        `env:"BOWL_COMPUTE_BASE_MOUNT_MODE" envDefault:"virtio-pmem"`
	CPUTemplateVal        string        `env:"BOWL_COMPUTE_CPU_TEMPLATE" envDefault:"auto"`
	DefaultVCPUsVal       int           `env:"BOWL_COMPUTE_DEFAULT_VCPUS" envDefault:"2"`
	DefaultMemMiBVal      int           `env:"BOWL_COMPUTE_DEFAULT_MEM_MIB" envDefault:"512"`
	StateDirVal           string        `env:"BOWL_COMPUTE_STATE_DIR"`
	SnapshotDirVal        string        `env:"BOWL_COMPUTE_SNAPSHOT_DIR"`
	REAPMaxBytesVal       uint64        `env:"BOWL_COMPUTE_REAP_MAX_BYTES" envDefault:"67108864"`
	REAPGlobalMaxBytesVal uint64        `env:"BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES" envDefault:"268435456"`
	RestoreBackendVal     string        `env:"BOWL_COMPUTE_RESTORE_BACKEND" envDefault:"uffd"`
	MaxForkFanoutVal      int           `env:"BOWL_COMPUTE_MAX_FORK_FANOUT" envDefault:"16"`
	IdleTimeoutVal        time.Duration `env:"BOWL_COMPUTE_IDLE_TIMEOUT" envDefault:"5m"`
	MaxDiffChainDepthVal  int           `env:"BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH" envDefault:"8"`
	AutoCheckpointVal     bool          `env:"BOWL_COMPUTE_AUTO_CHECKPOINT" envDefault:"false"`
	reapParsedFromEnv     bool          `env:"-"`
}

var _ slog.LogValuer = ComputeConfig{}

func cleanOptionalPath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	return filepath.Clean(trimmed)
}

func (c ComputeConfig) Enabled() bool {
	return c.EnabledVal
}

func (c ComputeConfig) FirecrackerBin() string {
	return cleanOptionalPath(c.FirecrackerBinVal)
}

func (c ComputeConfig) JailerBin() string {
	return cleanOptionalPath(c.JailerBinVal)
}

func (c ComputeConfig) KernelPath() string {
	return cleanOptionalPath(c.KernelPathVal)
}

func (c ComputeConfig) BaseEROFSPath() string {
	return cleanOptionalPath(c.BaseEROFSPathVal)
}

func (c ComputeConfig) ChrootBaseDir() string {
	return cleanOptionalPath(c.ChrootBaseDirVal)
}

func (c ComputeConfig) ParentCgroup() string {
	return strings.TrimSpace(c.ParentCgroupVal)
}

func (c ComputeConfig) UIDPoolStart() uint32 {
	return c.UIDPoolStartVal
}

func (c ComputeConfig) UIDPoolEnd() uint32 {
	return c.UIDPoolEndVal
}

func (c ComputeConfig) BaseMountMode() string {
	trimmed := strings.ToLower(strings.TrimSpace(c.BaseMountModeVal))
	if trimmed == "" {
		return ComputeBaseMountModeVirtioPmem
	}
	return trimmed
}

func (c ComputeConfig) CPUTemplate() string {
	trimmed := strings.TrimSpace(c.CPUTemplateVal)
	if trimmed == "" {
		return ComputeCPUTemplateAuto
	}
	return trimmed
}

func (c ComputeConfig) DefaultVCPUs() int {
	return c.DefaultVCPUsVal
}

func (c ComputeConfig) DefaultMemMiB() int {
	return c.DefaultMemMiBVal
}

func (c ComputeConfig) StateDir() string {
	return cleanOptionalPath(c.StateDirVal)
}

func (c ComputeConfig) SnapshotDir() string {
	return cleanOptionalPath(c.SnapshotDirVal)
}

func (c ComputeConfig) ResolvedSnapshotDir(dataDir string) string {
	if explicit := c.SnapshotDir(); explicit != "" {
		return explicit
	}
	base := strings.TrimSpace(dataDir)
	if base == "" {
		base = DefaultDataDir
	}
	return filepath.Join(filepath.Clean(base), DefaultComputeSnapshotDirName)
}

func (c ComputeConfig) REAPMaxBytes() uint64 {
	if !c.reapParsedFromEnv && c.REAPMaxBytesVal == 0 && c.REAPGlobalMaxBytesVal == 0 {
		return DefaultComputeREAPMaxBytes
	}
	return c.REAPMaxBytesVal
}

func (c ComputeConfig) REAPGlobalMaxBytes() uint64 {
	if !c.reapParsedFromEnv && c.REAPMaxBytesVal == 0 && c.REAPGlobalMaxBytesVal == 0 {
		return DefaultComputeREAPGlobalMaxBytes
	}
	return c.REAPGlobalMaxBytesVal
}

func (c ComputeConfig) RestoreBackend() string {
	trimmed := strings.ToLower(strings.TrimSpace(c.RestoreBackendVal))
	if trimmed == "" {
		return ComputeRestoreBackendUFFD
	}
	return trimmed
}

func (c ComputeConfig) MaxForkFanout() int {
	if !c.reapParsedFromEnv && c.MaxForkFanoutVal == 0 {
		return DefaultComputeMaxForkFanout
	}
	return c.MaxForkFanoutVal
}

func (c ComputeConfig) IdleTimeout() time.Duration {
	if !c.reapParsedFromEnv && c.IdleTimeoutVal == 0 {
		return DefaultComputeIdleTimeout
	}
	return c.IdleTimeoutVal
}

func (c ComputeConfig) MaxDiffChainDepth() int {
	if !c.reapParsedFromEnv && c.MaxDiffChainDepthVal == 0 {
		return DefaultComputeMaxDiffChainDepth
	}
	return c.MaxDiffChainDepthVal
}

func (c ComputeConfig) AutoCheckpoint() bool {
	return c.AutoCheckpointVal
}

func (c ComputeConfig) ResolvedStateDir(dataDir string) string {
	if explicit := c.StateDir(); explicit != "" {
		return explicit
	}
	base := strings.TrimSpace(dataDir)
	if base == "" {
		base = DefaultDataDir
	}
	return filepath.Join(filepath.Clean(base), DefaultComputeStateDirName)
}

func validateRequiredAbsPath(envName, raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Errorf("missing required %s: must be a non-empty absolute path", envName)
	}
	if strings.Contains(trimmed, "\x00") {
		return fmt.Errorf("invalid %s %q: must not contain NUL bytes", envName, trimmed)
	}
	if !filepath.IsAbs(trimmed) {
		return fmt.Errorf("invalid %s %q: must be an absolute path", envName, trimmed)
	}
	return nil
}

func validateParentCgroup(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("missing required BOWL_COMPUTE_PARENT_CGROUP: must not be empty")
	}
	if strings.Contains(trimmed, "\x00") {
		return fmt.Errorf("invalid BOWL_COMPUTE_PARENT_CGROUP %q: must not contain NUL bytes", trimmed)
	}
	if strings.Trim(trimmed, "/") == "" {
		return fmt.Errorf("invalid BOWL_COMPUTE_PARENT_CGROUP %q: must not be root cgroup", trimmed)
	}
	if slices.Contains(strings.Split(trimmed, "/"), "..") {
		return fmt.Errorf("invalid BOWL_COMPUTE_PARENT_CGROUP %q: must not contain '..' path traversal", trimmed)
	}
	return nil
}

func (c ComputeConfig) Validate() error {
	if !c.Enabled() {
		return nil
	}

	if err := validateRequiredAbsPath("BOWL_COMPUTE_FIRECRACKER_BIN", c.FirecrackerBinVal); err != nil {
		return err
	}
	if err := validateRequiredAbsPath("BOWL_COMPUTE_JAILER_BIN", c.JailerBinVal); err != nil {
		return err
	}
	if err := validateRequiredAbsPath("BOWL_COMPUTE_KERNEL_PATH", c.KernelPathVal); err != nil {
		return err
	}
	if err := validateRequiredAbsPath("BOWL_COMPUTE_BASE_EROFS_PATH", c.BaseEROFSPathVal); err != nil {
		return err
	}
	if err := validateRequiredAbsPath("BOWL_COMPUTE_CHROOT_BASE_DIR", c.ChrootBaseDirVal); err != nil {
		return err
	}
	if err := validateParentCgroup(c.ParentCgroupVal); err != nil {
		return err
	}

	if rawStateDir := strings.TrimSpace(c.StateDirVal); rawStateDir != "" {
		if strings.Contains(rawStateDir, "\x00") {
			return fmt.Errorf("invalid BOWL_COMPUTE_STATE_DIR %q: must not contain NUL bytes", rawStateDir)
		}
		if !filepath.IsAbs(rawStateDir) {
			return fmt.Errorf("invalid BOWL_COMPUTE_STATE_DIR %q: must be an absolute path", rawStateDir)
		}
	}

	if rawSnapshotDir := strings.TrimSpace(c.SnapshotDirVal); rawSnapshotDir != "" {
		if strings.Contains(rawSnapshotDir, "\x00") {
			return fmt.Errorf("invalid BOWL_COMPUTE_SNAPSHOT_DIR %q: must not contain NUL bytes", rawSnapshotDir)
		}
		if !filepath.IsAbs(rawSnapshotDir) {
			return fmt.Errorf("invalid BOWL_COMPUTE_SNAPSHOT_DIR %q: must be an absolute path", rawSnapshotDir)
		}
	}

	if c.UIDPoolStartVal == 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_UID_POOL_START %d: must be greater than 0", c.UIDPoolStartVal)
	}
	if c.UIDPoolEndVal < c.UIDPoolStartVal {
		return fmt.Errorf("invalid BOWL_COMPUTE_UID_POOL_END %d: must be greater than or equal to BOWL_COMPUTE_UID_POOL_START (%d)", c.UIDPoolEndVal, c.UIDPoolStartVal)
	}

	switch c.BaseMountMode() {
	case ComputeBaseMountModeVirtioPmem, ComputeBaseMountModeVirtioBlk:
	default:
		return fmt.Errorf("invalid BOWL_COMPUTE_BASE_MOUNT_MODE %q: must be one of %q, %q", c.BaseMountModeVal, ComputeBaseMountModeVirtioPmem, ComputeBaseMountModeVirtioBlk)
	}

	switch c.CPUTemplate() {
	case ComputeCPUTemplateAuto, ComputeCPUTemplateNone, ComputeCPUTemplateT2S, ComputeCPUTemplateT2A, ComputeCPUTemplateV1N1:
	default:
		return fmt.Errorf(
			"invalid BOWL_COMPUTE_CPU_TEMPLATE %q: must be one of %q, %q, %q, %q, %q",
			c.CPUTemplateVal,
			ComputeCPUTemplateAuto,
			ComputeCPUTemplateNone,
			ComputeCPUTemplateT2S,
			ComputeCPUTemplateT2A,
			ComputeCPUTemplateV1N1,
		)
	}

	if c.DefaultVCPUsVal <= 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_DEFAULT_VCPUS %d: must be positive", c.DefaultVCPUsVal)
	}
	if c.DefaultMemMiBVal <= 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_DEFAULT_MEM_MIB %d: must be positive", c.DefaultMemMiBVal)
	}

	reapMax := c.REAPMaxBytes()
	reapGlobalMax := c.REAPGlobalMaxBytes()
	if reapMax == 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_REAP_MAX_BYTES %d: must be greater than 0", reapMax)
	}
	if reapGlobalMax < reapMax {
		return fmt.Errorf(
			"invalid BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES %d: must be greater than or equal to BOWL_COMPUTE_REAP_MAX_BYTES (%d)",
			reapGlobalMax,
			reapMax,
		)
	}

	switch c.RestoreBackend() {
	case ComputeRestoreBackendUFFD, ComputeRestoreBackendFile:
	default:
		return fmt.Errorf(
			"invalid BOWL_COMPUTE_RESTORE_BACKEND %q: must be one of %q, %q",
			c.RestoreBackendVal,
			ComputeRestoreBackendUFFD,
			ComputeRestoreBackendFile,
		)
	}

	maxForkFanout := c.MaxForkFanout()
	if maxForkFanout < 1 || maxForkFanout > HardMaxComputeForkFanout {
		return fmt.Errorf(
			"invalid BOWL_COMPUTE_MAX_FORK_FANOUT %d: must be between 1 and %d",
			maxForkFanout,
			HardMaxComputeForkFanout,
		)
	}

	idleTimeout := c.IdleTimeout()
	if idleTimeout < 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_IDLE_TIMEOUT %s: must be non-negative", idleTimeout)
	}

	maxDiffChainDepth := c.MaxDiffChainDepth()
	if maxDiffChainDepth < 1 {
		return fmt.Errorf("invalid BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH %d: must be at least 1", maxDiffChainDepth)
	}

	return nil
}

func (c ComputeConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Bool("enabled", c.Enabled()),
		slog.String("firecracker_bin", c.FirecrackerBin()),
		slog.String("jailer_bin", c.JailerBin()),
		slog.String("kernel_path", c.KernelPath()),
		slog.String("base_erofs_path", c.BaseEROFSPath()),
		slog.String("chroot_base_dir", c.ChrootBaseDir()),
		slog.String("parent_cgroup", c.ParentCgroup()),
		slog.Uint64("uid_pool_start", uint64(c.UIDPoolStart())),
		slog.Uint64("uid_pool_end", uint64(c.UIDPoolEnd())),
		slog.String("base_mount_mode", c.BaseMountMode()),
		slog.String("cpu_template", c.CPUTemplate()),
		slog.Int("default_vcpus", c.DefaultVCPUs()),
		slog.Int("default_mem_mib", c.DefaultMemMiB()),
		slog.String("state_dir", c.StateDir()),
		slog.String("snapshot_dir", c.SnapshotDir()),
		slog.Uint64("reap_max_bytes", c.REAPMaxBytes()),
		slog.Uint64("reap_global_max_bytes", c.REAPGlobalMaxBytes()),
		slog.String("restore_backend", c.RestoreBackend()),
		slog.Int("max_fork_fanout", c.MaxForkFanout()),
		slog.Duration("idle_timeout", c.IdleTimeout()),
		slog.Int("max_diff_chain_depth", c.MaxDiffChainDepth()),
		slog.Bool("auto_checkpoint", c.AutoCheckpoint()),
	)
}
