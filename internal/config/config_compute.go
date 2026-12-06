package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/net/publicsuffix"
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

	DefaultComputeNetworkNetNS                     = "bowl-data"
	DefaultComputeNetworkCIDR                      = "100.64.0.0/16"
	DefaultComputeNetworkIPv6CIDR                  = "fd00:b001:64::/64"
	DefaultComputeEgressUID                 uint32 = 65532
	DefaultComputeEgressGID                 uint32 = 65532
	DefaultComputeEgressDefaultBPS          uint64 = 12500000
	DefaultComputeEgressMaxConnsPerSandbox         = 256
	DefaultComputeEgressMaxDNSQPSPerSandbox        = 50
	DefaultComputeNetworkSlotCooldown              = 5 * time.Second

	DefaultComputeVaultFileName = "compute-vault.enc"

	ComputeHITLActionDeny = "deny"
	ComputeHITLActionWait = "wait"

	DefaultComputeHITLDefaultAction = ComputeHITLActionDeny
	DefaultComputeHITLTimeout       = 30 * time.Second
	MinComputeHITLTimeout           = 1 * time.Second
	MaxComputeHITLTimeout           = 5 * time.Minute

	ComputePreviewVisibilityPrivate = "private"
	ComputePreviewVisibilityToken   = "token"

	DefaultComputePreviewListenAddr        = "127.0.0.1:9002"
	DefaultComputePreviewDefaultVisibility = ComputePreviewVisibilityPrivate

	DefaultComputeE2BPrefix = "/e2b/v1"
)

type ComputeConfig struct {
	EnabledVal                   bool          `env:"BOWL_COMPUTE_ENABLED" envDefault:"false"`
	FirecrackerBinVal            string        `env:"BOWL_COMPUTE_FIRECRACKER_BIN"`
	JailerBinVal                 string        `env:"BOWL_COMPUTE_JAILER_BIN"`
	KernelPathVal                string        `env:"BOWL_COMPUTE_KERNEL_PATH"`
	BaseEROFSPathVal             string        `env:"BOWL_COMPUTE_BASE_EROFS_PATH"`
	ChrootBaseDirVal             string        `env:"BOWL_COMPUTE_CHROOT_BASE_DIR"`
	ParentCgroupVal              string        `env:"BOWL_COMPUTE_PARENT_CGROUP" envDefault:"bowl"`
	UIDPoolStartVal              uint32        `env:"BOWL_COMPUTE_UID_POOL_START" envDefault:"100000"`
	UIDPoolEndVal                uint32        `env:"BOWL_COMPUTE_UID_POOL_END" envDefault:"165535"`
	BaseMountModeVal             string        `env:"BOWL_COMPUTE_BASE_MOUNT_MODE" envDefault:"virtio-pmem"`
	CPUTemplateVal               string        `env:"BOWL_COMPUTE_CPU_TEMPLATE" envDefault:"auto"`
	DefaultVCPUsVal              int           `env:"BOWL_COMPUTE_DEFAULT_VCPUS" envDefault:"2"`
	DefaultMemMiBVal             int           `env:"BOWL_COMPUTE_DEFAULT_MEM_MIB" envDefault:"512"`
	StateDirVal                  string        `env:"BOWL_COMPUTE_STATE_DIR"`
	SnapshotDirVal               string        `env:"BOWL_COMPUTE_SNAPSHOT_DIR"`
	REAPMaxBytesVal              uint64        `env:"BOWL_COMPUTE_REAP_MAX_BYTES" envDefault:"67108864"`
	REAPGlobalMaxBytesVal        uint64        `env:"BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES" envDefault:"268435456"`
	RestoreBackendVal            string        `env:"BOWL_COMPUTE_RESTORE_BACKEND" envDefault:"uffd"`
	MaxForkFanoutVal             int           `env:"BOWL_COMPUTE_MAX_FORK_FANOUT" envDefault:"16"`
	IdleTimeoutVal               time.Duration `env:"BOWL_COMPUTE_IDLE_TIMEOUT" envDefault:"5m"`
	MaxDiffChainDepthVal         int           `env:"BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH" envDefault:"8"`
	AutoCheckpointVal            bool          `env:"BOWL_COMPUTE_AUTO_CHECKPOINT" envDefault:"false"`
	NetworkEnabledVal            bool          `env:"BOWL_COMPUTE_NETWORK_ENABLED" envDefault:"false"`
	NetworkNetNSVal              string        `env:"BOWL_COMPUTE_NETWORK_NETNS" envDefault:"bowl-data"`
	NetworkCIDRVal               string        `env:"BOWL_COMPUTE_NETWORK_CIDR" envDefault:"100.64.0.0/16"`
	NetworkIPv6CIDRVal           string        `env:"BOWL_COMPUTE_NETWORK_IPV6_CIDR" envDefault:"fd00:b001:64::/64"`
	EgressUIDVal                 uint32        `env:"BOWL_COMPUTE_EGRESS_UID" envDefault:"65532"`
	EgressGIDVal                 uint32        `env:"BOWL_COMPUTE_EGRESS_GID" envDefault:"65532"`
	EgressDefaultBPSVal          uint64        `env:"BOWL_COMPUTE_EGRESS_DEFAULT_BPS" envDefault:"12500000"`
	EgressMaxConnsPerSandboxVal  int           `env:"BOWL_COMPUTE_EGRESS_MAX_CONNS_PER_SANDBOX" envDefault:"256"`
	EgressMaxDNSQPSPerSandboxVal int           `env:"BOWL_COMPUTE_EGRESS_MAX_DNS_QPS_PER_SANDBOX" envDefault:"50"`
	NetworkSlotCooldownVal       time.Duration `env:"BOWL_COMPUTE_NETWORK_SLOT_COOLDOWN" envDefault:"5s"`
	VaultPathVal                 string        `env:"BOWL_COMPUTE_VAULT_PATH"`
	VaultMasterKeyVal            string        `env:"BOWL_COMPUTE_VAULT_MASTER_KEY"`
	VaultMasterKeyFileVal        string        `env:"BOWL_COMPUTE_VAULT_MASTER_KEY_FILE"`
	MITMEnabledVal               bool          `env:"BOWL_COMPUTE_MITM_ENABLED" envDefault:"false"`
	HITLDefaultActionVal         string        `env:"BOWL_COMPUTE_HITL_DEFAULT_ACTION" envDefault:"deny"`
	HITLTimeoutVal               time.Duration `env:"BOWL_COMPUTE_HITL_TIMEOUT" envDefault:"30s"`
	PreviewEnabledVal            bool          `env:"BOWL_COMPUTE_PREVIEW_ENABLED" envDefault:"false"`
	PreviewListenAddrVal         string        `env:"BOWL_COMPUTE_PREVIEW_LISTEN_ADDR" envDefault:"127.0.0.1:9002"`
	PreviewDomainVal             string        `env:"BOWL_COMPUTE_PREVIEW_DOMAIN"`
	PreviewDefaultVisibilityVal  string        `env:"BOWL_COMPUTE_PREVIEW_DEFAULT_VISIBILITY" envDefault:"private"`
	TraceEnabledVal              bool          `env:"BOWL_COMPUTE_TRACE_ENABLED" envDefault:"false"`
	E2BEnabledVal                bool          `env:"BOWL_COMPUTE_E2B_ENABLED" envDefault:"false"`
	E2BPrefixVal                 string        `env:"BOWL_COMPUTE_E2B_PREFIX" envDefault:"/e2b/v1"`
	reapParsedFromEnv            bool          `env:"-"`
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

func (c ComputeConfig) NetworkEnabled() bool {
	return c.NetworkEnabledVal
}

func (c ComputeConfig) NetworkNetNS() string {
	trimmed := strings.TrimSpace(c.NetworkNetNSVal)
	if !c.reapParsedFromEnv && trimmed == "" {
		return DefaultComputeNetworkNetNS
	}
	return trimmed
}

func (c ComputeConfig) NetworkCIDR() string {
	trimmed := strings.TrimSpace(c.NetworkCIDRVal)
	if !c.reapParsedFromEnv && trimmed == "" {
		return DefaultComputeNetworkCIDR
	}
	return trimmed
}

func (c ComputeConfig) NetworkIPv6CIDR() string {
	trimmed := strings.TrimSpace(c.NetworkIPv6CIDRVal)
	if !c.reapParsedFromEnv && trimmed == "" {
		return DefaultComputeNetworkIPv6CIDR
	}
	return trimmed
}

func (c ComputeConfig) EgressUID() uint32 {
	if !c.reapParsedFromEnv && c.EgressUIDVal == 0 {
		return DefaultComputeEgressUID
	}
	return c.EgressUIDVal
}

func (c ComputeConfig) EgressGID() uint32 {
	if !c.reapParsedFromEnv && c.EgressGIDVal == 0 {
		return DefaultComputeEgressGID
	}
	return c.EgressGIDVal
}

func (c ComputeConfig) EgressDefaultBPS() uint64 {
	if !c.reapParsedFromEnv && c.EgressDefaultBPSVal == 0 {
		return DefaultComputeEgressDefaultBPS
	}
	return c.EgressDefaultBPSVal
}

func (c ComputeConfig) EgressMaxConnsPerSandbox() int {
	if !c.reapParsedFromEnv && c.EgressMaxConnsPerSandboxVal == 0 {
		return DefaultComputeEgressMaxConnsPerSandbox
	}
	return c.EgressMaxConnsPerSandboxVal
}

func (c ComputeConfig) EgressMaxDNSQPSPerSandbox() int {
	if !c.reapParsedFromEnv && c.EgressMaxDNSQPSPerSandboxVal == 0 {
		return DefaultComputeEgressMaxDNSQPSPerSandbox
	}
	return c.EgressMaxDNSQPSPerSandboxVal
}

func (c ComputeConfig) NetworkSlotCooldown() time.Duration {
	if !c.reapParsedFromEnv && c.NetworkSlotCooldownVal == 0 {
		return DefaultComputeNetworkSlotCooldown
	}
	return c.NetworkSlotCooldownVal
}

func (c ComputeConfig) VaultPath() string {
	return cleanOptionalPath(c.VaultPathVal)
}

func (c ComputeConfig) ResolvedVaultPath(dataDir string) string {
	if explicit := c.VaultPath(); explicit != "" {
		return explicit
	}
	base := strings.TrimSpace(dataDir)
	if base == "" {
		base = DefaultDataDir
	}
	return filepath.Join(filepath.Clean(base), DefaultComputeVaultFileName)
}

func (c ComputeConfig) VaultMasterKey() string {
	return strings.TrimSpace(c.VaultMasterKeyVal)
}

func (c ComputeConfig) VaultMasterKeyFile() string {
	return cleanOptionalPath(c.VaultMasterKeyFileVal)
}

func (c ComputeConfig) MITMEnabled() bool {
	return c.MITMEnabledVal
}

func (c ComputeConfig) HITLDefaultAction() string {
	trimmed := strings.ToLower(strings.TrimSpace(c.HITLDefaultActionVal))
	if !c.reapParsedFromEnv && trimmed == "" {
		return DefaultComputeHITLDefaultAction
	}
	return trimmed
}

func (c ComputeConfig) HITLTimeout() time.Duration {
	if !c.reapParsedFromEnv && c.HITLTimeoutVal == 0 {
		return DefaultComputeHITLTimeout
	}
	return c.HITLTimeoutVal
}

func (c ComputeConfig) PreviewEnabled() bool {
	return c.PreviewEnabledVal
}

func (c ComputeConfig) PreviewListenAddr() string {
	trimmed := strings.TrimSpace(c.PreviewListenAddrVal)
	if !c.reapParsedFromEnv && trimmed == "" {
		return DefaultComputePreviewListenAddr
	}
	return trimmed
}

func (c ComputeConfig) PreviewDomain() string {
	return strings.ToLower(strings.TrimSpace(c.PreviewDomainVal))
}

func (c ComputeConfig) PreviewDefaultVisibility() string {
	trimmed := strings.ToLower(strings.TrimSpace(c.PreviewDefaultVisibilityVal))
	if !c.reapParsedFromEnv && trimmed == "" {
		return DefaultComputePreviewDefaultVisibility
	}
	return trimmed
}

func (c ComputeConfig) TraceEnabled() bool {
	return c.TraceEnabledVal
}

func (c ComputeConfig) E2BEnabled() bool {
	return c.E2BEnabledVal
}

func (c ComputeConfig) E2BPrefix() string {
	raw := c.E2BPrefixVal
	if !c.reapParsedFromEnv && raw == "" {
		return DefaultComputeE2BPrefix
	}
	if raw == "" {
		return ""
	}
	normalized := strings.TrimRight(raw, "/")
	if normalized == "" {
		return raw
	}
	return normalized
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

func validateOptionalAbsPath(envName, raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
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

	if err := c.validateNetwork(); err != nil {
		return err
	}

	if err := c.validateSecurityAndPreview(); err != nil {
		return err
	}

	if err := c.validateE2B(); err != nil {
		return err
	}

	return nil
}

func validateNetNSName(raw string) error {
	if raw == "" {
		return errors.New("missing required BOWL_COMPUTE_NETWORK_NETNS: must not be empty")
	}
	if strings.Contains(raw, "\x00") {
		return fmt.Errorf("invalid BOWL_COMPUTE_NETWORK_NETNS %q: must not contain NUL bytes", raw)
	}
	if strings.Contains(raw, "/") || raw == "." || raw == ".." {
		return fmt.Errorf("invalid BOWL_COMPUTE_NETWORK_NETNS %q: must be a plain netns name without path separators", raw)
	}
	return nil
}

func (c ComputeConfig) validateNetwork() error {
	if !c.NetworkEnabled() {
		return nil
	}
	if err := validateNetNSName(c.NetworkNetNS()); err != nil {
		return err
	}

	v4Raw := c.NetworkCIDR()
	v4Prefix, err := netip.ParsePrefix(v4Raw)
	if err != nil || !v4Prefix.Addr().Is4() || v4Prefix.Bits() > 30 {
		return fmt.Errorf("invalid BOWL_COMPUTE_NETWORK_CIDR %q: must be a valid IPv4 CIDR with prefix length <= 30", v4Raw)
	}

	v6Raw := c.NetworkIPv6CIDR()
	v6Prefix, err := netip.ParsePrefix(v6Raw)
	if err != nil || !v6Prefix.Addr().Is6() || v6Prefix.Addr().Is4In6() || v6Prefix.Bits() > 126 {
		return fmt.Errorf("invalid BOWL_COMPUTE_NETWORK_IPV6_CIDR %q: must be a valid IPv6 CIDR with prefix length <= 126", v6Raw)
	}

	if c.EgressUID() == 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_EGRESS_UID %d: must be greater than 0", c.EgressUID())
	}
	if c.EgressGID() == 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_EGRESS_GID %d: must be greater than 0", c.EgressGID())
	}
	if c.EgressMaxConnsPerSandbox() <= 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_EGRESS_MAX_CONNS_PER_SANDBOX %d: must be positive", c.EgressMaxConnsPerSandbox())
	}
	if c.EgressMaxDNSQPSPerSandbox() <= 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_EGRESS_MAX_DNS_QPS_PER_SANDBOX %d: must be positive", c.EgressMaxDNSQPSPerSandbox())
	}
	if c.NetworkSlotCooldown() < 0 {
		return fmt.Errorf("invalid BOWL_COMPUTE_NETWORK_SLOT_COOLDOWN %s: must be non-negative", c.NetworkSlotCooldown())
	}
	return nil
}

func isValidDNSName(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	if strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") {
		return false
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if label == "" || len(label) > 63 {
			return false
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := range len(label) {
			ch := label[i]
			isLowerAlpha := ch >= 'a' && ch <= 'z'
			isDigit := ch >= '0' && ch <= '9'
			if !isLowerAlpha && !isDigit && ch != '-' {
				return false
			}
		}
	}
	return true
}

func validatePreviewListenAddr(raw string) error {
	if raw == "" {
		return errors.New("missing required BOWL_COMPUTE_PREVIEW_LISTEN_ADDR: must not be empty when BOWL_COMPUTE_PREVIEW_ENABLED is true")
	}
	if strings.Contains(raw, "\x00") {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_LISTEN_ADDR %q: must not contain NUL bytes", raw)
	}
	_, portStr, err := net.SplitHostPort(raw)
	if err != nil {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_LISTEN_ADDR %q: must be a valid host:port", raw)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_LISTEN_ADDR %q: port must be between 1 and 65535", raw)
	}
	return nil
}

func validatePreviewDomain(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("missing required BOWL_COMPUTE_PREVIEW_DOMAIN: must be set when BOWL_COMPUTE_PREVIEW_ENABLED is true")
	}
	if strings.Contains(trimmed, "\x00") {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_DOMAIN %q: must not contain NUL bytes", trimmed)
	}
	domain := strings.ToLower(trimmed)
	if _, err := netip.ParseAddr(strings.Trim(domain, "[]")); err == nil {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_DOMAIN %q: must not be an IP address", trimmed)
	}
	if domain == "localhost" || strings.HasSuffix(domain, ".localhost") {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_DOMAIN %q: must not be localhost", trimmed)
	}
	if !isValidDNSName(domain) {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_DOMAIN %q: must be a valid DNS domain name", trimmed)
	}
	etld1, err := publicsuffix.EffectiveTLDPlusOne(domain)
	if err != nil || etld1 == "" {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_DOMAIN %q: must be a registrable public-suffix domain", trimmed)
	}
	suffix, icann := publicsuffix.PublicSuffix(domain)
	if !icann && !strings.Contains(suffix, ".") {
		return fmt.Errorf("invalid BOWL_COMPUTE_PREVIEW_DOMAIN %q: must use a recognized public suffix", trimmed)
	}
	return nil
}

func (c ComputeConfig) validateSecurityAndPreview() error {
	if err := validateOptionalAbsPath("BOWL_COMPUTE_VAULT_PATH", c.VaultPathVal); err != nil {
		return err
	}
	if err := validateOptionalAbsPath("BOWL_COMPUTE_VAULT_MASTER_KEY_FILE", c.VaultMasterKeyFileVal); err != nil {
		return err
	}

	switch c.HITLDefaultAction() {
	case ComputeHITLActionDeny, ComputeHITLActionWait:
	default:
		return fmt.Errorf(
			"invalid BOWL_COMPUTE_HITL_DEFAULT_ACTION %q: must be one of %q, %q",
			c.HITLDefaultActionVal,
			ComputeHITLActionDeny,
			ComputeHITLActionWait,
		)
	}

	hitlTimeout := c.HITLTimeout()
	if hitlTimeout < MinComputeHITLTimeout || hitlTimeout > MaxComputeHITLTimeout {
		return fmt.Errorf(
			"invalid BOWL_COMPUTE_HITL_TIMEOUT %s: must be between %s and %s",
			hitlTimeout,
			MinComputeHITLTimeout,
			MaxComputeHITLTimeout,
		)
	}

	switch c.PreviewDefaultVisibility() {
	case ComputePreviewVisibilityPrivate, ComputePreviewVisibilityToken:
	default:
		return fmt.Errorf(
			"invalid BOWL_COMPUTE_PREVIEW_DEFAULT_VISIBILITY %q: must be one of %q, %q",
			c.PreviewDefaultVisibilityVal,
			ComputePreviewVisibilityPrivate,
			ComputePreviewVisibilityToken,
		)
	}

	if !c.PreviewEnabled() {
		return nil
	}

	if err := validatePreviewListenAddr(c.PreviewListenAddr()); err != nil {
		return err
	}
	return validatePreviewDomain(c.PreviewDomainVal)
}

func validateE2BPrefix(raw string) error {
	if raw == "" {
		return errors.New("missing required BOWL_COMPUTE_E2B_PREFIX: must start with '/'")
	}
	if strings.Contains(raw, "\x00") {
		return fmt.Errorf("invalid BOWL_COMPUTE_E2B_PREFIX %q: must not contain NUL bytes", raw)
	}
	for _, r := range raw {
		if unicode.IsSpace(r) {
			return fmt.Errorf("invalid BOWL_COMPUTE_E2B_PREFIX %q: must not contain whitespace", raw)
		}
	}
	if !strings.HasPrefix(raw, "/") {
		return fmt.Errorf("invalid BOWL_COMPUTE_E2B_PREFIX %q: must start with '/'", raw)
	}
	if strings.ContainsAny(raw, "?#\\") {
		return fmt.Errorf("invalid BOWL_COMPUTE_E2B_PREFIX %q: must not contain query, fragment, or backslash characters", raw)
	}
	normalized := strings.TrimRight(raw, "/")
	if normalized == "" {
		return fmt.Errorf("invalid BOWL_COMPUTE_E2B_PREFIX %q: must not be root '/'", raw)
	}
	if strings.Contains(normalized, "//") {
		return fmt.Errorf("invalid BOWL_COMPUTE_E2B_PREFIX %q: must not contain empty path segments", raw)
	}
	for seg := range strings.SplitSeq(strings.TrimPrefix(normalized, "/"), "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("invalid BOWL_COMPUTE_E2B_PREFIX %q: must not contain dot segments", raw)
		}
	}
	return nil
}

func (c ComputeConfig) validateE2B() error {
	if !c.E2BEnabled() && c.E2BPrefixVal == "" {
		return nil
	}
	raw := c.E2BPrefixVal
	if !c.reapParsedFromEnv && raw == "" {
		raw = DefaultComputeE2BPrefix
	}
	return validateE2BPrefix(raw)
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
		slog.Bool("network_enabled", c.NetworkEnabled()),
		slog.String("network_netns", c.NetworkNetNS()),
		slog.String("network_cidr", c.NetworkCIDR()),
		slog.String("network_ipv6_cidr", c.NetworkIPv6CIDR()),
		slog.Uint64("egress_uid", uint64(c.EgressUID())),
		slog.Uint64("egress_gid", uint64(c.EgressGID())),
		slog.Uint64("egress_default_bps", c.EgressDefaultBPS()),
		slog.Int("egress_max_conns_per_sandbox", c.EgressMaxConnsPerSandbox()),
		slog.Int("egress_max_dns_qps_per_sandbox", c.EgressMaxDNSQPSPerSandbox()),
		slog.Duration("network_slot_cooldown", c.NetworkSlotCooldown()),
		slog.String("vault_path", c.VaultPath()),
		slog.String("vault_master_key", redactCredential(c.VaultMasterKey())),
		slog.String("vault_master_key_file", c.VaultMasterKeyFile()),
		slog.Bool("mitm_enabled", c.MITMEnabled()),
		slog.String("hitl_default_action", c.HITLDefaultAction()),
		slog.Duration("hitl_timeout", c.HITLTimeout()),
		slog.Bool("preview_enabled", c.PreviewEnabled()),
		slog.String("preview_listen_addr", c.PreviewListenAddr()),
		slog.String("preview_domain", c.PreviewDomain()),
		slog.String("preview_default_visibility", c.PreviewDefaultVisibility()),
		slog.Bool("trace_enabled", c.TraceEnabled()),
		slog.Bool("e2b_enabled", c.E2BEnabled()),
		slog.String("e2b_prefix", c.E2BPrefix()),
	)
}
