package vmm

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"strings"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

var (
	ErrNilContext      = errors.New("vmm: nil context")
	ErrInvalidConfig   = errors.New("vmm: invalid config")
	ErrVMStopped       = errors.New("vmm: vm stopped")
	ErrAPIFailed       = errors.New("vmm: api request failed")
	ErrHandshakeFailed = errors.New("vmm: vsock handshake failed")
)

type Driver interface {
	Start(ctx context.Context, cfg StartConfig) (VM, error)
}

type VM interface {
	DialGuest(ctx context.Context, port uint32) (net.Conn, error)
	Stop(ctx context.Context) error
}

type TokenBucket struct {
	Size         int64 `json:"size"`
	OneTimeBurst int64 `json:"one_time_burst,omitempty"`
	RefillTimeMs int64 `json:"refill_time"`
}

type RateLimiterConfig struct {
	Bandwidth *TokenBucket `json:"bandwidth,omitempty"`
	Ops       *TokenBucket `json:"ops,omitempty"`
}

type StartConfig struct {
	SandboxID         string
	WorkDir           string
	VCPUCount         int
	MemSizeMiB        int
	KernelImagePath   string
	KernelBootArgs    string
	RootfsVhostSocket string
	RootfsReadOnly    bool
	TapDeviceName     string
	GuestMAC          string
	GuestIP           string
	HostIP            string
	VsockCID          uint32
	VsockUDSPath      string
	AgentPort         uint32
}

func hasBootArgKey(bootArgs, key string) bool {
	prefix := key + "="
	for tok := range strings.FieldsSeq(bootArgs) {
		if strings.HasPrefix(tok, prefix) {
			return true
		}
	}
	return false
}

func normalizeConfig(cfg StartConfig, defaultKernel, defaultBootArgs string) StartConfig {
	if cfg.VCPUCount <= 0 {
		cfg.VCPUCount = 1
	}
	if cfg.MemSizeMiB <= 0 {
		cfg.MemSizeMiB = 256
	}
	if cfg.KernelImagePath == "" {
		cfg.KernelImagePath = defaultKernel
	}
	if cfg.KernelBootArgs == "" {
		if defaultBootArgs != "" {
			cfg.KernelBootArgs = defaultBootArgs
		} else if cfg.RootfsReadOnly {
			cfg.KernelBootArgs = "console=ttyS0 reboot=k panic=-1 pci=off root=/dev/vda ro"
		} else {
			cfg.KernelBootArgs = "console=ttyS0 reboot=k panic=-1 pci=off root=/dev/vda rw"
		}
	}
	if cfg.TapDeviceName != "" && cfg.GuestIP != "" && cfg.HostIP != "" && !hasBootArgKey(cfg.KernelBootArgs, "ip") {
		cfg.KernelBootArgs = strings.TrimSpace(cfg.KernelBootArgs) + " ip=" + cfg.GuestIP + "::" + cfg.HostIP + ":255.255.255.252::eth0:off"
	}
	if cfg.VsockCID < 3 {
		cfg.VsockCID = 3
	}
	if cfg.VsockUDSPath == "" && cfg.WorkDir != "" {
		cfg.VsockUDSPath = filepath.Join(cfg.WorkDir, "vsock.sock")
	}
	if cfg.AgentPort == 0 {
		cfg.AgentPort = agentproto.DefaultPort
	}
	return cfg
}
