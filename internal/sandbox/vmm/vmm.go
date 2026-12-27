package vmm

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"strings"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

const (
	defaultVCPUCount          = 1
	defaultMemSizeMiB         = 256
	minGuestVsockCID          = 3
	defaultVsockFilename      = "vsock.sock"
	defaultKernelBootArgsBase = "console=ttyS0 reboot=k panic=-1 pci=off root=/dev/vda"
	defaultTapNetmask         = "255.255.255.252"
	defaultGuestNetIface      = "eth0"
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

type RuntimePaths struct {
	UseJailer       bool
	GID             int
	ChrootDir       string
	HostRootfsSock  string
	HostVsockPath   string
	GuestVsockPath  string
	HostAPISockPath string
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

func (c StartConfig) Normalize(defaultKernel, defaultBootArgs string) StartConfig {
	if c.VCPUCount <= 0 {
		c.VCPUCount = defaultVCPUCount
	}
	if c.MemSizeMiB <= 0 {
		c.MemSizeMiB = defaultMemSizeMiB
	}
	if c.KernelImagePath == "" {
		c.KernelImagePath = defaultKernel
	}
	if c.KernelBootArgs == "" {
		switch {
		case defaultBootArgs != "":
			c.KernelBootArgs = defaultBootArgs
		case c.RootfsReadOnly:
			c.KernelBootArgs = defaultKernelBootArgsBase + " ro"
		default:
			c.KernelBootArgs = defaultKernelBootArgsBase + " rw"
		}
	}
	if c.TapDeviceName != "" && c.GuestIP != "" && c.HostIP != "" && !hasBootArgKey(c.KernelBootArgs, "ip") {
		ipArg := "ip=" + c.GuestIP + "::" + c.HostIP + ":" + defaultTapNetmask + "::" + defaultGuestNetIface + ":off"
		base := strings.TrimSpace(c.KernelBootArgs)
		if base == "" {
			c.KernelBootArgs = ipArg
		} else {
			c.KernelBootArgs = base + " " + ipArg
		}
	}
	if c.VsockCID < minGuestVsockCID {
		c.VsockCID = minGuestVsockCID
	}
	if c.VsockUDSPath == "" && c.WorkDir != "" {
		c.VsockUDSPath = filepath.Join(c.WorkDir, defaultVsockFilename)
	}
	if c.AgentPort == 0 {
		c.AgentPort = agentproto.DefaultPort
	}
	return c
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
