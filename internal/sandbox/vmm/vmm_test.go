package vmm

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func TestHasBootArgKey(t *testing.T) {
	tests := []struct {
		name     string
		bootArgs string
		key      string
		want     bool
	}{
		{
			name:     "empty",
			bootArgs: "",
			key:      "ip",
			want:     false,
		},
		{
			name:     "exact_start",
			bootArgs: "ip=dhcp console=ttyS0",
			key:      "ip",
			want:     true,
		},
		{
			name:     "exact_middle_tabs",
			bootArgs: "console=ttyS0\t\tip=10.0.0.2\troot=/dev/vda",
			key:      "ip",
			want:     true,
		},
		{
			name:     "prefix_collision_rejected",
			bootArgs: "myip=1.2.3.4 ipv6.disable=1",
			key:      "ip",
			want:     false,
		},
		{
			name:     "key_without_equals",
			bootArgs: "console=ttyS0 ip",
			key:      "ip",
			want:     false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasBootArgKey(tc.bootArgs, tc.key); got != tc.want {
				t.Errorf("hasBootArgKey(%q, %q) = %v, want %v", tc.bootArgs, tc.key, got, tc.want)
			}
		})
	}
}

func TestStartConfigNormalize(t *testing.T) {
	const wantIPArg = "ip=10.200.0.2::10.200.0.1:255.255.255.252::eth0:off"

	tests := []struct {
		name            string
		cfg             StartConfig
		defaultKernel   string
		defaultBootArgs string
		check           func(t *testing.T, got StartConfig)
	}{
		{
			name: "defaults_rw_with_fast_panic",
			cfg: StartConfig{
				SandboxID: "sb-rw",
				WorkDir:   "/tmp/sb-rw",
			},
			defaultKernel: "/boot/vmlinux",
			check: func(t *testing.T, got StartConfig) {
				if got.VCPUCount != defaultVCPUCount {
					t.Errorf("VCPUCount = %d, want %d", got.VCPUCount, defaultVCPUCount)
				}
				if got.MemSizeMiB != defaultMemSizeMiB {
					t.Errorf("MemSizeMiB = %d, want %d", got.MemSizeMiB, defaultMemSizeMiB)
				}
				if got.KernelImagePath != "/boot/vmlinux" {
					t.Errorf("KernelImagePath = %q, want %q", got.KernelImagePath, "/boot/vmlinux")
				}
				if !strings.Contains(got.KernelBootArgs, "panic=-1") || !strings.HasSuffix(got.KernelBootArgs, " rw") {
					t.Errorf("KernelBootArgs = %q, want panic=-1 and rw suffix", got.KernelBootArgs)
				}
				if got.VsockCID != minGuestVsockCID {
					t.Errorf("VsockCID = %d, want %d", got.VsockCID, minGuestVsockCID)
				}
				wantVsock := filepath.Join("/tmp/sb-rw", defaultVsockFilename)
				if got.VsockUDSPath != wantVsock {
					t.Errorf("VsockUDSPath = %q, want %q", got.VsockUDSPath, wantVsock)
				}
				if got.AgentPort != agentproto.DefaultPort {
					t.Errorf("AgentPort = %d, want %d", got.AgentPort, agentproto.DefaultPort)
				}
			},
		},
		{
			name: "defaults_ro_with_fast_panic",
			cfg: StartConfig{
				SandboxID:      "sb-ro",
				RootfsReadOnly: true,
			},
			defaultKernel: "/boot/vmlinux",
			check: func(t *testing.T, got StartConfig) {
				if !strings.Contains(got.KernelBootArgs, "panic=-1") || !strings.HasSuffix(got.KernelBootArgs, " ro") {
					t.Errorf("KernelBootArgs = %q, want panic=-1 and ro suffix", got.KernelBootArgs)
				}
				if got.VsockUDSPath != "" {
					t.Errorf("VsockUDSPath = %q, want empty when WorkDir is empty", got.VsockUDSPath)
				}
			},
		},
		{
			name: "default_boot_args_overrides_readonly",
			cfg: StartConfig{
				SandboxID:      "sb-override",
				RootfsReadOnly: true,
			},
			defaultBootArgs: "custom=1",
			check: func(t *testing.T, got StartConfig) {
				if got.KernelBootArgs != "custom=1" {
					t.Errorf("KernelBootArgs = %q, want %q", got.KernelBootArgs, "custom=1")
				}
			},
		},
		{
			name: "boot_ip_injected_when_tap_configured",
			cfg: StartConfig{
				TapDeviceName: "btap0",
				GuestIP:       "10.200.0.2",
				HostIP:        "10.200.0.1",
			},
			check: func(t *testing.T, got StartConfig) {
				if !strings.Contains(got.KernelBootArgs, wantIPArg) {
					t.Errorf("KernelBootArgs = %q, want substring %q", got.KernelBootArgs, wantIPArg)
				}
			},
		},
		{
			name: "existing_ip_not_duplicated",
			cfg: StartConfig{
				TapDeviceName:  "btap0",
				GuestIP:        "10.200.0.2",
				HostIP:         "10.200.0.1",
				KernelBootArgs: "console=ttyS0 ip=dhcp",
			},
			check: func(t *testing.T, got StartConfig) {
				if count := strings.Count(got.KernelBootArgs, "ip="); count != 1 {
					t.Errorf("count(ip=) in %q = %d, want 1", got.KernelBootArgs, count)
				}
			},
		},
		{
			name: "whitespace_default_boot_args_no_leading_space",
			cfg: StartConfig{
				TapDeviceName: "btap0",
				GuestIP:       "10.200.0.2",
				HostIP:        "10.200.0.1",
			},
			defaultBootArgs: "   ",
			check: func(t *testing.T, got StartConfig) {
				if got.KernelBootArgs != wantIPArg {
					t.Errorf("KernelBootArgs = %q, want %q", got.KernelBootArgs, wantIPArg)
				}
			},
		},
		{
			name: "reserved_cid_clamped_and_custom_preserved",
			cfg: StartConfig{
				VCPUCount:  4,
				MemSizeMiB: 1024,
				VsockCID:   2,
				AgentPort:  9999,
			},
			check: func(t *testing.T, got StartConfig) {
				if got.VCPUCount != 4 {
					t.Errorf("VCPUCount = %d, want 4", got.VCPUCount)
				}
				if got.MemSizeMiB != 1024 {
					t.Errorf("MemSizeMiB = %d, want 1024", got.MemSizeMiB)
				}
				if got.VsockCID != minGuestVsockCID {
					t.Errorf("VsockCID = %d, want %d", got.VsockCID, minGuestVsockCID)
				}
				if got.AgentPort != 9999 {
					t.Errorf("AgentPort = %d, want 9999", got.AgentPort)
				}
			},
		},
		{
			name: "valid_cid_preserved",
			cfg: StartConfig{
				VsockCID: 42,
			},
			check: func(t *testing.T, got StartConfig) {
				if got.VsockCID != 42 {
					t.Errorf("VsockCID = %d, want 42", got.VsockCID)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.cfg.Normalize(tc.defaultKernel, tc.defaultBootArgs)
			tc.check(t, got)
		})
	}
}
