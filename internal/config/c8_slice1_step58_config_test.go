package config_test

import (
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

func TestC8Step58_ComputeConfig_NetworkDefaultsOverridesAndLogValue(t *testing.T) {
	t.Run("EnabledWithNetworkDefaultsAndLogValue", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, validComputeEnv(dataDir))

		cfg, err := config.Load()
		require.NoError(t, err)
		require.False(t, cfg.Compute.NetworkEnabled())
		require.Equal(t, "bowl-data", config.DefaultComputeNetworkNetNS)
		require.Equal(t, "100.64.0.0/16", config.DefaultComputeNetworkCIDR)
		require.Equal(t, "fd00:b001:64::/64", config.DefaultComputeNetworkIPv6CIDR)
		require.Equal(t, uint32(65532), config.DefaultComputeEgressUID)
		require.Equal(t, uint32(65532), config.DefaultComputeEgressGID)
		require.Equal(t, uint64(12500000), config.DefaultComputeEgressDefaultBPS)
		require.Equal(t, 256, config.DefaultComputeEgressMaxConnsPerSandbox)
		require.Equal(t, 50, config.DefaultComputeEgressMaxDNSQPSPerSandbox)
		require.Equal(t, 5*time.Second, config.DefaultComputeNetworkSlotCooldown)

		require.Equal(t, "bowl-data", cfg.Compute.NetworkNetNS())
		require.Equal(t, "100.64.0.0/16", cfg.Compute.NetworkCIDR())
		require.Equal(t, "fd00:b001:64::/64", cfg.Compute.NetworkIPv6CIDR())
		require.Equal(t, uint32(65532), cfg.Compute.EgressUID())
		require.Equal(t, uint32(65532), cfg.Compute.EgressGID())
		require.Equal(t, uint64(12500000), cfg.Compute.EgressDefaultBPS())
		require.Equal(t, 256, cfg.Compute.EgressMaxConnsPerSandbox())
		require.Equal(t, 50, cfg.Compute.EgressMaxDNSQPSPerSandbox())
		require.Equal(t, 5*time.Second, cfg.Compute.NetworkSlotCooldown())

		attrs := cfg.Compute.LogValue().Group()
		gotAttrs := make(map[string]slog.Value, len(attrs))
		for _, a := range attrs {
			gotAttrs[a.Key] = a.Value
		}
		require.False(t, gotAttrs["network_enabled"].Bool())
		require.Equal(t, "bowl-data", gotAttrs["network_netns"].String())
		require.Equal(t, "100.64.0.0/16", gotAttrs["network_cidr"].String())
		require.Equal(t, "fd00:b001:64::/64", gotAttrs["network_ipv6_cidr"].String())
		require.Equal(t, uint64(65532), gotAttrs["egress_uid"].Uint64())
		require.Equal(t, uint64(65532), gotAttrs["egress_gid"].Uint64())
		require.Equal(t, uint64(12500000), gotAttrs["egress_default_bps"].Uint64())
		require.Equal(t, int64(256), gotAttrs["egress_max_conns_per_sandbox"].Int64())
		require.Equal(t, int64(50), gotAttrs["egress_max_dns_qps_per_sandbox"].Int64())
		require.Equal(t, 5*time.Second, gotAttrs["network_slot_cooldown"].Duration())
	})

	t.Run("CustomOverridesWithExplicitZeroBPSAndZeroCooldown", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		envMap := validComputeEnv(dataDir)
		envMap["BOWL_COMPUTE_NETWORK_ENABLED"] = "true"
		envMap["BOWL_COMPUTE_NETWORK_NETNS"] = "bowl-data-custom"
		envMap["BOWL_COMPUTE_NETWORK_CIDR"] = "100.64.10.0/24"
		envMap["BOWL_COMPUTE_NETWORK_IPV6_CIDR"] = "fd00:b001:64:1::/64"
		envMap["BOWL_COMPUTE_EGRESS_UID"] = "65001"
		envMap["BOWL_COMPUTE_EGRESS_GID"] = "65002"
		envMap["BOWL_COMPUTE_EGRESS_DEFAULT_BPS"] = "0"
		envMap["BOWL_COMPUTE_EGRESS_MAX_CONNS_PER_SANDBOX"] = "512"
		envMap["BOWL_COMPUTE_EGRESS_MAX_DNS_QPS_PER_SANDBOX"] = "100"
		envMap["BOWL_COMPUTE_NETWORK_SLOT_COOLDOWN"] = "0s"
		applyEnvOverrides(t, envMap)

		cfg, err := config.Load()
		require.NoError(t, err)
		require.True(t, cfg.Compute.NetworkEnabled())
		require.Equal(t, "bowl-data-custom", cfg.Compute.NetworkNetNS())
		require.Equal(t, "100.64.10.0/24", cfg.Compute.NetworkCIDR())
		require.Equal(t, "fd00:b001:64:1::/64", cfg.Compute.NetworkIPv6CIDR())
		require.Equal(t, uint32(65001), cfg.Compute.EgressUID())
		require.Equal(t, uint32(65002), cfg.Compute.EgressGID())
		require.Equal(t, uint64(0), cfg.Compute.EgressDefaultBPS())
		require.Equal(t, 512, cfg.Compute.EgressMaxConnsPerSandbox())
		require.Equal(t, 100, cfg.Compute.EgressMaxDNSQPSPerSandbox())
		require.Equal(t, time.Duration(0), cfg.Compute.NetworkSlotCooldown())
	})
}

func TestC8Step58_ComputeConfig_GivenInvalidNetworkKnobsWhenNetworkEnabled_ThenFailsClosed(t *testing.T) {
	cases := []struct {
		name      string
		mutateEnv func(map[string]string)
		wantErr   string
	}{
		{
			name: "BlankNetNS",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_NETNS"] = "   "
			},
			wantErr: "BOWL_COMPUTE_NETWORK_NETNS",
		},
		{
			name: "SlashInNetNS",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_NETNS"] = "bowl/data"
			},
			wantErr: "BOWL_COMPUTE_NETWORK_NETNS",
		},
		{
			name: "InvalidIPv4CIDR",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_CIDR"] = "not-a-cidr"
			},
			wantErr: "BOWL_COMPUTE_NETWORK_CIDR",
		},
		{
			name: "IPv6InIPv4CIDR",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_CIDR"] = "fd00:b001::/64"
			},
			wantErr: "BOWL_COMPUTE_NETWORK_CIDR",
		},
		{
			name: "TooSmallIPv4CIDR",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_CIDR"] = "100.64.0.0/31"
			},
			wantErr: "BOWL_COMPUTE_NETWORK_CIDR",
		},
		{
			name: "InvalidIPv6CIDR",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_IPV6_CIDR"] = "not-v6"
			},
			wantErr: "BOWL_COMPUTE_NETWORK_IPV6_CIDR",
		},
		{
			name: "IPv4InIPv6CIDR",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_IPV6_CIDR"] = "100.64.0.0/16"
			},
			wantErr: "BOWL_COMPUTE_NETWORK_IPV6_CIDR",
		},
		{
			name: "TooSmallIPv6CIDR",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_IPV6_CIDR"] = "fd00:b001::/127"
			},
			wantErr: "BOWL_COMPUTE_NETWORK_IPV6_CIDR",
		},
		{
			name: "ZeroEgressUID",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_EGRESS_UID"] = "0"
			},
			wantErr: "BOWL_COMPUTE_EGRESS_UID",
		},
		{
			name: "ZeroEgressGID",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_EGRESS_GID"] = "0"
			},
			wantErr: "BOWL_COMPUTE_EGRESS_GID",
		},
		{
			name: "ZeroMaxConns",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_EGRESS_MAX_CONNS_PER_SANDBOX"] = "0"
			},
			wantErr: "BOWL_COMPUTE_EGRESS_MAX_CONNS_PER_SANDBOX",
		},
		{
			name: "ZeroMaxDNSQPS",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_EGRESS_MAX_DNS_QPS_PER_SANDBOX"] = "0"
			},
			wantErr: "BOWL_COMPUTE_EGRESS_MAX_DNS_QPS_PER_SANDBOX",
		},
		{
			name: "NegativeSlotCooldown",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_NETWORK_SLOT_COOLDOWN"] = "-1s"
			},
			wantErr: "BOWL_COMPUTE_NETWORK_SLOT_COOLDOWN",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolateComputeConfigEnv(t)
			envMap := validComputeEnv(filepath.Join(t.TempDir(), "data"))
			envMap["BOWL_COMPUTE_NETWORK_ENABLED"] = "true"
			tc.mutateEnv(envMap)
			applyEnvOverrides(t, envMap)

			_, err := config.Load()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestC8Step58_ComputeConfig_GivenNetworkDisabledOrStorageOnly_ThenSkipsInvalidNetworkEnv(t *testing.T) {
	t.Run("ComputeEnabledWithNetworkDisabledIgnoresInvalidNetworkValues", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		envMap := validComputeEnv(filepath.Join(t.TempDir(), "data"))
		envMap["BOWL_COMPUTE_NETWORK_ENABLED"] = "false"
		envMap["BOWL_COMPUTE_NETWORK_NETNS"] = "bad/netns"
		envMap["BOWL_COMPUTE_NETWORK_CIDR"] = "not-a-cidr"
		envMap["BOWL_COMPUTE_NETWORK_IPV6_CIDR"] = "not-v6"
		envMap["BOWL_COMPUTE_EGRESS_UID"] = "0"
		envMap["BOWL_COMPUTE_EGRESS_GID"] = "0"
		envMap["BOWL_COMPUTE_EGRESS_MAX_CONNS_PER_SANDBOX"] = "0"
		envMap["BOWL_COMPUTE_EGRESS_MAX_DNS_QPS_PER_SANDBOX"] = "0"
		envMap["BOWL_COMPUTE_NETWORK_SLOT_COOLDOWN"] = "-5s"
		applyEnvOverrides(t, envMap)

		cfg, err := config.Load()
		require.NoError(t, err)
		require.True(t, cfg.Compute.Enabled())
		require.False(t, cfg.Compute.NetworkEnabled())
	})

	t.Run("StorageOnlySkipsUnparseableNetworkEnv", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"BOWL_COMPUTE_ENABLED":                        "true",
			"BOWL_COMPUTE_NETWORK_ENABLED":                "not-a-bool",
			"BOWL_COMPUTE_EGRESS_UID":                     "not-a-uint",
			"BOWL_COMPUTE_EGRESS_GID":                     "not-a-uint",
			"BOWL_COMPUTE_EGRESS_DEFAULT_BPS":             "not-a-uint",
			"BOWL_COMPUTE_EGRESS_MAX_CONNS_PER_SANDBOX":   "not-an-int",
			"BOWL_COMPUTE_EGRESS_MAX_DNS_QPS_PER_SANDBOX": "not-an-int",
			"BOWL_COMPUTE_NETWORK_SLOT_COOLDOWN":          "not-a-duration",
		})

		cfg, err := config.LoadWithOptions(config.LoadOptions{StorageOnly: true})
		require.NoError(t, err)
		require.False(t, cfg.Compute.Enabled())
		require.False(t, cfg.Compute.NetworkEnabled())
	})
}

func TestC8Step58_ComputeConfig_GivenDirectStructLiteralWithNetworkEnabled_ThenValidatesWithSafeDefaults(t *testing.T) {
	cfg := config.ComputeConfig{
		EnabledVal:        true,
		NetworkEnabledVal: true,
		FirecrackerBinVal: "/usr/bin/firecracker",
		JailerBinVal:      "/usr/bin/jailer",
		KernelPathVal:     "/var/lib/bowl/vmlinux",
		BaseEROFSPathVal:  "/var/lib/bowl/base.erofs",
		ChrootBaseDirVal:  "/var/lib/bowl/jailer",
		ParentCgroupVal:   "bowl",
		UIDPoolStartVal:   100000,
		UIDPoolEndVal:     100010,
		BaseMountModeVal:  config.ComputeBaseMountModeVirtioPmem,
		CPUTemplateVal:    config.ComputeCPUTemplateAuto,
		DefaultVCPUsVal:   2,
		DefaultMemMiBVal:  512,
		StateDirVal:       "/var/lib/bowl/compute-state",
	}
	require.NoError(t, cfg.Validate())
	require.Equal(t, "bowl-data", cfg.NetworkNetNS())
	require.Equal(t, "100.64.0.0/16", cfg.NetworkCIDR())
	require.Equal(t, "fd00:b001:64::/64", cfg.NetworkIPv6CIDR())
	require.Equal(t, uint32(65532), cfg.EgressUID())
	require.Equal(t, uint32(65532), cfg.EgressGID())
	require.Equal(t, uint64(12500000), cfg.EgressDefaultBPS())
	require.Equal(t, 256, cfg.EgressMaxConnsPerSandbox())
	require.Equal(t, 50, cfg.EgressMaxDNSQPSPerSandbox())
	require.Equal(t, 5*time.Second, cfg.NetworkSlotCooldown())
}
