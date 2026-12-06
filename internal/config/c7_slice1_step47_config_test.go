package config_test

import (
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

func TestC7Step47_ComputeConfig_DefaultsOverridesExplicitZeroIdleAndLogValue(t *testing.T) {
	t.Run("EnabledAppliesC7DefaultsAndLogValue", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, validComputeEnv(dataDir))

		cfg, err := config.Load()
		require.NoError(t, err)
		require.Equal(t, 16, config.DefaultComputeMaxForkFanout)
		require.Equal(t, 32, config.HardMaxComputeForkFanout)
		require.Equal(t, 5*time.Minute, config.DefaultComputeIdleTimeout)
		require.Equal(t, 8, config.DefaultComputeMaxDiffChainDepth)
		require.Equal(t, 16, cfg.Compute.MaxForkFanout())
		require.Equal(t, 5*time.Minute, cfg.Compute.IdleTimeout())
		require.Equal(t, 8, cfg.Compute.MaxDiffChainDepth())
		require.False(t, cfg.Compute.AutoCheckpoint())

		attrs := cfg.Compute.LogValue().Group()
		gotAttrs := make(map[string]slog.Value, len(attrs))
		for _, a := range attrs {
			gotAttrs[a.Key] = a.Value
		}
		require.Contains(t, gotAttrs, "max_fork_fanout")
		require.Contains(t, gotAttrs, "idle_timeout")
		require.Contains(t, gotAttrs, "max_diff_chain_depth")
		require.Contains(t, gotAttrs, "auto_checkpoint")
		require.Equal(t, int64(16), gotAttrs["max_fork_fanout"].Int64())
		require.Equal(t, 5*time.Minute, gotAttrs["idle_timeout"].Duration())
		require.Equal(t, int64(8), gotAttrs["max_diff_chain_depth"].Int64())
		require.False(t, gotAttrs["auto_checkpoint"].Bool())
	})

	t.Run("CustomOverridesAndExplicitZeroIdleTimeoutDisablesIdleHibernate", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		envMap := validComputeEnv(dataDir)
		envMap["BOWL_COMPUTE_MAX_FORK_FANOUT"] = "32"
		envMap["BOWL_COMPUTE_IDLE_TIMEOUT"] = "0s"
		envMap["BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH"] = "12"
		envMap["BOWL_COMPUTE_AUTO_CHECKPOINT"] = "true"
		applyEnvOverrides(t, envMap)

		cfg, err := config.Load()
		require.NoError(t, err)
		require.Equal(t, 32, cfg.Compute.MaxForkFanout())
		require.Equal(t, time.Duration(0), cfg.Compute.IdleTimeout())
		require.Equal(t, 12, cfg.Compute.MaxDiffChainDepth())
		require.True(t, cfg.Compute.AutoCheckpoint())
	})
}

func TestC7Step47_ComputeConfig_GivenInvalidC7KnobsWhenEnabled_ThenFailsClosed(t *testing.T) {
	cases := []struct {
		name      string
		mutateEnv func(map[string]string)
		wantErr   string
	}{
		{
			name: "ZeroMaxForkFanout",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_MAX_FORK_FANOUT"] = "0"
			},
			wantErr: "BOWL_COMPUTE_MAX_FORK_FANOUT",
		},
		{
			name: "NegativeMaxForkFanout",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_MAX_FORK_FANOUT"] = "-2"
			},
			wantErr: "BOWL_COMPUTE_MAX_FORK_FANOUT",
		},
		{
			name: "MaxForkFanoutExceedsHardCap",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_MAX_FORK_FANOUT"] = "33"
			},
			wantErr: "BOWL_COMPUTE_MAX_FORK_FANOUT",
		},
		{
			name: "NegativeIdleTimeout",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_IDLE_TIMEOUT"] = "-1s"
			},
			wantErr: "BOWL_COMPUTE_IDLE_TIMEOUT",
		},
		{
			name: "ZeroMaxDiffChainDepth",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH"] = "0"
			},
			wantErr: "BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH",
		},
		{
			name: "NegativeMaxDiffChainDepth",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH"] = "-3"
			},
			wantErr: "BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolateComputeConfigEnv(t)
			envMap := validComputeEnv(filepath.Join(t.TempDir(), "data"))
			tc.mutateEnv(envMap)
			applyEnvOverrides(t, envMap)

			_, err := config.Load()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestC7Step47_ComputeConfig_GivenStorageOnlyWithInvalidC7Env_ThenSkipsComputeParsing(t *testing.T) {
	isolateComputeConfigEnv(t)
	applyEnvOverrides(t, map[string]string{
		"BOWL_COMPUTE_ENABLED":              "true",
		"BOWL_COMPUTE_MAX_FORK_FANOUT":      "not-an-int",
		"BOWL_COMPUTE_IDLE_TIMEOUT":         "not-a-duration",
		"BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH": "not-an-int",
		"BOWL_COMPUTE_AUTO_CHECKPOINT":      "not-a-bool",
	})

	cfg, err := config.LoadWithOptions(config.LoadOptions{StorageOnly: true})
	require.NoError(t, err)
	require.False(t, cfg.Compute.Enabled())
}

func TestC7Step47_ComputeConfig_GivenDirectStructLiteralWithoutC7Fields_ThenValidatesWithSafeDefaults(t *testing.T) {
	cfg := config.ComputeConfig{
		EnabledVal:        true,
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
	require.Equal(t, 16, cfg.MaxForkFanout())
	require.Equal(t, 5*time.Minute, cfg.IdleTimeout())
	require.Equal(t, 8, cfg.MaxDiffChainDepth())
	require.False(t, cfg.AutoCheckpoint())
}
