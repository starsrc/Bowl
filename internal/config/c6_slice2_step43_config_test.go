package config_test

import (
	"log/slog"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

func TestC6Step43_ComputeConfig_DefaultsOverridesLogValueAndNoC7Knobs(t *testing.T) {
	t.Run("DisabledResolvesDefaultSnapshotDir", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, map[string]string{
			"DATA_DIR": dataDir,
		})

		cfg, err := config.Load()
		require.NoError(t, err)
		require.False(t, cfg.Compute.Enabled())
		require.Equal(t, filepath.Join(dataDir, "compute-snapshots"), cfg.Compute.ResolvedSnapshotDir(cfg.Meta.DataDir()))
		require.Equal(t, filepath.Join(config.DefaultDataDir, "compute-snapshots"), (config.ComputeConfig{}).ResolvedSnapshotDir(""))
	})

	t.Run("EnabledAppliesC6DefaultsAndLogValue", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, validComputeEnv(dataDir))

		cfg, err := config.Load()
		require.NoError(t, err)
		require.Equal(t, filepath.Join(dataDir, "compute-snapshots"), cfg.Compute.SnapshotDir())
		require.Equal(t, filepath.Join(dataDir, "compute-snapshots"), cfg.Compute.ResolvedSnapshotDir(cfg.Meta.DataDir()))
		require.Equal(t, uint64(67108864), config.DefaultComputeREAPMaxBytes)
		require.Equal(t, uint64(268435456), config.DefaultComputeREAPGlobalMaxBytes)
		require.Equal(t, uint64(67108864), cfg.Compute.REAPMaxBytes())
		require.Equal(t, uint64(268435456), cfg.Compute.REAPGlobalMaxBytes())
		require.Equal(t, "uffd", cfg.Compute.RestoreBackend())

		attrs := cfg.Compute.LogValue().Group()
		gotAttrs := make(map[string]slog.Value, len(attrs))
		for _, a := range attrs {
			gotAttrs[a.Key] = a.Value
		}
		require.Equal(t, filepath.Join(dataDir, "compute-snapshots"), gotAttrs["snapshot_dir"].String())
		require.Equal(t, uint64(67108864), gotAttrs["reap_max_bytes"].Uint64())
		require.Equal(t, uint64(268435456), gotAttrs["reap_global_max_bytes"].Uint64())
		require.Equal(t, "uffd", gotAttrs["restore_backend"].String())
	})

	t.Run("CustomOverridesAndEqualGlobalCap", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		customSnapDir := filepath.Join(t.TempDir(), "custom-snapshots")
		envMap := validComputeEnv(dataDir)
		envMap["BOWL_COMPUTE_SNAPSHOT_DIR"] = customSnapDir
		envMap["BOWL_COMPUTE_REAP_MAX_BYTES"] = "33554432"
		envMap["BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES"] = "33554432"
		envMap["BOWL_COMPUTE_RESTORE_BACKEND"] = "file"
		applyEnvOverrides(t, envMap)

		cfg, err := config.Load()
		require.NoError(t, err)
		require.Equal(t, customSnapDir, cfg.Compute.SnapshotDir())
		require.Equal(t, customSnapDir, cfg.Compute.ResolvedSnapshotDir(dataDir))
		require.Equal(t, uint64(33554432), cfg.Compute.REAPMaxBytes())
		require.Equal(t, uint64(33554432), cfg.Compute.REAPGlobalMaxBytes())
		require.Equal(t, "file", cfg.Compute.RestoreBackend())
	})

	t.Run("NoUnconsumedC7Knobs", func(t *testing.T) {
		typ := reflect.TypeFor[config.ComputeConfig]()
		for field := range typ.Fields() {
			envTag := strings.ToUpper(field.Tag.Get("env"))
			require.NotContains(t, envTag, "FORK_MANY")
			require.NotContains(t, envTag, "IDLE")
			require.NotContains(t, envTag, "GRACE")
		}
	})
}

func TestC6Step43_ComputeConfig_GivenInvalidC6KnobsWhenEnabled_ThenFailsClosed(t *testing.T) {
	cases := []struct {
		name      string
		mutateEnv func(map[string]string)
		wantErr   string
	}{
		{
			name: "RelativeSnapshotDir",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_SNAPSHOT_DIR"] = "relative/snapshots"
			},
			wantErr: "BOWL_COMPUTE_SNAPSHOT_DIR",
		},
		{
			name: "ZeroREAPMaxBytes",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_REAP_MAX_BYTES"] = "0"
			},
			wantErr: "BOWL_COMPUTE_REAP_MAX_BYTES",
		},
		{
			name: "BothREAPCapsZero",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_REAP_MAX_BYTES"] = "0"
				m["BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES"] = "0"
			},
			wantErr: "BOWL_COMPUTE_REAP_MAX_BYTES",
		},
		{
			name: "GlobalREAPSmallerThanPerVM",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_REAP_MAX_BYTES"] = "134217728"
				m["BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES"] = "67108864"
			},
			wantErr: "BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES",
		},
		{
			name: "InvalidRestoreBackend",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_RESTORE_BACKEND"] = "mmap"
			},
			wantErr: "BOWL_COMPUTE_RESTORE_BACKEND",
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

func TestC6Step43_ComputeConfig_GivenStorageOnlyWithInvalidC6Env_ThenSkipsComputeParsing(t *testing.T) {
	isolateComputeConfigEnv(t)
	applyEnvOverrides(t, map[string]string{
		"BOWL_COMPUTE_ENABLED":               "true",
		"BOWL_COMPUTE_SNAPSHOT_DIR":          "relative/path",
		"BOWL_COMPUTE_REAP_MAX_BYTES":        "not-a-uint",
		"BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES": "not-a-uint",
		"BOWL_COMPUTE_RESTORE_BACKEND":       "bogus",
	})

	cfg, err := config.LoadWithOptions(config.LoadOptions{StorageOnly: true})
	require.NoError(t, err)
	require.False(t, cfg.Compute.Enabled())
}

func TestC6Step43_ComputeConfig_GivenDirectStructLiteralWithoutC6Fields_ThenValidatesWithSafeDefaults(t *testing.T) {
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
	require.Equal(t, uint64(67108864), cfg.REAPMaxBytes())
	require.Equal(t, uint64(268435456), cfg.REAPGlobalMaxBytes())
	require.Equal(t, "uffd", cfg.RestoreBackend())
}
