package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

var computeEnvKeys = []string{
	"BOWL_COMPUTE_ENABLED",
	"BOWL_COMPUTE_FIRECRACKER_BIN",
	"BOWL_COMPUTE_JAILER_BIN",
	"BOWL_COMPUTE_KERNEL_PATH",
	"BOWL_COMPUTE_BASE_EROFS_PATH",
	"BOWL_COMPUTE_CHROOT_BASE_DIR",
	"BOWL_COMPUTE_PARENT_CGROUP",
	"BOWL_COMPUTE_UID_POOL_START",
	"BOWL_COMPUTE_UID_POOL_END",
	"BOWL_COMPUTE_BASE_MOUNT_MODE",
	"BOWL_COMPUTE_CPU_TEMPLATE",
	"BOWL_COMPUTE_DEFAULT_VCPUS",
	"BOWL_COMPUTE_DEFAULT_MEM_MIB",
	"BOWL_COMPUTE_STATE_DIR",
	"BOWL_COMPUTE_SNAPSHOT_DIR",
	"BOWL_COMPUTE_REAP_MAX_BYTES",
	"BOWL_COMPUTE_REAP_GLOBAL_MAX_BYTES",
	"BOWL_COMPUTE_RESTORE_BACKEND",
	"BOWL_COMPUTE_MAX_FORK_FANOUT",
	"BOWL_COMPUTE_IDLE_TIMEOUT",
	"BOWL_COMPUTE_MAX_DIFF_CHAIN_DEPTH",
	"BOWL_COMPUTE_AUTO_CHECKPOINT",
	"BOWL_COMPUTE_NETWORK_ENABLED",
	"BOWL_COMPUTE_NETWORK_NETNS",
	"BOWL_COMPUTE_NETWORK_CIDR",
	"BOWL_COMPUTE_NETWORK_IPV6_CIDR",
	"BOWL_COMPUTE_EGRESS_UID",
	"BOWL_COMPUTE_EGRESS_GID",
	"BOWL_COMPUTE_EGRESS_DEFAULT_BPS",
	"BOWL_COMPUTE_EGRESS_MAX_CONNS_PER_SANDBOX",
	"BOWL_COMPUTE_EGRESS_MAX_DNS_QPS_PER_SANDBOX",
	"BOWL_COMPUTE_NETWORK_SLOT_COOLDOWN",
	"BOWL_COMPUTE_VAULT_PATH",
	"BOWL_COMPUTE_VAULT_MASTER_KEY",
	"BOWL_COMPUTE_VAULT_MASTER_KEY_FILE",
	"BOWL_COMPUTE_MITM_ENABLED",
	"BOWL_COMPUTE_HITL_DEFAULT_ACTION",
	"BOWL_COMPUTE_HITL_TIMEOUT",
	"BOWL_COMPUTE_PREVIEW_ENABLED",
	"BOWL_COMPUTE_PREVIEW_LISTEN_ADDR",
	"BOWL_COMPUTE_PREVIEW_DOMAIN",
	"BOWL_COMPUTE_PREVIEW_DEFAULT_VISIBILITY",
	"BOWL_COMPUTE_TRACE_ENABLED",
	"BOWL_COMPUTE_E2B_ENABLED",
	"BOWL_COMPUTE_E2B_PREFIX",
}

func isolateComputeConfigEnv(t *testing.T) {
	t.Helper()
	isolateConfigEnvWithAuth(t)
	for _, key := range computeEnvKeys {
		t.Setenv(key, "")
		require.NoError(t, os.Unsetenv(key))
	}
}

func validComputeEnv(dataDir string) map[string]string {
	return map[string]string{
		"DATA_DIR":                     dataDir,
		"BOWL_COMPUTE_ENABLED":         "true",
		"BOWL_COMPUTE_FIRECRACKER_BIN": "/usr/bin/firecracker",
		"BOWL_COMPUTE_JAILER_BIN":      "/usr/bin/jailer",
		"BOWL_COMPUTE_KERNEL_PATH":     "/var/lib/bowl/vmlinux",
		"BOWL_COMPUTE_BASE_EROFS_PATH": "/var/lib/bowl/base.erofs",
		"BOWL_COMPUTE_CHROOT_BASE_DIR": "/var/lib/bowl/jailer",
	}
}

func TestC4Step22_ComputeConfig_DefaultsDisabledAndResolvesDefaultsWhenEnabled(t *testing.T) {
	t.Run("DisabledByDefault", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, map[string]string{
			"DATA_DIR": dataDir,
		})

		cfg, err := config.Load()
		require.NoError(t, err)
		require.False(t, cfg.Compute.Enabled())
		require.Equal(t, filepath.Join(dataDir, "compute-state"), cfg.Compute.ResolvedStateDir(cfg.Meta.DataDir()))
	})

	t.Run("ValidEnabledConfigAppliesDefaults", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, validComputeEnv(dataDir))

		cfg, err := config.Load()
		require.NoError(t, err)
		require.True(t, cfg.Compute.Enabled())
		require.Equal(t, "/usr/bin/firecracker", cfg.Compute.FirecrackerBin())
		require.Equal(t, "/usr/bin/jailer", cfg.Compute.JailerBin())
		require.Equal(t, "/var/lib/bowl/vmlinux", cfg.Compute.KernelPath())
		require.Equal(t, "/var/lib/bowl/base.erofs", cfg.Compute.BaseEROFSPath())
		require.Equal(t, "/var/lib/bowl/jailer", cfg.Compute.ChrootBaseDir())
		require.Equal(t, "bowl", cfg.Compute.ParentCgroup())
		require.Equal(t, uint32(100000), cfg.Compute.UIDPoolStart())
		require.Equal(t, uint32(165535), cfg.Compute.UIDPoolEnd())
		require.Equal(t, "virtio-pmem", cfg.Compute.BaseMountMode())
		require.Equal(t, "auto", cfg.Compute.CPUTemplate())
		require.Equal(t, 2, cfg.Compute.DefaultVCPUs())
		require.Equal(t, 512, cfg.Compute.DefaultMemMiB())
		require.Equal(t, filepath.Join(dataDir, "compute-state"), cfg.Compute.StateDir())
	})

	t.Run("CustomOverridesAndAllowedEnums", func(t *testing.T) {
		for _, cpuTemplate := range []string{"auto", "none", "T2S", "T2A", "V1N1"} {
			for _, mountMode := range []string{"virtio-pmem", "virtio-blk"} {
				t.Run(cpuTemplate+"_"+mountMode, func(t *testing.T) {
					isolateComputeConfigEnv(t)
					dataDir := filepath.Join(t.TempDir(), "data")
					customStateDir := filepath.Join(t.TempDir(), "custom-compute-state")
					envMap := validComputeEnv(dataDir)
					envMap["BOWL_COMPUTE_BASE_MOUNT_MODE"] = mountMode
					envMap["BOWL_COMPUTE_CPU_TEMPLATE"] = cpuTemplate
					envMap["BOWL_COMPUTE_PARENT_CGROUP"] = "bowl/sandboxes"
					envMap["BOWL_COMPUTE_UID_POOL_START"] = "20000"
					envMap["BOWL_COMPUTE_UID_POOL_END"] = "20010"
					envMap["BOWL_COMPUTE_DEFAULT_VCPUS"] = "4"
					envMap["BOWL_COMPUTE_DEFAULT_MEM_MIB"] = "1024"
					envMap["BOWL_COMPUTE_STATE_DIR"] = customStateDir
					applyEnvOverrides(t, envMap)

					cfg, err := config.Load()
					require.NoError(t, err)
					require.Equal(t, mountMode, cfg.Compute.BaseMountMode())
					require.Equal(t, cpuTemplate, cfg.Compute.CPUTemplate())
					require.Equal(t, "bowl/sandboxes", cfg.Compute.ParentCgroup())
					require.Equal(t, uint32(20000), cfg.Compute.UIDPoolStart())
					require.Equal(t, uint32(20010), cfg.Compute.UIDPoolEnd())
					require.Equal(t, 4, cfg.Compute.DefaultVCPUs())
					require.Equal(t, 1024, cfg.Compute.DefaultMemMiB())
					require.Equal(t, customStateDir, cfg.Compute.StateDir())
				})
			}
		}
	})
}

func TestC4Step22_ComputeConfig_GivenStorageOnly_ThenForcesDisabledAndSkipsInvalidComputeEnv(t *testing.T) {
	isolateComputeConfigEnv(t)
	applyEnvOverrides(t, map[string]string{
		"BOWL_COMPUTE_ENABLED":         "true",
		"BOWL_COMPUTE_BASE_MOUNT_MODE": "bogus-mode",
		"BOWL_COMPUTE_CPU_TEMPLATE":    "bogus-cpu",
		"BOWL_COMPUTE_UID_POOL_START":  "not-a-uint",
		"BOWL_COMPUTE_UID_POOL_END":    "also-invalid",
		"BOWL_COMPUTE_DEFAULT_VCPUS":   "not-an-int",
		"BOWL_COMPUTE_FIRECRACKER_BIN": "relative/path",
	})

	cfg, err := config.LoadWithOptions(config.LoadOptions{StorageOnly: true})
	require.NoError(t, err)
	require.False(t, cfg.Compute.Enabled())
}

func TestC4Step22_ComputeConfig_GivenEnabledAndInvalidFields_ThenRejects(t *testing.T) {
	cases := []struct {
		name      string
		mutateEnv func(map[string]string)
		wantErr   string
	}{
		{
			name: "InvalidBaseMountMode",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_BASE_MOUNT_MODE"] = "virtio-fs"
			},
			wantErr: "BOWL_COMPUTE_BASE_MOUNT_MODE",
		},
		{
			name: "InvalidCPUTemplate",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_CPU_TEMPLATE"] = "C3"
			},
			wantErr: "BOWL_COMPUTE_CPU_TEMPLATE",
		},
		{
			name: "ZeroUIDPoolStart",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_UID_POOL_START"] = "0"
				m["BOWL_COMPUTE_UID_POOL_END"] = "1000"
			},
			wantErr: "BOWL_COMPUTE_UID_POOL_START",
		},
		{
			name: "InvertedUIDPoolRange",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_UID_POOL_START"] = "50000"
				m["BOWL_COMPUTE_UID_POOL_END"] = "49999"
			},
			wantErr: "BOWL_COMPUTE_UID_POOL_END",
		},
		{
			name: "MissingFirecrackerBin",
			mutateEnv: func(m map[string]string) {
				delete(m, "BOWL_COMPUTE_FIRECRACKER_BIN")
			},
			wantErr: "BOWL_COMPUTE_FIRECRACKER_BIN",
		},
		{
			name: "RelativeFirecrackerBin",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_FIRECRACKER_BIN"] = "bin/firecracker"
			},
			wantErr: "BOWL_COMPUTE_FIRECRACKER_BIN",
		},
		{
			name: "MissingJailerBin",
			mutateEnv: func(m map[string]string) {
				delete(m, "BOWL_COMPUTE_JAILER_BIN")
			},
			wantErr: "BOWL_COMPUTE_JAILER_BIN",
		},
		{
			name: "MissingKernelPath",
			mutateEnv: func(m map[string]string) {
				delete(m, "BOWL_COMPUTE_KERNEL_PATH")
			},
			wantErr: "BOWL_COMPUTE_KERNEL_PATH",
		},
		{
			name: "MissingBaseEROFSPath",
			mutateEnv: func(m map[string]string) {
				delete(m, "BOWL_COMPUTE_BASE_EROFS_PATH")
			},
			wantErr: "BOWL_COMPUTE_BASE_EROFS_PATH",
		},
		{
			name: "MissingChrootBaseDir",
			mutateEnv: func(m map[string]string) {
				delete(m, "BOWL_COMPUTE_CHROOT_BASE_DIR")
			},
			wantErr: "BOWL_COMPUTE_CHROOT_BASE_DIR",
		},
		{
			name: "InvalidParentCgroupTraversal",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PARENT_CGROUP"] = "bowl/../root"
			},
			wantErr: "BOWL_COMPUTE_PARENT_CGROUP",
		},
		{
			name: "BlankParentCgroup",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PARENT_CGROUP"] = "   "
			},
			wantErr: "BOWL_COMPUTE_PARENT_CGROUP",
		},
		{
			name: "RootParentCgroup",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PARENT_CGROUP"] = "/"
			},
			wantErr: "BOWL_COMPUTE_PARENT_CGROUP",
		},
		{
			name: "RelativeStateDir",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_STATE_DIR"] = "relative/compute-state"
			},
			wantErr: "BOWL_COMPUTE_STATE_DIR",
		},
		{
			name: "NonPositiveDefaultVCPUs",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_DEFAULT_VCPUS"] = "0"
			},
			wantErr: "BOWL_COMPUTE_DEFAULT_VCPUS",
		},
		{
			name: "NonPositiveDefaultMemMiB",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_DEFAULT_MEM_MIB"] = "-64"
			},
			wantErr: "BOWL_COMPUTE_DEFAULT_MEM_MIB",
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
