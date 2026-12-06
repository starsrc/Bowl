package config_test

import (
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

func TestC10Step74_ComputeConfig_E2BDefaultsNormalizationZeroValueAndLogValue(t *testing.T) {
	t.Run("ZeroValueBackwardCompatibility", func(t *testing.T) {
		var zero config.ComputeConfig
		require.False(t, zero.E2BEnabled())
		require.Equal(t, "/e2b/v1", zero.E2BPrefix())

		enabledZeroE2B := config.ComputeConfig{
			EnabledVal:        true,
			FirecrackerBinVal: "/usr/bin/firecracker",
			JailerBinVal:      "/usr/bin/jailer",
			KernelPathVal:     "/var/lib/bowl/vmlinux",
			BaseEROFSPathVal:  "/var/lib/bowl/base.erofs",
			ChrootBaseDirVal:  "/var/lib/bowl/jailer",
			ParentCgroupVal:   "bowl",
			UIDPoolStartVal:   100000,
			UIDPoolEndVal:     165535,
			DefaultVCPUsVal:   2,
			DefaultMemMiBVal:  512,
		}
		require.NoError(t, enabledZeroE2B.Validate())
		require.False(t, enabledZeroE2B.E2BEnabled())
		require.Equal(t, config.DefaultComputeE2BPrefix, enabledZeroE2B.E2BPrefix())
	})

	t.Run("LoadDefaultsAndLogValue", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, validComputeEnv(dataDir))

		cfg, err := config.Load()
		require.NoError(t, err)
		require.False(t, cfg.Compute.E2BEnabled())
		require.Equal(t, "/e2b/v1", cfg.Compute.E2BPrefix())

		attrs := cfg.Compute.LogValue().Group()
		gotAttrs := make(map[string]slog.Value, len(attrs))
		for _, a := range attrs {
			gotAttrs[a.Key] = a.Value
		}
		require.Contains(t, gotAttrs, "e2b_enabled")
		require.Contains(t, gotAttrs, "e2b_prefix")
		require.False(t, gotAttrs["e2b_enabled"].Bool())
		require.Equal(t, "/e2b/v1", gotAttrs["e2b_prefix"].String())
	})

	t.Run("CustomPrefixNormalizedWithoutTrailingSlash", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		envMap := validComputeEnv(dataDir)
		envMap["BOWL_COMPUTE_E2B_ENABLED"] = "true"
		envMap["BOWL_COMPUTE_E2B_PREFIX"] = "/api/e2b/v2///"
		applyEnvOverrides(t, envMap)

		cfg, err := config.Load()
		require.NoError(t, err)
		require.True(t, cfg.Compute.E2BEnabled())
		require.Equal(t, "/api/e2b/v2", cfg.Compute.E2BPrefix())
	})
}

func TestC10Step74_ComputeConfig_GivenInvalidE2BPrefix_ThenRejects(t *testing.T) {
	cases := []struct {
		name   string
		prefix string
	}{
		{name: "BlankWhitespaceWhenEnabled", prefix: "   "},
		{name: "MissingLeadingSlash", prefix: "e2b/v1"},
		{name: "RootSlashOnly", prefix: "/"},
		{name: "ContainsSpace", prefix: "/e2b /v1"},
		{name: "LeadingSpace", prefix: " /e2b/v1"},
		{name: "TrailingTab", prefix: "/e2b/v1\t"},
		{name: "ContainsDoubleSlash", prefix: "/e2b//v1"},
		{name: "ContainsTraversal", prefix: "/e2b/../v1"},
		{name: "ContainsQueryChar", prefix: "/e2b/v1?x=1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolateComputeConfigEnv(t)
			envMap := validComputeEnv(filepath.Join(t.TempDir(), "data"))
			envMap["BOWL_COMPUTE_E2B_ENABLED"] = "true"
			envMap["BOWL_COMPUTE_E2B_PREFIX"] = tc.prefix
			applyEnvOverrides(t, envMap)

			_, err := config.Load()
			require.Error(t, err)
			require.Contains(t, err.Error(), "BOWL_COMPUTE_E2B_PREFIX")
		})
	}
}
