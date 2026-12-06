package config_test

import (
	"bytes"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

func TestC9Step67_ComputeConfig_DefaultsOverridesAndLogValueRedaction(t *testing.T) {
	t.Run("DisabledResolvesDefaultVaultPath", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, map[string]string{
			"DATA_DIR": dataDir,
		})

		cfg, err := config.Load()
		require.NoError(t, err)
		require.False(t, cfg.Compute.Enabled())
		require.Equal(t, filepath.Join(dataDir, "compute-vault.enc"), cfg.Compute.VaultPath())
		require.Equal(t, filepath.Join(dataDir, "compute-vault.enc"), cfg.Compute.ResolvedVaultPath(cfg.Meta.DataDir()))
		require.Equal(t, filepath.Join(config.DefaultDataDir, "compute-vault.enc"), (config.ComputeConfig{}).ResolvedVaultPath(""))
	})

	t.Run("EnabledAppliesC9DefaultsAndLogValue", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		applyEnvOverrides(t, validComputeEnv(dataDir))

		cfg, err := config.Load()
		require.NoError(t, err)
		require.Equal(t, "compute-vault.enc", config.DefaultComputeVaultFileName)
		require.Equal(t, "deny", config.DefaultComputeHITLDefaultAction)
		require.Equal(t, 30*time.Second, config.DefaultComputeHITLTimeout)
		require.Equal(t, time.Second, config.MinComputeHITLTimeout)
		require.Equal(t, 5*time.Minute, config.MaxComputeHITLTimeout)
		require.Equal(t, "127.0.0.1:9002", config.DefaultComputePreviewListenAddr)
		require.Equal(t, "private", config.DefaultComputePreviewDefaultVisibility)

		require.Equal(t, filepath.Join(dataDir, "compute-vault.enc"), cfg.Compute.VaultPath())
		require.Empty(t, cfg.Compute.VaultMasterKey())
		require.Empty(t, cfg.Compute.VaultMasterKeyFile())
		require.False(t, cfg.Compute.MITMEnabled())
		require.Equal(t, "deny", cfg.Compute.HITLDefaultAction())
		require.Equal(t, 30*time.Second, cfg.Compute.HITLTimeout())
		require.False(t, cfg.Compute.PreviewEnabled())
		require.Equal(t, "127.0.0.1:9002", cfg.Compute.PreviewListenAddr())
		require.Empty(t, cfg.Compute.PreviewDomain())
		require.Equal(t, "private", cfg.Compute.PreviewDefaultVisibility())
		require.False(t, cfg.Compute.TraceEnabled())

		attrs := cfg.Compute.LogValue().Group()
		gotAttrs := make(map[string]slog.Value, len(attrs))
		for _, a := range attrs {
			gotAttrs[a.Key] = a.Value
		}
		require.Equal(t, filepath.Join(dataDir, "compute-vault.enc"), gotAttrs["vault_path"].String())
		require.Empty(t, gotAttrs["vault_master_key"].String())
		require.Empty(t, gotAttrs["vault_master_key_file"].String())
		require.False(t, gotAttrs["mitm_enabled"].Bool())
		require.Equal(t, "deny", gotAttrs["hitl_default_action"].String())
		require.Equal(t, 30*time.Second, gotAttrs["hitl_timeout"].Duration())
		require.False(t, gotAttrs["preview_enabled"].Bool())
		require.Equal(t, "127.0.0.1:9002", gotAttrs["preview_listen_addr"].String())
		require.Empty(t, gotAttrs["preview_domain"].String())
		require.Equal(t, "private", gotAttrs["preview_default_visibility"].String())
		require.False(t, gotAttrs["trace_enabled"].Bool())
	})

	t.Run("CustomOverridesAndVaultMasterKeyRedactedInLogValue", func(t *testing.T) {
		isolateComputeConfigEnv(t)
		dataDir := filepath.Join(t.TempDir(), "data")
		customVaultPath := filepath.Join(t.TempDir(), "vault", "secrets.enc")
		customKeyFile := filepath.Join(t.TempDir(), "keys", "master.key")
		envMap := validComputeEnv(dataDir)
		envMap["BOWL_COMPUTE_VAULT_PATH"] = customVaultPath
		envMap["BOWL_COMPUTE_VAULT_MASTER_KEY"] = "SUPER_SECRET_VAULT_MASTER_KEY_9999"
		envMap["BOWL_COMPUTE_VAULT_MASTER_KEY_FILE"] = customKeyFile
		envMap["BOWL_COMPUTE_MITM_ENABLED"] = "true"
		envMap["BOWL_COMPUTE_HITL_DEFAULT_ACTION"] = "wait"
		envMap["BOWL_COMPUTE_HITL_TIMEOUT"] = "2m"
		envMap["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
		envMap["BOWL_COMPUTE_PREVIEW_LISTEN_ADDR"] = "0.0.0.0:9443"
		envMap["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "PREVIEW.Bowl.Example.COM"
		envMap["BOWL_COMPUTE_PREVIEW_DEFAULT_VISIBILITY"] = "token"
		envMap["BOWL_COMPUTE_TRACE_ENABLED"] = "true"
		applyEnvOverrides(t, envMap)

		cfg, err := config.Load()
		require.NoError(t, err)
		require.Equal(t, customVaultPath, cfg.Compute.VaultPath())
		require.Equal(t, customVaultPath, cfg.Compute.ResolvedVaultPath(dataDir))
		require.Equal(t, "SUPER_SECRET_VAULT_MASTER_KEY_9999", cfg.Compute.VaultMasterKey())
		require.Equal(t, customKeyFile, cfg.Compute.VaultMasterKeyFile())
		require.True(t, cfg.Compute.MITMEnabled())
		require.Equal(t, "wait", cfg.Compute.HITLDefaultAction())
		require.Equal(t, 2*time.Minute, cfg.Compute.HITLTimeout())
		require.True(t, cfg.Compute.PreviewEnabled())
		require.Equal(t, "0.0.0.0:9443", cfg.Compute.PreviewListenAddr())
		require.Equal(t, "preview.bowl.example.com", cfg.Compute.PreviewDomain())
		require.Equal(t, "token", cfg.Compute.PreviewDefaultVisibility())
		require.True(t, cfg.Compute.TraceEnabled())

		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))
		logger.Info("startup", "compute", cfg.Compute)

		out := buf.String()
		require.Contains(t, out, "[REDACTED]")
		require.NotContains(t, out, "SUPER_SECRET_VAULT_MASTER_KEY_9999")
		require.Contains(t, out, "preview.bowl.example.com")
	})

	t.Run("HITLTimeoutBoundaryValuesAccepted", func(t *testing.T) {
		for _, rawTimeout := range []string{"1s", "5m"} {
			t.Run(rawTimeout, func(t *testing.T) {
				isolateComputeConfigEnv(t)
				envMap := validComputeEnv(filepath.Join(t.TempDir(), "data"))
				envMap["BOWL_COMPUTE_HITL_TIMEOUT"] = rawTimeout
				applyEnvOverrides(t, envMap)

				cfg, err := config.Load()
				require.NoError(t, err)
				want, err := time.ParseDuration(rawTimeout)
				require.NoError(t, err)
				require.Equal(t, want, cfg.Compute.HITLTimeout())
			})
		}
	})
}

func TestC9Step67_ComputeConfig_GivenInvalidC9KnobsWhenEnabled_ThenFailsClosed(t *testing.T) {
	cases := []struct {
		name      string
		mutateEnv func(map[string]string)
		wantErr   string
	}{
		{
			name: "RelativeVaultPath",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_VAULT_PATH"] = "relative/vault.enc"
			},
			wantErr: "BOWL_COMPUTE_VAULT_PATH",
		},
		{
			name: "RelativeVaultMasterKeyFile",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_VAULT_MASTER_KEY_FILE"] = "relative/master.key"
			},
			wantErr: "BOWL_COMPUTE_VAULT_MASTER_KEY_FILE",
		},
		{
			name: "InvalidHITLDefaultAction",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_HITL_DEFAULT_ACTION"] = "allow"
			},
			wantErr: "BOWL_COMPUTE_HITL_DEFAULT_ACTION",
		},
		{
			name: "BlankHITLDefaultAction",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_HITL_DEFAULT_ACTION"] = "   "
			},
			wantErr: "BOWL_COMPUTE_HITL_DEFAULT_ACTION",
		},
		{
			name: "HITLTimeoutZero",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_HITL_TIMEOUT"] = "0s"
			},
			wantErr: "BOWL_COMPUTE_HITL_TIMEOUT",
		},
		{
			name: "HITLTimeoutBelowMinimum",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_HITL_TIMEOUT"] = "999ms"
			},
			wantErr: "BOWL_COMPUTE_HITL_TIMEOUT",
		},
		{
			name: "HITLTimeoutAboveMaximum",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_HITL_TIMEOUT"] = "5m1s"
			},
			wantErr: "BOWL_COMPUTE_HITL_TIMEOUT",
		},
		{
			name: "InvalidPreviewDefaultVisibility",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_DEFAULT_VISIBILITY"] = "public"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DEFAULT_VISIBILITY",
		},
		{
			name: "PreviewEnabledWithEmptyDomain",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithIPv4Literal",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "127.0.0.1"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithIPv6Literal",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "::1"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithBracketedIPv6Literal",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "[::1]"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithLocalhost",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "localhost"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithLocalhostSubdomain",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "preview.localhost"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithBarePublicSuffix",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "co.uk"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithBareTLD",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "com"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithUnmanagedTLD",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "preview.local"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithURLSchemeInDomain",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "https://preview.example.com"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithWildcardDomain",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "*.example.com"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_DOMAIN",
		},
		{
			name: "PreviewEnabledWithInvalidListenAddr",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "preview.example.com"
				m["BOWL_COMPUTE_PREVIEW_LISTEN_ADDR"] = "not-a-host-port"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_LISTEN_ADDR",
		},
		{
			name: "PreviewEnabledWithZeroPortListenAddr",
			mutateEnv: func(m map[string]string) {
				m["BOWL_COMPUTE_PREVIEW_ENABLED"] = "true"
				m["BOWL_COMPUTE_PREVIEW_DOMAIN"] = "preview.example.com"
				m["BOWL_COMPUTE_PREVIEW_LISTEN_ADDR"] = "127.0.0.1:0"
			},
			wantErr: "BOWL_COMPUTE_PREVIEW_LISTEN_ADDR",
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

func TestC9Step67_ComputeConfig_GivenStorageOnlyWithInvalidC9Env_ThenSkipsComputeParsing(t *testing.T) {
	isolateComputeConfigEnv(t)
	applyEnvOverrides(t, map[string]string{
		"BOWL_COMPUTE_ENABLED":                    "true",
		"BOWL_COMPUTE_MITM_ENABLED":               "not-a-bool",
		"BOWL_COMPUTE_HITL_TIMEOUT":               "not-a-duration",
		"BOWL_COMPUTE_PREVIEW_ENABLED":            "not-a-bool",
		"BOWL_COMPUTE_TRACE_ENABLED":              "not-a-bool",
		"BOWL_COMPUTE_PREVIEW_DOMAIN":             "127.0.0.1",
		"BOWL_COMPUTE_PREVIEW_DEFAULT_VISIBILITY": "bogus",
	})

	cfg, err := config.LoadWithOptions(config.LoadOptions{StorageOnly: true})
	require.NoError(t, err)
	require.False(t, cfg.Compute.Enabled())
	require.False(t, cfg.Compute.MITMEnabled())
	require.False(t, cfg.Compute.PreviewEnabled())
	require.False(t, cfg.Compute.TraceEnabled())
}

func TestC9Step67_ComputeConfig_GivenZeroValueOrDirectStructLiteral_ThenBackwardCompatibleWithSafeDefaults(t *testing.T) {
	t.Run("ZeroValueComputeConfig", func(t *testing.T) {
		var cfg config.ComputeConfig
		require.NoError(t, cfg.Validate())
		require.Empty(t, cfg.VaultPath())
		require.Equal(t, filepath.Join(config.DefaultDataDir, "compute-vault.enc"), cfg.ResolvedVaultPath(""))
		require.Empty(t, cfg.VaultMasterKey())
		require.Empty(t, cfg.VaultMasterKeyFile())
		require.False(t, cfg.MITMEnabled())
		require.Equal(t, "deny", cfg.HITLDefaultAction())
		require.Equal(t, 30*time.Second, cfg.HITLTimeout())
		require.False(t, cfg.PreviewEnabled())
		require.Equal(t, "127.0.0.1:9002", cfg.PreviewListenAddr())
		require.Empty(t, cfg.PreviewDomain())
		require.Equal(t, "private", cfg.PreviewDefaultVisibility())
		require.False(t, cfg.TraceEnabled())
	})

	t.Run("DirectStructLiteralWithoutC9Fields", func(t *testing.T) {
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
		require.False(t, cfg.MITMEnabled())
		require.Equal(t, "deny", cfg.HITLDefaultAction())
		require.Equal(t, 30*time.Second, cfg.HITLTimeout())
		require.False(t, cfg.PreviewEnabled())
		require.Equal(t, "127.0.0.1:9002", cfg.PreviewListenAddr())
		require.Empty(t, cfg.PreviewDomain())
		require.Equal(t, "private", cfg.PreviewDefaultVisibility())
		require.False(t, cfg.TraceEnabled())
	})
}
