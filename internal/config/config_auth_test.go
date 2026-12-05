package config_test

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

func TestC2Step13_ConfigLoad_GivenNoAuthAndNoDevOptOut_WhenLoaded_ThenFailsClosed(t *testing.T) {
	isolateConfigEnv(t)

	cfg, err := loadConfigWithinDeadline(t)
	require.Error(t, err, "default unauthenticated load must fail closed, got cfg=%+v", cfg)
	require.Contains(t, err.Error(), "BOWL_AUTH_TOKEN")
}

func TestC2Step13_ConfigLoad_GivenBearerToken_WhenLoaded_ThenDisablesPprofAndDefaultsAdminLoopback(t *testing.T) {
	isolateConfigEnv(t)
	applyEnvOverrides(t, map[string]string{
		"BOWL_AUTH_TOKEN": "test-bearer-secret-token",
	})

	cfg, err := loadConfigWithinDeadline(t)
	require.NoError(t, err)
	require.Equal(t, "test-bearer-secret-token", cfg.Auth.Token())
	require.False(t, cfg.IsPprofEnabled(), "pprof must be disabled by default")
	require.False(t, cfg.PprofEnabled, "embedded PprofEnabled must match IsPprofEnabled")
	require.Equal(t, "127.0.0.1", cfg.InternalServerHost, "admin host must default to loopback")
}

func TestC2Step13_ConfigLoad_GivenInsecureLoopbackDevOptOut_ThenRejectsNonLoopbackAndAllowsLoopback(t *testing.T) {
	rejectedHosts := []string{
		"0.0.0.0",
		"::",
		"10.0.0.1",
		"192.168.1.10",
		"storage-service",
		"",
	}
	for _, host := range rejectedHosts {
		t.Run("reject_env_"+host, func(t *testing.T) {
			isolateConfigEnv(t)
			applyEnvOverrides(t, map[string]string{
				"SERVER_HOST":                      host,
				"BOWL_ALLOW_INSECURE_LOOPBACK_DEV": "true",
			})

			_, err := loadConfigWithinDeadline(t)
			require.Error(t, err)
			require.Contains(t, err.Error(), "loopback")
		})

		t.Run("reject_cli_option_"+host, func(t *testing.T) {
			isolateConfigEnv(t)
			applyEnvOverrides(t, map[string]string{
				"SERVER_HOST": host,
			})

			_, err := config.LoadWithOptions(config.LoadOptions{AllowInsecureLoopbackDev: true})
			require.Error(t, err)
			require.Contains(t, err.Error(), "loopback")
		})
	}

	allowedHosts := []string{
		"127.0.0.1",
		"::1",
		"[::1]",
		"localhost",
		"LOCALHOST",
	}
	for _, host := range allowedHosts {
		t.Run("allow_env_"+host, func(t *testing.T) {
			isolateConfigEnv(t)
			applyEnvOverrides(t, map[string]string{
				"SERVER_HOST":                      host,
				"BOWL_ALLOW_INSECURE_LOOPBACK_DEV": "true",
			})

			cfg, err := loadConfigWithinDeadline(t)
			require.NoError(t, err)
			require.True(t, cfg.Auth.AllowInsecureLoopbackDev())
		})

		t.Run("allow_cli_option_"+host, func(t *testing.T) {
			isolateConfigEnv(t)
			applyEnvOverrides(t, map[string]string{
				"SERVER_HOST": host,
			})

			cfg, err := config.LoadWithOptions(config.LoadOptions{AllowInsecureLoopbackDev: true})
			require.NoError(t, err)
			require.True(t, cfg.Auth.AllowInsecureLoopbackDev())
		})
	}
}

func TestC2Step13_ConfigLoad_GivenTLSAndMTLSConfig_ThenValidatesPairingAndClientCA(t *testing.T) {
	t.Run("rejects_cert_without_key", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"BOWL_AUTH_TOKEN":    "tok",
			"BOWL_TLS_CERT_FILE": "/etc/bowl/server.crt",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "BOWL_TLS_KEY_FILE")
	})

	t.Run("rejects_client_ca_without_cert_and_key", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"BOWL_AUTH_TOKEN":         "tok",
			"BOWL_TLS_CLIENT_CA_FILE": "/etc/bowl/ca.crt",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "BOWL_TLS_CLIENT_CA_FILE")
	})

	t.Run("rejects_server_tls_only_without_client_ca_or_token", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"BOWL_TLS_CERT_FILE": "/etc/bowl/server.crt",
			"BOWL_TLS_KEY_FILE":  "/etc/bowl/server.key",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "control-plane auth required")
	})

	t.Run("accepts_mtls_without_bearer_token", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"BOWL_TLS_CERT_FILE":      "/etc/bowl/server.crt",
			"BOWL_TLS_KEY_FILE":       "/etc/bowl/server.key",
			"BOWL_TLS_CLIENT_CA_FILE": "/etc/bowl/ca.crt",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.Auth.HasTLS())
		require.True(t, cfg.Auth.HasMTLS())
		require.True(t, cfg.Auth.HasControlPlaneAuth())
	})
}

func TestC2Step13_ConfigLoad_GivenAuthAliasesAndSecrets_ThenResolvesPrecedenceAndRedacts(t *testing.T) {
	t.Run("storage_token_fallback", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_AUTH_TOKEN":          "  storage-fallback-secret  ",
			"STORAGE_ADMIN_METRICS_TOKEN": "  admin-fallback-secret  ",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.Equal(t, "storage-fallback-secret", cfg.Auth.Token())
		require.Equal(t, "admin-fallback-secret", cfg.Auth.AdminMetricsToken())
	})

	t.Run("bowl_token_precedence_and_redaction", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"BOWL_AUTH_TOKEN":             "SUPER_SECRET_CONTROL_PLANE_TOKEN",
			"STORAGE_AUTH_TOKEN":          "ignored-fallback-token",
			"ADMIN_METRICS_TOKEN":         "SUPER_SECRET_ADMIN_METRICS_TOKEN",
			"STORAGE_ADMIN_METRICS_TOKEN": "ignored-admin-fallback",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.Equal(t, "SUPER_SECRET_CONTROL_PLANE_TOKEN", cfg.Auth.Token())
		require.Equal(t, "SUPER_SECRET_ADMIN_METRICS_TOKEN", cfg.Auth.AdminMetricsToken())

		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))
		logger.Info("startup", "auth", cfg.Auth)

		logged := buf.String()
		require.Contains(t, logged, "[REDACTED]")
		require.NotContains(t, logged, "SUPER_SECRET_CONTROL_PLANE_TOKEN")
		require.NotContains(t, logged, "SUPER_SECRET_ADMIN_METRICS_TOKEN")

		str := cfg.Auth.String()
		require.Contains(t, str, "[REDACTED]")
		require.NotContains(t, str, "SUPER_SECRET_CONTROL_PLANE_TOKEN")
		require.NotContains(t, str, "SUPER_SECRET_ADMIN_METRICS_TOKEN")
	})
}

func TestC2Step13_ConfigLoad_GivenAdminPprofSettings_ThenGatesNonLoopbackWithoutToken(t *testing.T) {
	t.Run("legacy_pprof_enabled_env_alone_stays_disabled", func(t *testing.T) {
		isolateConfigEnvWithAuth(t)
		applyEnvOverrides(t, map[string]string{
			"PPROF_ENABLED": "true",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.False(t, cfg.IsPprofEnabled())
		require.False(t, cfg.PprofEnabled)
	})

	t.Run("pprof_enabled_on_loopback_without_token_allowed", func(t *testing.T) {
		isolateConfigEnvWithAuth(t)
		applyEnvOverrides(t, map[string]string{
			"INTERNAL_SERVER_HOST": "127.0.0.1",
			"ADMIN_ENABLE_PPROF":   "true",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.IsPprofEnabled())
		require.True(t, cfg.PprofEnabled)
	})

	t.Run("pprof_enabled_on_non_loopback_without_token_fails_closed", func(t *testing.T) {
		isolateConfigEnvWithAuth(t)
		applyEnvOverrides(t, map[string]string{
			"INTERNAL_SERVER_HOST":       "0.0.0.0",
			"STORAGE_ADMIN_ENABLE_PPROF": "true",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "ADMIN_ENABLE_PPROF")
	})

	t.Run("pprof_enabled_on_non_loopback_with_admin_token_allowed", func(t *testing.T) {
		isolateConfigEnvWithAuth(t)
		applyEnvOverrides(t, map[string]string{
			"INTERNAL_SERVER_HOST": "0.0.0.0",
			"ADMIN_ENABLE_PPROF":   "true",
			"ADMIN_METRICS_TOKEN":  "admin-scrape-secret",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.IsPprofEnabled())
		require.Equal(t, "admin-scrape-secret", cfg.Auth.AdminMetricsToken())
	})
}
