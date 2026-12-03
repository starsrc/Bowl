package config_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStep32_Load_WorkspaceConfig_ParsesValidatesAndRedactsSecret(t *testing.T) {
	t.Run("DisabledByDefault", func(t *testing.T) {
		isolateConfigEnv(t)
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.False(t, cfg.Workspace.Enabled())
		require.Empty(t, cfg.Workspace.Addr())
	})

	t.Run("ValidUnixAndTokenRedaction", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR":          " unix:///run/bowl/ws.sock ",
			"STORAGE_WSCHAN_TOKEN_SECRET":  "my-top-secret-hmac-key",
			"STORAGE_WSCHAN_READ_TIMEOUT":  "45s",
			"STORAGE_WSCHAN_WRITE_TIMEOUT": "20s",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.Workspace.Enabled())
		require.Equal(t, "unix:///run/bowl/ws.sock", cfg.Workspace.Addr())
		require.Equal(t, "my-top-secret-hmac-key", cfg.Workspace.TokenSecret())
		require.Equal(t, 45*time.Second, cfg.Workspace.ReadTimeout())
		require.Equal(t, 20*time.Second, cfg.Workspace.WriteTimeout())

		logged := cfg.Workspace.LogValue().String()
		require.NotContains(t, logged, "my-top-secret-hmac-key")
		require.Contains(t, logged, "[REDACTED]")
	})

	t.Run("RejectsNonLoopbackPlaintextTCPByDefault", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR": "tcp://0.0.0.0:9100",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "STORAGE_WSCHAN_ALLOW_INSECURE_TCP")
	})

	t.Run("AllowsNonLoopbackTCPWithExplicitInsecureOptIn", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR":               "tcp://0.0.0.0:9100",
			"STORAGE_WSCHAN_ALLOW_INSECURE_TCP": "true",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.Workspace.AllowInsecureTCP())
	})

	t.Run("AllowsLoopbackPlaintextTCP", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR": "tcp://127.0.0.1:9100",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.Workspace.Enabled())
	})

	t.Run("TLSRequiresCertKeyAndTokenSecret", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR":         "tls://0.0.0.0:9443",
			"STORAGE_WSCHAN_TOKEN_SECRET": "secret-123",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "STORAGE_WSCHAN_TLS_CERT")

		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR":         "tls://0.0.0.0:9443",
			"STORAGE_WSCHAN_TLS_CERT":     "/etc/bowl/server.crt",
			"STORAGE_WSCHAN_TOKEN_SECRET": "secret-123",
		})
		_, err = loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "STORAGE_WSCHAN_TLS_KEY")

		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR":     "tls://0.0.0.0:9443",
			"STORAGE_WSCHAN_TLS_CERT": "/etc/bowl/server.crt",
			"STORAGE_WSCHAN_TLS_KEY":  "/etc/bowl/server.key",
		})
		_, err = loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "STORAGE_WSCHAN_TOKEN_SECRET")

		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR":          "tls://0.0.0.0:9443",
			"STORAGE_WSCHAN_TLS_CERT":      "/etc/bowl/server.crt",
			"STORAGE_WSCHAN_TLS_KEY":       "/etc/bowl/server.key",
			"STORAGE_WSCHAN_TLS_CLIENT_CA": "/etc/bowl/ca.crt",
			"STORAGE_WSCHAN_TOKEN_SECRET":  "secret-123",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.Equal(t, "/etc/bowl/server.crt", cfg.Workspace.TLSCert())
		require.Equal(t, "/etc/bowl/server.key", cfg.Workspace.TLSKey())
		require.Equal(t, "/etc/bowl/ca.crt", cfg.Workspace.TLSClientCA())
	})

	t.Run("RejectsClientCAWithoutCertAndKey", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR":          "unix:///run/bowl/ws.sock",
			"STORAGE_WSCHAN_TLS_CLIENT_CA": "/etc/bowl/ca.crt",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "STORAGE_WSCHAN_TLS_CLIENT_CA")
	})

	t.Run("RejectsInvalidAddr", func(t *testing.T) {
		isolateConfigEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_WSCHAN_ADDR": "unix://relative.sock",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "STORAGE_WSCHAN_ADDR")
	})
}
