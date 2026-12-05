package config_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func isolateHostMountAllowOtherEnv(t *testing.T) {
	t.Helper()
	isolateConfigEnvWithAuth(t)
	for _, key := range []string{"STORAGE_HOST_MOUNT_ALLOW_OTHER", "HOST_MOUNT_ALLOW_OTHER"} {
		t.Setenv(key, "")
		require.NoError(t, os.Unsetenv(key))
	}
}

func TestStep11_HostMountConfig_AllowOtherDefaultsFalseAndParsesEnvOptIn(t *testing.T) {
	t.Run("DefaultsFalse", func(t *testing.T) {
		isolateHostMountAllowOtherEnv(t)
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.False(t, cfg.HostMount.AllowOther())
	})

	t.Run("EnabledViaHostMountAllowOtherEnv", func(t *testing.T) {
		isolateHostMountAllowOtherEnv(t)
		applyEnvOverrides(t, map[string]string{
			"HOST_MOUNT_ALLOW_OTHER": "true",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.HostMount.AllowOther())
	})

	t.Run("EnabledViaStoragePrefixedEnv", func(t *testing.T) {
		isolateHostMountAllowOtherEnv(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_HOST_MOUNT_ALLOW_OTHER": "true",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.HostMount.AllowOther())
	})

	t.Run("ExplicitFalseRemainsDisabled", func(t *testing.T) {
		isolateHostMountAllowOtherEnv(t)
		applyEnvOverrides(t, map[string]string{
			"HOST_MOUNT_ALLOW_OTHER":         "false",
			"STORAGE_HOST_MOUNT_ALLOW_OTHER": "false",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.False(t, cfg.HostMount.AllowOther())
	})
}

func TestLoad_GivenHostMountEnvVars_ThenParsesAndValidatesOptInConfig(t *testing.T) {
	t.Run("DisabledByDefault", func(t *testing.T) {
		isolateConfigEnvWithAuth(t)
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.False(t, cfg.HostMount.Enabled())
		require.Empty(t, cfg.HostMount.SocketPath())
		require.Empty(t, cfg.HostMount.MountRoot())
	})

	t.Run("ValidSocketAndMountRoot", func(t *testing.T) {
		isolateConfigEnvWithAuth(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_HOST_SOCKET":     " /run/bowl/host.sock ",
			"STORAGE_HOST_MOUNT_ROOT": " /mnt/bowl/ ",
		})
		cfg, err := loadConfigWithinDeadline(t)
		require.NoError(t, err)
		require.True(t, cfg.HostMount.Enabled())
		require.Equal(t, "/run/bowl/host.sock", cfg.HostMount.SocketPath())
		require.Equal(t, "/mnt/bowl", cfg.HostMount.MountRoot())
	})

	t.Run("RejectsRelativeSocketPath", func(t *testing.T) {
		isolateConfigEnvWithAuth(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_HOST_SOCKET": "relative/host.sock",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "STORAGE_HOST_SOCKET")
	})

	t.Run("RejectsRelativeMountRoot", func(t *testing.T) {
		isolateConfigEnvWithAuth(t)
		applyEnvOverrides(t, map[string]string{
			"STORAGE_HOST_SOCKET":     "/run/bowl/host.sock",
			"STORAGE_HOST_MOUNT_ROOT": "relative/mounts",
		})
		_, err := loadConfigWithinDeadline(t)
		require.Error(t, err)
		require.Contains(t, err.Error(), "STORAGE_HOST_MOUNT_ROOT")
	})
}
