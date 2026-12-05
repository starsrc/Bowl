package config

import (
	"fmt"
	"path/filepath"
	"strings"
)

type HostMountConfig struct {
	SocketPathVal          string `env:"STORAGE_HOST_SOCKET"`
	MountRootVal           string `env:"STORAGE_HOST_MOUNT_ROOT"`
	AllowOtherVal          bool   `env:"STORAGE_HOST_MOUNT_ALLOW_OTHER"`
	HostMountAllowOtherVal bool   `env:"HOST_MOUNT_ALLOW_OTHER"`
}

func (c HostMountConfig) Enabled() bool {
	return c.SocketPath() != ""
}

func (c HostMountConfig) SocketPath() string {
	trimmed := strings.TrimSpace(c.SocketPathVal)
	if trimmed == "" {
		return ""
	}
	return filepath.Clean(trimmed)
}

func (c HostMountConfig) MountRoot() string {
	trimmed := strings.TrimSpace(c.MountRootVal)
	if trimmed == "" {
		return ""
	}
	return filepath.Clean(trimmed)
}

func (c HostMountConfig) AllowOther() bool {
	return c.AllowOtherVal || c.HostMountAllowOtherVal
}

func (c HostMountConfig) Validate() error {
	if rawSock := strings.TrimSpace(c.SocketPathVal); rawSock != "" {
		if strings.Contains(rawSock, "\x00") {
			return fmt.Errorf("invalid STORAGE_HOST_SOCKET %q: must not contain NUL bytes", rawSock)
		}
		if !filepath.IsAbs(rawSock) {
			return fmt.Errorf("invalid STORAGE_HOST_SOCKET %q: must be an absolute path", rawSock)
		}
	}
	if rawRoot := strings.TrimSpace(c.MountRootVal); rawRoot != "" {
		if strings.Contains(rawRoot, "\x00") {
			return fmt.Errorf("invalid STORAGE_HOST_MOUNT_ROOT %q: must not contain NUL bytes", rawRoot)
		}
		if !filepath.IsAbs(rawRoot) {
			return fmt.Errorf("invalid STORAGE_HOST_MOUNT_ROOT %q: must be an absolute path", rawRoot)
		}
	}
	return nil
}
