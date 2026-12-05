package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"strings"
)

type AuthConfig struct {
	TokenVal                    string `env:"BOWL_AUTH_TOKEN"`
	StorageTokenVal             string `env:"STORAGE_AUTH_TOKEN"`
	TLSCertFileVal              string `env:"BOWL_TLS_CERT_FILE"`
	TLSKeyFileVal               string `env:"BOWL_TLS_KEY_FILE"`
	TLSClientCAFileVal          string `env:"BOWL_TLS_CLIENT_CA_FILE"`
	AllowInsecureLoopbackDevVal bool   `env:"BOWL_ALLOW_INSECURE_LOOPBACK_DEV" envDefault:"false"`
	AdminMetricsTokenVal        string `env:"ADMIN_METRICS_TOKEN"`
	StorageAdminMetricsTokenVal string `env:"STORAGE_ADMIN_METRICS_TOKEN"`
	AdminEnablePprofVal         bool   `env:"ADMIN_ENABLE_PPROF" envDefault:"false"`
	StorageAdminEnablePprofVal  bool   `env:"STORAGE_ADMIN_ENABLE_PPROF" envDefault:"false"`
}

var (
	_ slog.LogValuer = AuthConfig{}
	_ fmt.Stringer   = AuthConfig{}
)

func IsLoopbackHost(host string) bool {
	trimmed := strings.Trim(strings.TrimSpace(host), "[]")
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(trimmed)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

func (c AuthConfig) Token() string {
	if tok := strings.TrimSpace(c.TokenVal); tok != "" {
		return tok
	}
	return strings.TrimSpace(c.StorageTokenVal)
}

func (c AuthConfig) TLSCertFile() string {
	return strings.TrimSpace(c.TLSCertFileVal)
}

func (c AuthConfig) TLSKeyFile() string {
	return strings.TrimSpace(c.TLSKeyFileVal)
}

func (c AuthConfig) TLSClientCAFile() string {
	return strings.TrimSpace(c.TLSClientCAFileVal)
}

func (c AuthConfig) HasTLS() bool {
	return c.TLSCertFile() != "" && c.TLSKeyFile() != ""
}

func (c AuthConfig) HasMTLS() bool {
	return c.HasTLS() && c.TLSClientCAFile() != ""
}

func (c AuthConfig) HasControlPlaneAuth() bool {
	return c.Token() != "" || c.HasMTLS()
}

func (c AuthConfig) AllowInsecureLoopbackDev() bool {
	return c.AllowInsecureLoopbackDevVal
}

func (c AuthConfig) AdminMetricsToken() string {
	if tok := strings.TrimSpace(c.AdminMetricsTokenVal); tok != "" {
		return tok
	}
	return strings.TrimSpace(c.StorageAdminMetricsTokenVal)
}

func (c AuthConfig) AdminEnablePprof() bool {
	return c.AdminEnablePprofVal || c.StorageAdminEnablePprofVal
}

func (c AuthConfig) ValidateTLS() error {
	cert := c.TLSCertFile()
	key := c.TLSKeyFile()
	clientCA := c.TLSClientCAFile()
	if (cert != "") != (key != "") {
		return errors.New("BOWL_TLS_CERT_FILE and BOWL_TLS_KEY_FILE must be configured together")
	}
	if clientCA != "" && (cert == "" || key == "") {
		return errors.New("BOWL_TLS_CLIENT_CA_FILE requires BOWL_TLS_CERT_FILE and BOWL_TLS_KEY_FILE")
	}
	return nil
}

func (c AuthConfig) ValidateAdmin(internalHost string) error {
	if c.AdminEnablePprof() && c.AdminMetricsToken() == "" && !IsLoopbackHost(internalHost) {
		return fmt.Errorf("ADMIN_ENABLE_PPROF requires ADMIN_METRICS_TOKEN or a loopback INTERNAL_SERVER_HOST (127.0.0.1, ::1, or localhost), got %q", internalHost)
	}
	return nil
}

func (c AuthConfig) ValidateForServer(srv ServerConfig) error {
	if err := c.ValidateTLS(); err != nil {
		return err
	}

	if c.AllowInsecureLoopbackDev() && !IsLoopbackHost(srv.ServerHost) {
		return fmt.Errorf("BOWL_ALLOW_INSECURE_LOOPBACK_DEV/--allow-insecure-loopback-dev requires loopback SERVER_HOST (127.0.0.1, ::1, or localhost), got %q", srv.ServerHost)
	}

	if !c.HasControlPlaneAuth() && !c.AllowInsecureLoopbackDev() {
		return errors.New("control-plane auth required: configure BOWL_AUTH_TOKEN (or STORAGE_AUTH_TOKEN), mTLS (BOWL_TLS_CERT_FILE + BOWL_TLS_KEY_FILE + BOWL_TLS_CLIENT_CA_FILE), or enable BOWL_ALLOW_INSECURE_LOOPBACK_DEV/--allow-insecure-loopback-dev on a loopback SERVER_HOST")
	}

	return c.ValidateAdmin(srv.InternalServerHost)
}

func (c AuthConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("token", redactCredential(c.Token())),
		slog.String("tls_cert_file", c.TLSCertFile()),
		slog.String("tls_key_file", c.TLSKeyFile()),
		slog.String("tls_client_ca_file", c.TLSClientCAFile()),
		slog.Bool("allow_insecure_loopback_dev", c.AllowInsecureLoopbackDev()),
		slog.String("admin_metrics_token", redactCredential(c.AdminMetricsToken())),
		slog.Bool("admin_enable_pprof", c.AdminEnablePprof()),
	)
}

func (c AuthConfig) String() string {
	return fmt.Sprintf(
		"AuthConfig{token:%q tls_cert_file:%q tls_key_file:%q tls_client_ca_file:%q allow_insecure_loopback_dev:%t admin_metrics_token:%q admin_enable_pprof:%t}",
		redactCredential(c.Token()),
		c.TLSCertFile(),
		c.TLSKeyFile(),
		c.TLSClientCAFile(),
		c.AllowInsecureLoopbackDev(),
		redactCredential(c.AdminMetricsToken()),
		c.AdminEnablePprof(),
	)
}
