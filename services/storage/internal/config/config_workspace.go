package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/wschan"
)

type WorkspaceConfig struct {
	AddrVal             string        `env:"STORAGE_WSCHAN_ADDR"`
	TokenSecretVal      string        `env:"STORAGE_WSCHAN_TOKEN_SECRET"`
	TLSCertVal          string        `env:"STORAGE_WSCHAN_TLS_CERT"`
	TLSKeyVal           string        `env:"STORAGE_WSCHAN_TLS_KEY"`
	TLSClientCAVal      string        `env:"STORAGE_WSCHAN_TLS_CLIENT_CA"`
	AllowInsecureTCPVal bool          `env:"STORAGE_WSCHAN_ALLOW_INSECURE_TCP"`
	ReadTimeoutVal      time.Duration `env:"STORAGE_WSCHAN_READ_TIMEOUT"`
	WriteTimeoutVal     time.Duration `env:"STORAGE_WSCHAN_WRITE_TIMEOUT"`
}

var _ slog.LogValuer = WorkspaceConfig{}

func (c WorkspaceConfig) Enabled() bool {
	return c.Addr() != ""
}

func (c WorkspaceConfig) Addr() string {
	return strings.TrimSpace(c.AddrVal)
}

func (c WorkspaceConfig) TokenSecret() string {
	return strings.TrimSpace(c.TokenSecretVal)
}

func (c WorkspaceConfig) TLSCert() string {
	return strings.TrimSpace(c.TLSCertVal)
}

func (c WorkspaceConfig) TLSKey() string {
	return strings.TrimSpace(c.TLSKeyVal)
}

func (c WorkspaceConfig) TLSClientCA() string {
	return strings.TrimSpace(c.TLSClientCAVal)
}

func (c WorkspaceConfig) AllowInsecureTCP() bool {
	return c.AllowInsecureTCPVal
}

func (c WorkspaceConfig) ReadTimeout() time.Duration {
	return c.ReadTimeoutVal
}

func (c WorkspaceConfig) WriteTimeout() time.Duration {
	return c.WriteTimeoutVal
}

func (c WorkspaceConfig) Validate() error {
	if c.ReadTimeoutVal < 0 {
		return fmt.Errorf("invalid STORAGE_WSCHAN_READ_TIMEOUT %s: must be non-negative", c.ReadTimeoutVal)
	}
	if c.WriteTimeoutVal < 0 {
		return fmt.Errorf("invalid STORAGE_WSCHAN_WRITE_TIMEOUT %s: must be non-negative", c.WriteTimeoutVal)
	}

	cert := c.TLSCert()
	key := c.TLSKey()
	clientCA := c.TLSClientCA()
	if (cert != "") != (key != "") {
		return errors.New("STORAGE_WSCHAN_TLS_CERT and STORAGE_WSCHAN_TLS_KEY must be configured together")
	}
	if clientCA != "" && (cert == "" || key == "") {
		return errors.New("STORAGE_WSCHAN_TLS_CLIENT_CA requires STORAGE_WSCHAN_TLS_CERT and STORAGE_WSCHAN_TLS_KEY")
	}

	addr := c.Addr()
	if addr == "" {
		return nil
	}

	ep, err := wschan.ParseAddr(addr)
	if err != nil {
		return fmt.Errorf("invalid STORAGE_WSCHAN_ADDR %q: %w", addr, err)
	}

	switch ep.Kind {
	case wschan.TransportTCP:
		if !wschan.IsLoopbackHost(ep.Host) && !c.AllowInsecureTCP() {
			return fmt.Errorf("non-loopback plaintext STORAGE_WSCHAN_ADDR %q requires tls:// or STORAGE_WSCHAN_ALLOW_INSECURE_TCP=true", addr)
		}
	case wschan.TransportTLS:
		if cert == "" || key == "" {
			return errors.New("tls:// STORAGE_WSCHAN_ADDR requires STORAGE_WSCHAN_TLS_CERT and STORAGE_WSCHAN_TLS_KEY")
		}
		if c.TokenSecret() == "" {
			return errors.New("tls:// STORAGE_WSCHAN_ADDR requires STORAGE_WSCHAN_TOKEN_SECRET")
		}
	case wschan.TransportUnix, wschan.TransportVsock:
	}

	return nil
}

func (c WorkspaceConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Bool("enabled", c.Enabled()),
		slog.String("addr", c.Addr()),
		slog.String("token_secret", redactCredential(c.TokenSecret())),
		slog.String("tls_cert", c.TLSCert()),
		slog.String("tls_key", c.TLSKey()),
		slog.String("tls_client_ca", c.TLSClientCA()),
		slog.Bool("allow_insecure_tcp", c.AllowInsecureTCP()),
		slog.Duration("read_timeout", c.ReadTimeout()),
		slog.Duration("write_timeout", c.WriteTimeout()),
	)
}
