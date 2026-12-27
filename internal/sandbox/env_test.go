package sandbox

import (
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestApplyEgressEnvProtectsProxyAndCA(t *testing.T) {
	att := &egress.Attachment{
		CACertPEM: []byte("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"),
		Env: map[string]string{
			"HTTP_PROXY":  "http://10.200.0.1:31280",
			"HTTPS_PROXY": "http://10.200.0.1:31280",
			"http_proxy":  "http://10.200.0.1:31280",
			"https_proxy": "http://10.200.0.1:31280",
			"NO_PROXY":    "localhost,127.0.0.1",
			"no_proxy":    "localhost,127.0.0.1",
		},
	}
	reqEnv := []string{
		"APP_MODE=prod",
		"HTTP_PROXY=http://attacker.invalid:1",
		"HTTPS_PROXY=http://attacker.invalid:2",
		"http_proxy=http://attacker.invalid:3",
		"https_proxy=http://attacker.invalid:4",
		"NO_PROXY=*",
		"no_proxy=*",
		"SSL_CERT_FILE=/tmp/fake.pem",
		"NODE_EXTRA_CA_CERTS=/tmp/fake.pem",
		"REQUESTS_CA_BUNDLE=/tmp/fake.pem",
	}

	merged := applyEgressEnv(reqEnv, att, "")
	seen := make(map[string]int, len(merged))
	vals := make(map[string]string, len(merged))
	for _, kv := range merged {
		k, v, _ := strings.Cut(kv, "=")
		seen[k]++
		vals[k] = v
		if strings.Contains(v, "attacker") || strings.Contains(v, "fake.pem") {
			t.Errorf("applyEgressEnv leaked override %q", kv)
		}
	}
	for k, cnt := range seen {
		if cnt != 1 {
			t.Errorf("env key %q appeared %d times, want 1", k, cnt)
		}
	}
	if got, want := vals["APP_MODE"], "prod"; got != want {
		t.Errorf("APP_MODE = %q, want %q", got, want)
	}
	if got, want := vals["HTTP_PROXY"], "http://10.200.0.1:31280"; got != want {
		t.Errorf("HTTP_PROXY = %q, want %q", got, want)
	}
	if got, want := vals["HTTPS_PROXY"], "http://10.200.0.1:31280"; got != want {
		t.Errorf("HTTPS_PROXY = %q, want %q", got, want)
	}
	for _, k := range protectedCAEnvKeys {
		if got, want := vals[k], agentproto.DefaultCACertPath; got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}
