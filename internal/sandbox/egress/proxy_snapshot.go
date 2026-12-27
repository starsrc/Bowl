package egress

import (
	"net/http"
	"net/textproto"
	"slices"
	"strings"
)

type runtimeSnapshot struct {
	policy       *CompiledPolicy
	dialer       *SafeDialer
	secrets      []runtimeSecret
	secretValues []string
}

func buildRuntimeSnapshot(policy *CompiledPolicy, dialer *SafeDialer, secrets []runtimeSecret) *runtimeSnapshot {
	copiedSecrets := slices.Clone(secrets)
	secretVals := make([]string, 0, len(copiedSecrets))
	for _, s := range copiedSecrets {
		if s.Value != "" {
			secretVals = append(secretVals, s.Value)
		}
	}
	return &runtimeSnapshot{
		policy:       policy,
		dialer:       dialer,
		secrets:      copiedSecrets,
		secretValues: secretVals,
	}
}

func (s *runtimeSnapshot) secretsForHost(host string) []runtimeSecret {
	if s == nil || len(s.secrets) == 0 {
		return nil
	}
	norm := NormalizeHost(host)
	var matched []runtimeSecret
	for _, sec := range s.secrets {
		if matchAnyPattern(sec.AllowedHosts, norm) {
			matched = append(matched, sec)
		}
	}
	return matched
}

func (s *runtimeSnapshot) hasSecretID(id SecretID) bool {
	if s == nil {
		return false
	}
	return slices.ContainsFunc(s.secrets, func(sec runtimeSecret) bool {
		return sec.ID == id
	})
}

func (s *runtimeSnapshot) detectPlaceholders(headers http.Header, allowedHost string) []SecretID {
	if s == nil || len(s.secrets) == 0 {
		return nil
	}
	normHost := NormalizeHost(allowedHost)
	var leaked []SecretID
	for _, sec := range s.secrets {
		if sec.Placeholder == "" {
			continue
		}
		if normHost != "" && matchAnyPattern(sec.AllowedHosts, normHost) {
			continue
		}
		if headersContainSubstring(headers, sec.Placeholder) {
			leaked = append(leaked, sec.ID)
		}
	}
	return leaked
}

func headersContainSubstring(headers http.Header, substr string) bool {
	for _, vals := range headers {
		for _, v := range vals {
			if strings.Contains(v, substr) {
				return true
			}
		}
	}
	return false
}

func (s *runtimeSnapshot) injectSecrets(host string, headers http.Header) []SecretID {
	matched := s.secretsForHost(host)
	if len(matched) == 0 {
		return nil
	}
	var injected []SecretID
	for _, sec := range matched {
		if injectSecretHeaders(sec, headers) {
			injected = append(injected, sec.ID)
		}
	}
	return injected
}

func injectSecretHeaders(sec runtimeSecret, headers http.Header) bool {
	if sec.Placeholder == "" || len(sec.HeaderNames) == 0 {
		return false
	}
	didInject := false
	for _, name := range sec.HeaderNames {
		canon := textproto.CanonicalMIMEHeaderKey(name)
		vals := headers.Values(canon)
		if len(vals) == 0 {
			continue
		}
		changed := false
		updated := make([]string, len(vals))
		for i, v := range vals {
			if strings.Contains(v, sec.Placeholder) {
				updated[i] = strings.ReplaceAll(v, sec.Placeholder, sec.Value)
				changed = true
				didInject = true
			} else {
				updated[i] = v
			}
		}
		if changed {
			headers[canon] = updated
		}
	}
	return didInject
}
