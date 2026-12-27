package sandbox

import (
	"maps"
	"slices"
	"strings"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

const defaultGuestCACertPath = "/run/bowl-egress-ca.pem"

func isProtectedProxyEnvKey(key string) bool {
	switch strings.ToUpper(key) {
	case "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY":
		return true
	default:
		return false
	}
}

func isProtectedCAEnvKey(key string) bool {
	switch key {
	case "SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS", "REQUESTS_CA_BUNDLE":
		return true
	default:
		return false
	}
}

func mergeStartEnv(userEnv map[string]string, egressAtt *egress.Attachment) map[string]string {
	merged := make(map[string]string, len(userEnv)+8)
	for k, v := range userEnv {
		if egressAtt != nil && isProtectedProxyEnvKey(k) {
			continue
		}
		merged[k] = v
	}
	if egressAtt != nil {
		maps.Copy(merged, egressAtt.Env)
		if len(egressAtt.CACertPEM) > 0 {
			merged["SSL_CERT_FILE"] = defaultGuestCACertPath
			merged["NODE_EXTRA_CA_CERTS"] = defaultGuestCACertPath
			merged["REQUESTS_CA_BUNDLE"] = defaultGuestCACertPath
		}
	}
	return merged
}

func formatEnvMap(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}

func mergeSandboxExecEnv(baseEnv, reqEnv []string, egressAtt *egress.Attachment, caCertPath string) []string {
	combined := make([]string, 0, len(baseEnv)+len(reqEnv))
	idxByKey := make(map[string]int, len(baseEnv)+len(reqEnv))
	appendLayer := func(layer []string) {
		for _, kv := range layer {
			k, _, ok := strings.Cut(kv, "=")
			if !ok {
				combined = append(combined, kv)
				continue
			}
			if idx, exists := idxByKey[k]; exists {
				combined[idx] = kv
			} else {
				idxByKey[k] = len(combined)
				combined = append(combined, kv)
			}
		}
	}
	appendLayer(baseEnv)
	appendLayer(reqEnv)
	if egressAtt != nil {
		return mergeExecEnv(combined, egressAtt, caCertPath)
	}
	return combined
}

func mergeExecEnv(reqEnv []string, egressAtt *egress.Attachment, caCertPath string) []string {
	if egressAtt == nil {
		return reqEnv
	}
	hasCA := len(egressAtt.CACertPEM) > 0
	if hasCA && caCertPath == "" {
		caCertPath = defaultGuestCACertPath
	}

	out := make([]string, 0, len(reqEnv)+len(egressAtt.Env)+3)
	for _, kv := range reqEnv {
		key := kv
		if before, _, ok := strings.Cut(kv, "="); ok {
			key = before
		}
		if isProtectedProxyEnvKey(key) {
			continue
		}
		if _, managed := egressAtt.Env[key]; managed {
			continue
		}
		if hasCA && isProtectedCAEnvKey(key) {
			continue
		}
		out = append(out, kv)
	}

	if len(egressAtt.Env) > 0 {
		keys := make([]string, 0, len(egressAtt.Env))
		for k := range egressAtt.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			out = append(out, k+"="+egressAtt.Env[k])
		}
	}
	if hasCA {
		out = append(out,
			"SSL_CERT_FILE="+caCertPath,
			"NODE_EXTRA_CA_CERTS="+caCertPath,
			"REQUESTS_CA_BUNDLE="+caCertPath,
		)
	}
	return out
}
