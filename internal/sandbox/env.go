package sandbox

import (
	"maps"
	"slices"
	"strings"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
)

var protectedCAEnvKeys = [...]string{
	"SSL_CERT_FILE",
	"NODE_EXTRA_CA_CERTS",
	"REQUESTS_CA_BUNDLE",
}

func isProtectedProxyEnvKey(key string) bool {
	switch strings.ToUpper(key) {
	case "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY":
		return true
	default:
		return false
	}
}

func isProtectedCAEnvKey(key string) bool {
	return slices.Contains(protectedCAEnvKeys[:], key)
}

func appendFormattedEnv(dst []string, env map[string]string) []string {
	for _, k := range slices.Sorted(maps.Keys(env)) {
		dst = append(dst, k+"="+env[k])
	}
	return dst
}

func formatEnvMap(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	return appendFormattedEnv(make([]string, 0, len(env)), env)
}

func mergeStartEnv(userEnv map[string]string, egressAtt *egress.Attachment) map[string]string {
	merged := make(map[string]string, len(userEnv)+8)
	for k, v := range userEnv {
		if egressAtt != nil && isProtectedProxyEnvKey(k) {
			continue
		}
		merged[k] = v
	}
	if egressAtt == nil {
		return merged
	}
	maps.Copy(merged, egressAtt.Env)
	if len(egressAtt.CACertPEM) > 0 {
		for _, k := range protectedCAEnvKeys {
			merged[k] = agentproto.DefaultCACertPath
		}
	}
	return merged
}

func mergeExecEnv(baseEnv, reqEnv []string, egressAtt *egress.Attachment, caCertPath string) []string {
	combined := make([]string, 0, len(baseEnv)+len(reqEnv))
	idxByKey := make(map[string]int, len(baseEnv)+len(reqEnv))
	appendLayer := func(entries []string) {
		for _, kv := range entries {
			k, _, ok := strings.Cut(kv, "=")
			if !ok {
				combined = append(combined, kv)
				continue
			}
			if idx, exists := idxByKey[k]; exists {
				combined[idx] = kv
				continue
			}
			idxByKey[k] = len(combined)
			combined = append(combined, kv)
		}
	}
	appendLayer(baseEnv)
	appendLayer(reqEnv)
	if egressAtt != nil {
		return applyEgressEnv(combined, egressAtt, caCertPath)
	}
	return combined
}

func applyEgressEnv(reqEnv []string, egressAtt *egress.Attachment, caCertPath string) []string {
	if egressAtt == nil {
		return reqEnv
	}
	hasCA := len(egressAtt.CACertPEM) > 0
	if hasCA && caCertPath == "" {
		caCertPath = agentproto.DefaultCACertPath
	}

	out := make([]string, 0, len(reqEnv)+len(egressAtt.Env)+len(protectedCAEnvKeys))
	for _, kv := range reqEnv {
		key, _, _ := strings.Cut(kv, "=")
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

	out = appendFormattedEnv(out, egressAtt.Env)
	if hasCA {
		for _, k := range protectedCAEnvKeys {
			out = append(out, k+"="+caCertPath)
		}
	}
	return out
}
