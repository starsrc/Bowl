package compute

import (
	"encoding/base64"
	"errors"
	"log/slog"
	"strings"
)

const (
	redactedTokenPlaceholder = "[REDACTED_TOKEN]"
	redactedValuePlaceholder = "[REDACTED]"
	redactedStdinPlaceholder = "[REDACTED_STDIN]"
	minGrantV2PayloadBytes   = 82
	grantV2SigBase64Len      = 43
	grantV2VersionByte       = 2
)

type redactedExecLog struct {
	sandboxID          string
	commandLen         int
	env                []string
	workDir            string
	stdinBytes         int
	background         bool
	autoCheckpoint     bool
	autoCheckpointMode string
}

var _ slog.LogValuer = redactedExecLog{}

func (r redactedExecLog) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("sandbox_id", r.sandboxID),
		slog.Int("command_argc", r.commandLen),
		slog.Any("env_keys", redactedEnvKeys(r.env)),
		slog.String("work_dir", r.workDir),
		slog.Int("stdin_bytes", r.stdinBytes),
		slog.Bool("background", r.background),
		slog.Bool("auto_checkpoint", r.autoCheckpoint),
		slog.String("auto_checkpoint_mode", r.autoCheckpointMode),
	)
}

type redactedPTYSpawnLog struct {
	sandboxID       string
	commandLen      int
	env             []string
	workDir         string
	cols            uint32
	rows            uint32
	scrollbackBytes uint32
}

var _ slog.LogValuer = redactedPTYSpawnLog{}

func (r redactedPTYSpawnLog) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("sandbox_id", r.sandboxID),
		slog.Int("command_argc", r.commandLen),
		slog.Any("env_keys", redactedEnvKeys(r.env)),
		slog.String("work_dir", r.workDir),
		slog.Uint64("cols", uint64(r.cols)),
		slog.Uint64("rows", uint64(r.rows)),
		slog.Uint64("scrollback_bytes", uint64(r.scrollbackBytes)),
	)
}

type redactedStdinLog struct {
	sandboxID string
	procID    string
	dataBytes int
	closeEOF  bool
}

var _ slog.LogValuer = redactedStdinLog{}

func (r redactedStdinLog) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("sandbox_id", r.sandboxID),
		slog.String("proc_id", r.procID),
		slog.Int("data_bytes", r.dataBytes),
		slog.Bool("close_eof", r.closeEOF),
	)
}

func redactedEnvKeys(env []string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(env))
	for _, entry := range env {
		key, _, hasEq := strings.Cut(entry, "=")
		if hasEq && key != "" {
			keys = append(keys, key)
		} else {
			keys = append(keys, redactedValuePlaceholder)
		}
	}
	return keys
}

func extractEnvValues(env []string) []string {
	if len(env) == 0 {
		return nil
	}
	vals := make([]string, 0, len(env))
	for _, entry := range env {
		_, val, hasEq := strings.Cut(entry, "=")
		if hasEq && val != "" {
			vals = append(vals, val)
		} else if !hasEq && entry != "" {
			vals = append(vals, entry)
		}
	}
	return vals
}

func SanitizeText(raw string, env []string, stdin []byte) string {
	if raw == "" {
		return ""
	}
	out := redactGrantV2Tokens(raw)
	out = redactBearerTokens(out)
	out = redactPreviewTokens(out)
	for _, v := range extractEnvValues(env) {
		if v != "" {
			out = strings.ReplaceAll(out, v, redactedValuePlaceholder)
		}
	}
	if len(stdin) > 0 {
		stdinStr := string(stdin)
		if stdinStr != "" {
			out = strings.ReplaceAll(out, stdinStr, redactedStdinPlaceholder)
		}
	}
	return out
}

func sanitizeErr(err error, env []string, stdin []byte) error {
	if err == nil {
		return nil
	}
	clean := SanitizeText(err.Error(), env, stdin)
	if clean == err.Error() {
		return err
	}
	return errors.New(clean)
}

func isBase64URLChar(b byte) bool {
	return (b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9') ||
		b == '-' || b == '_'
}

func looksLikeGrantV2Token(candidate string) bool {
	payloadPart, sigPart, ok := strings.Cut(candidate, ".")
	if !ok || len(sigPart) != grantV2SigBase64Len || strings.ContainsRune(sigPart, '.') {
		return false
	}
	if len(payloadPart) < 100 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(payloadPart)
	if err != nil || len(payload) < minGrantV2PayloadBytes || payload[0] != grantV2VersionByte {
		return false
	}
	sig, err := base64.RawURLEncoding.DecodeString(sigPart)
	return err == nil && len(sig) == 32
}

func redactGrantV2Tokens(raw string) string {
	if !strings.ContainsRune(raw, '.') {
		return raw
	}
	var b strings.Builder
	b.Grow(len(raw))
	i := 0
	for i < len(raw) {
		if !isBase64URLChar(raw[i]) {
			b.WriteByte(raw[i])
			i++
			continue
		}
		j := i
		for j < len(raw) && (isBase64URLChar(raw[j]) || raw[j] == '.') {
			j++
		}
		token := raw[i:j]
		if looksLikeGrantV2Token(token) {
			b.WriteString(redactedTokenPlaceholder)
		} else {
			b.WriteString(token)
		}
		i = j
	}
	return b.String()
}

func redactBearerTokens(raw string) string {
	lower := strings.ToLower(raw)
	const prefix = "bearer "
	if !strings.Contains(lower, prefix) {
		return raw
	}
	var b strings.Builder
	b.Grow(len(raw))
	pos := 0
	for {
		idx := strings.Index(lower[pos:], prefix)
		if idx < 0 {
			b.WriteString(raw[pos:])
			break
		}
		start := pos + idx
		b.WriteString(raw[pos : start+len(prefix)])
		valStart := start + len(prefix)
		valEnd := valStart
		for valEnd < len(raw) && raw[valEnd] != ' ' && raw[valEnd] != '\t' && raw[valEnd] != '\n' && raw[valEnd] != '\r' && raw[valEnd] != '"' && raw[valEnd] != '\'' && raw[valEnd] != ',' && raw[valEnd] != ';' {
			valEnd++
		}
		if valEnd > valStart {
			b.WriteString(redactedTokenPlaceholder)
		}
		pos = valEnd
	}
	return b.String()
}

var previewTokenPrefixes = []string{
	"bowl_preview_token=",
	"x-bowl-preview-token:",
	"x-bowl-preview-token=",
	"preview_token=",
	"preview_token:",
	"?token=",
	"&token=",
}

func redactPreviewTokens(raw string) string {
	out := raw
	for _, prefix := range previewTokenPrefixes {
		out = redactAfterPrefix(out, prefix)
	}
	return out
}

func redactAfterPrefix(raw, prefix string) string {
	lower := strings.ToLower(raw)
	if !strings.Contains(lower, prefix) {
		return raw
	}
	var b strings.Builder
	b.Grow(len(raw))
	pos := 0
	for {
		idx := strings.Index(lower[pos:], prefix)
		if idx < 0 {
			b.WriteString(raw[pos:])
			break
		}
		start := pos + idx
		valStart := start + len(prefix)
		b.WriteString(raw[pos:valStart])
		for valStart < len(raw) && (raw[valStart] == ' ' || raw[valStart] == '\t') {
			b.WriteByte(raw[valStart])
			valStart++
		}
		valEnd := valStart
		for valEnd < len(raw) && raw[valEnd] != ' ' && raw[valEnd] != '\t' && raw[valEnd] != '\n' && raw[valEnd] != '\r' && raw[valEnd] != '"' && raw[valEnd] != '\'' && raw[valEnd] != ',' && raw[valEnd] != ';' && raw[valEnd] != '&' && raw[valEnd] != '#' {
			valEnd++
		}
		if valEnd > valStart {
			b.WriteString(redactedTokenPlaceholder)
		}
		pos = valEnd
	}
	return b.String()
}
