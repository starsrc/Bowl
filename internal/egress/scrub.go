package egress

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

const (
	RedactedPlaceholder        = "[REDACTED_BY_BOWL]"
	DefaultMaxInspectBodyBytes = 8 << 20
)

func ScrubBytes(data []byte, secrets [][]byte) []byte {
	if len(data) == 0 || len(secrets) == 0 {
		return data
	}
	needles := buildScrubNeedles(secrets)
	if len(needles) == 0 {
		return data
	}
	out := data
	repl := []byte(RedactedPlaceholder)
	for _, needle := range needles {
		if bytes.Contains(out, needle) {
			out = bytes.ReplaceAll(out, needle, repl)
		}
	}
	return out
}

func ScrubString(s string, secrets [][]byte) string {
	if s == "" || len(secrets) == 0 {
		return s
	}
	return string(ScrubBytes([]byte(s), secrets))
}

func ScrubHeader(h http.Header, secrets [][]byte) {
	if len(h) == 0 || len(secrets) == 0 {
		return
	}
	needles := buildScrubNeedles(secrets)
	if len(needles) == 0 {
		return
	}
	repl := []byte(RedactedPlaceholder)
	for k, vals := range h {
		for i, v := range vals {
			b := []byte(v)
			changed := false
			for _, needle := range needles {
				if bytes.Contains(b, needle) {
					b = bytes.ReplaceAll(b, needle, repl)
					changed = true
				}
			}
			if changed {
				h[k][i] = string(b)
			}
		}
	}
}

func DecodeBoundedResponseBody(body io.Reader, contentEncoding string, maxBytes int64) (decoded []byte, wasGzip bool, err error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxInspectBodyBytes
	}
	if body == nil {
		return nil, false, nil
	}
	enc := strings.ToLower(strings.TrimSpace(contentEncoding))
	switch enc {
	case "", "identity":
		raw, err := io.ReadAll(io.LimitReader(body, maxBytes+1))
		if err != nil {
			return nil, false, fmt.Errorf("read response body: %w", err)
		}
		if int64(len(raw)) > maxBytes {
			return nil, false, ErrResponseTooLarge
		}
		return raw, false, nil
	case "gzip":
		compressedLimit := max(maxBytes+64, 4096)
		limitedCompressed := &io.LimitedReader{R: body, N: compressedLimit + 1}
		gz, err := gzip.NewReader(limitedCompressed)
		if err != nil {
			if limitedCompressed.N <= 0 {
				return nil, true, ErrResponseTooLarge
			}
			return nil, true, fmt.Errorf("open gzip response body: %w", err)
		}
		defer func() { _ = gz.Close() }()
		decoded, err := io.ReadAll(io.LimitReader(gz, maxBytes+1))
		if err != nil {
			if limitedCompressed.N <= 0 {
				return nil, true, ErrResponseTooLarge
			}
			return nil, true, fmt.Errorf("decompress gzip response body: %w", err)
		}
		if int64(len(decoded)) > maxBytes {
			return nil, true, ErrResponseTooLarge
		}
		return decoded, true, nil
	default:
		return nil, false, fmt.Errorf("%w: %q", ErrUnsupportedContentEncoding, enc)
	}
}

func buildScrubNeedles(secrets [][]byte) [][]byte {
	seen := make(map[string]struct{})
	needles := make([][]byte, 0, len(secrets)*10)
	add := func(v string) {
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		needles = append(needles, []byte(v))
	}

	for _, sec := range secrets {
		if len(sec) == 0 {
			continue
		}
		raw := string(sec)
		add(raw)
		add(base64.StdEncoding.EncodeToString(sec))
		add(base64.RawStdEncoding.EncodeToString(sec))
		add(base64.URLEncoding.EncodeToString(sec))
		add(base64.RawURLEncoding.EncodeToString(sec))
		qEsc := url.QueryEscape(raw)
		add(qEsc)
		add(lowerPercentEscapes(qEsc))
		pEsc := url.PathEscape(raw)
		add(pEsc)
		add(lowerPercentEscapes(pEsc))
		hexLow := hex.EncodeToString(sec)
		add(hexLow)
		add(strings.ToUpper(hexLow))
	}

	slices.SortFunc(needles, func(a, b []byte) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return bytes.Compare(a, b)
	})
	return needles
}

func lowerPercentEscapes(s string) string {
	if !strings.ContainsRune(s, '%') {
		return s
	}
	b := []byte(s)
	for i := 0; i+2 < len(b); i++ {
		if b[i] == '%' {
			b[i+1] = toLowerASCII(b[i+1])
			b[i+2] = toLowerASCII(b[i+2])
			i += 2
		}
	}
	return string(b)
}

func toLowerASCII(c byte) byte {
	if c >= 'A' && c <= 'F' {
		return c + ('a' - 'A')
	}
	return c
}
