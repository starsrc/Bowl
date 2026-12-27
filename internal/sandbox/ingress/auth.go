package ingress

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	HeaderIngressToken = "X-Bowl-Ingress-Token"
	CookieIngressAuth  = "__Host-bowl_ingress"
	AuthExchangePath   = "/_bowl/auth"
	MinAuthSecretBytes = 32
)

var ErrUnauthorized = errors.New("ingress: unauthorized")

const (
	maxAuthFormBytes      = 8 << 10
	maxReplayCacheEntries = 10000
)

func SignToken(secret []byte, sandboxID string, expiry time.Time) (string, error) {
	if len(secret) < MinAuthSecretBytes {
		return "", fmt.Errorf("%w: secret must be at least %d bytes", ErrInvalidInput, MinAuthSecretBytes)
	}
	if !isValidSandboxID(sandboxID) {
		return "", fmt.Errorf("%w: invalid sandbox id %q", ErrInvalidInput, sandboxID)
	}
	expUnix := expiry.Unix()
	if expiry.IsZero() || expUnix <= 0 {
		return "", fmt.Errorf("%w: invalid token expiry", ErrInvalidInput)
	}

	payload := strconv.FormatInt(expUnix, 10) + "." + sandboxID
	mac := computeTokenMAC(secret, payload)
	return payload + "." + hex.EncodeToString(mac), nil
}

func VerifyToken(secret []byte, expectedSandboxID, token string, now time.Time) (time.Time, error) {
	if len(secret) < MinAuthSecretBytes || !isValidSandboxID(expectedSandboxID) || token == "" {
		return time.Time{}, ErrUnauthorized
	}
	if now.IsZero() {
		now = time.Now()
	}

	expStr, rest, ok := strings.Cut(token, ".")
	if !ok {
		return time.Time{}, ErrUnauthorized
	}
	sid, sigHex, ok := strings.Cut(rest, ".")
	if !ok {
		return time.Time{}, ErrUnauthorized
	}
	if expStr == "" || sid == "" || len(sigHex) != sha256.Size*2 || !isLowerHex(sigHex) {
		return time.Time{}, ErrUnauthorized
	}

	expUnix, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || expUnix <= 0 || strconv.FormatInt(expUnix, 10) != expStr {
		return time.Time{}, ErrUnauthorized
	}

	gotMAC, err := hex.DecodeString(sigHex)
	if err != nil || len(gotMAC) != sha256.Size {
		return time.Time{}, ErrUnauthorized
	}

	expectedMAC := computeTokenMAC(secret, expStr+"."+sid)
	if !hmac.Equal(gotMAC, expectedMAC) {
		return time.Time{}, ErrUnauthorized
	}

	if subtle.ConstantTimeCompare([]byte(sid), []byte(expectedSandboxID)) != 1 {
		return time.Time{}, ErrUnauthorized
	}

	exp := time.Unix(expUnix, 0)
	if !now.Before(exp) {
		return time.Time{}, ErrUnauthorized
	}
	return exp, nil
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func computeTokenMAC(secret []byte, payload string) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(payload))
	return mac.Sum(nil)
}

type authMethod int

const (
	authNone authMethod = iota
	authHeader
	authCookie
)

func authenticateRequest(r *http.Request, route Route, now time.Time) (authMethod, error) {
	if route.Public {
		return authNone, nil
	}

	if vals := r.Header.Values(HeaderIngressToken); len(vals) > 0 {
		if len(vals) != 1 {
			return authNone, ErrUnauthorized
		}
		tok := strings.TrimSpace(vals[0])
		if _, err := VerifyToken(route.AuthSecret, route.SandboxID, tok, now); err != nil {
			return authNone, ErrUnauthorized
		}
		return authHeader, nil
	}

	var cookieVal string
	cookieCount := 0
	for _, c := range r.Cookies() {
		if c.Name == CookieIngressAuth {
			cookieCount++
			cookieVal = c.Value
		}
	}
	if cookieCount == 1 && cookieVal != "" {
		if _, err := VerifyToken(route.AuthSecret, route.SandboxID, cookieVal, now); err != nil {
			return authNone, ErrUnauthorized
		}
		return authCookie, nil
	}

	return authNone, ErrUnauthorized
}

func stripIngressCredentials(h http.Header) {
	h.Del(HeaderIngressToken)

	cookieHeaders := h.Values("Cookie")
	if len(cookieHeaders) == 0 {
		return
	}

	kept := make([]string, 0, len(cookieHeaders))
	for _, line := range cookieHeaders {
		for part := range strings.SplitSeq(line, ";") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			name, _, _ := strings.Cut(trimmed, "=")
			if strings.TrimSpace(name) == CookieIngressAuth {
				continue
			}
			kept = append(kept, trimmed)
		}
	}

	h.Del("Cookie")
	if len(kept) > 0 {
		h.Set("Cookie", strings.Join(kept, "; "))
	}
}

func isAllowedUpgradeOrigin(r *http.Request, method authMethod, normalizedHost string) bool {
	if method != authCookie || !isWebSocketOrUpgrade(r) {
		return true
	}
	return r.Header.Get("Origin") == expectedHTTPSOrigin(r.Host, normalizedHost)
}

func isWebSocketOrUpgrade(r *http.Request) bool {
	if hasHeaderToken(r.Header, "Upgrade", "websocket") {
		return true
	}
	if hasHeaderToken(r.Header, "Connection", "upgrade") && strings.TrimSpace(r.Header.Get("Upgrade")) != "" {
		return true
	}
	return false
}

func hasHeaderToken(h http.Header, key, token string) bool {
	for _, val := range h.Values(key) {
		for part := range strings.SplitSeq(val, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func expectedHTTPSOrigin(rawHost, normalizedHost string) string {
	if _, port, err := net.SplitHostPort(strings.TrimSpace(rawHost)); err == nil && port != "" && port != "443" {
		return "https://" + normalizedHost + ":" + port
	}
	return "https://" + normalizedHost
}

func (p *Proxy) handleAuthExchange(w http.ResponseWriter, r *http.Request, route Route) {
	var token, next string
	switch r.Method {
	case http.MethodGet:
		q := r.URL.Query()
		token = strings.TrimSpace(q.Get("token"))
		next = q.Get("next")
	case http.MethodPost:
		r.Body = http.MaxBytesReader(w, r.Body, maxAuthFormBytes)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		token = strings.TrimSpace(r.PostFormValue("token"))
		if token == "" {
			token = strings.TrimSpace(r.URL.Query().Get("token"))
		}
		if token == "" {
			token = strings.TrimSpace(r.Header.Get(HeaderIngressToken))
		}
		next = r.PostFormValue("next")
		if next == "" {
			next = r.URL.Query().Get("next")
		}
	default:
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	now := p.now()
	exp, err := VerifyToken(route.AuthSecret, route.SandboxID, token, now)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !p.replays.consume(token, exp, now) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	maxAge := max(int(exp.Sub(now).Seconds()), 1)

	http.SetCookie(w, &http.Cookie{
		Name:     CookieIngressAuth,
		Value:    token,
		Path:     "/",
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteLaxMode,
	})
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	http.Redirect(w, r, sanitizeNextPath(next), http.StatusSeeOther)
}

func sanitizeNextPath(raw string) string {
	if raw == "" || !strings.HasPrefix(raw, "/") {
		return "/"
	}
	if strings.HasPrefix(raw, "//") || strings.HasPrefix(raw, "/\\") {
		return "/"
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c < 0x20 || c == 0x7f || c == '\\' {
			return "/"
		}
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "" || u.Host != "" || u.Opaque != "" {
		return "/"
	}
	if u.Path == AuthExchangePath || strings.HasPrefix(u.Path, AuthExchangePath+"/") {
		return "/"
	}
	return raw
}

type replayCache struct {
	mu      sync.Mutex
	entries map[[sha256.Size]byte]int64
}

func (c *replayCache) consume(token string, expiry, now time.Time) bool {
	digest := sha256.Sum256([]byte(token))
	nowUnix := now.Unix()
	expUnix := expiry.Unix()

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.entries == nil {
		c.entries = make(map[[sha256.Size]byte]int64)
	}
	if prevExp, exists := c.entries[digest]; exists && prevExp > nowUnix {
		return false
	}
	if len(c.entries) >= maxReplayCacheEntries {
		for k, exp := range c.entries {
			if exp <= nowUnix {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= maxReplayCacheEntries {
			return false
		}
	}
	c.entries[digest] = expUnix
	return true
}
