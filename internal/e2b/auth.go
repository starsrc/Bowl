package e2b

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
)

func WriteError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, APIError{
		Code:    status,
		Message: message,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func AuthMiddleware(apiKeys []string, next http.Handler) http.Handler {
	validKeys := make([][]byte, 0, len(apiKeys))
	for _, k := range apiKeys {
		if trimmed := strings.TrimSpace(k); trimmed != "" {
			validKeys = append(validKeys, []byte(trimmed))
		}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := []byte(strings.TrimSpace(r.Header.Get("X-API-Key")))
		if len(got) == 0 || len(validKeys) == 0 {
			WriteError(w, http.StatusUnauthorized, "invalid api key")
			return
		}
		matched := 0
		for _, k := range validKeys {
			matched |= subtle.ConstantTimeCompare(got, k)
		}
		if matched != 1 {
			WriteError(w, http.StatusUnauthorized, "invalid api key")
			return
		}
		next.ServeHTTP(w, r)
	})
}
