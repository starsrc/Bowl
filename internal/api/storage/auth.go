package storage

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"connectrpc.com/connect"

	"github.com/starsrc/bowl/internal/config"
)

type mtlsVerifiedContextKey struct{}

func withMTLSVerified(ctx context.Context, verified bool) context.Context {
	return context.WithValue(ctx, mtlsVerifiedContextKey{}, verified)
}

func isMTLSVerified(ctx context.Context) bool {
	verified, ok := ctx.Value(mtlsVerifiedContextKey{}).(bool)
	return ok && verified
}

func wrapMTLSContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		verified := r.TLS != nil && len(r.TLS.VerifiedChains) > 0
		next.ServeHTTP(w, r.WithContext(withMTLSVerified(r.Context(), verified)))
	})
}

func constantTimeEqual(a, b string) bool {
	return a != "" && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func extractBearerToken(headers http.Header) (string, bool) {
	if headers == nil {
		return "", false
	}
	values := headers.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, rest, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	if rest == "" || strings.TrimSpace(rest) != rest {
		return "", false
	}
	return rest, true
}

type authInterceptor struct {
	expectedToken string
	requireMTLS   bool
}

func NewAuthInterceptor(auth config.AuthConfig) connect.Interceptor {
	return authInterceptor{
		expectedToken: auth.Token(),
		requireMTLS:   auth.HasMTLS(),
	}
}

func (a authInterceptor) authenticate(ctx context.Context, headers http.Header) error {
	if a.requireMTLS && !isMTLSVerified(ctx) {
		return connect.NewError(connect.CodeUnauthenticated, errors.New("valid client certificate required"))
	}
	if a.expectedToken != "" {
		provided, ok := extractBearerToken(headers)
		if !ok || !constantTimeEqual(provided, a.expectedToken) {
			return connect.NewError(connect.CodeUnauthenticated, errors.New("missing or invalid bearer token"))
		}
	}
	return nil
}

func (a authInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		var headers http.Header
		if req != nil {
			headers = req.Header()
		}
		if err := a.authenticate(ctx, headers); err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
}

func (a authInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		return next(ctx, spec)
	}
}

func (a authInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		var headers http.Header
		if conn != nil {
			headers = conn.RequestHeader()
		}
		if err := a.authenticate(ctx, headers); err != nil {
			return err
		}
		return next(ctx, conn)
	}
}

func wrapAdminAuth(expectedToken string, next http.Handler) http.Handler {
	if expectedToken == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		provided, ok := extractBearerToken(r.Header)
		if !ok || !constantTimeEqual(provided, expectedToken) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="bowl-admin"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
