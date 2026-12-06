package httpauth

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

func WithMTLSVerified(ctx context.Context, verified bool) context.Context {
	return context.WithValue(ctx, mtlsVerifiedContextKey{}, verified)
}

func IsMTLSVerified(ctx context.Context) bool {
	verified, ok := ctx.Value(mtlsVerifiedContextKey{}).(bool)
	return ok && verified
}

func WrapMTLSContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		verified := r.TLS != nil && len(r.TLS.VerifiedChains) > 0
		next.ServeHTTP(w, r.WithContext(WithMTLSVerified(r.Context(), verified)))
	})
}

func ConstantTimeEqual(a, b string) bool {
	return a != "" && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func ExtractBearerToken(headers http.Header) (string, bool) {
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

type Authenticator struct {
	expectedToken string
	requireMTLS   bool
}

func NewAuthenticator(auth config.AuthConfig) Authenticator {
	return Authenticator{
		expectedToken: auth.Token(),
		requireMTLS:   auth.HasMTLS(),
	}
}

func (a Authenticator) Enabled() bool {
	return a.expectedToken != "" || a.requireMTLS
}

func (a Authenticator) Authenticate(ctx context.Context, headers http.Header) error {
	if a.requireMTLS && !IsMTLSVerified(ctx) {
		return errors.New("valid client certificate required")
	}
	if a.expectedToken != "" {
		provided, ok := ExtractBearerToken(headers)
		if !ok || !ConstantTimeEqual(provided, a.expectedToken) {
			return errors.New("missing or invalid bearer token")
		}
	}
	return nil
}

func (a Authenticator) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		var headers http.Header
		if req != nil {
			headers = req.Header()
		}
		if err := a.Authenticate(ctx, headers); err != nil {
			return nil, connect.NewError(connect.CodeUnauthenticated, err)
		}
		return next(ctx, req)
	}
}

func (a Authenticator) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		return next(ctx, spec)
	}
}

func (a Authenticator) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		var headers http.Header
		if conn != nil {
			headers = conn.RequestHeader()
		}
		if err := a.Authenticate(ctx, headers); err != nil {
			return connect.NewError(connect.CodeUnauthenticated, err)
		}
		return next(ctx, conn)
	}
}

func NewConnectInterceptor(auth config.AuthConfig) connect.Interceptor {
	return NewAuthenticator(auth)
}

func WrapHTTP(auth config.AuthConfig, next http.Handler) http.Handler {
	authenticator := NewAuthenticator(auth)
	if !authenticator.Enabled() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if authenticator.requireMTLS && r.TLS != nil && len(r.TLS.VerifiedChains) > 0 && !IsMTLSVerified(ctx) {
			ctx = WithMTLSVerified(ctx, true)
		}
		if err := authenticator.Authenticate(ctx, r.Header); err != nil {
			if authenticator.expectedToken != "" {
				w.Header().Set("WWW-Authenticate", `Bearer realm="bowl"`)
			}
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func WrapAdminAuth(expectedToken string, next http.Handler) http.Handler {
	if expectedToken == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		provided, ok := ExtractBearerToken(r.Header)
		if !ok || !ConstantTimeEqual(provided, expectedToken) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="bowl-admin"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
