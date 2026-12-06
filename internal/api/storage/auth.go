package storage

import (
	"net/http"

	"connectrpc.com/connect"

	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/config"
)

func wrapMTLSContext(next http.Handler) http.Handler {
	return httpauth.WrapMTLSContext(next)
}

func NewAuthInterceptor(auth config.AuthConfig) connect.Interceptor {
	return httpauth.NewConnectInterceptor(auth)
}

func wrapAdminAuth(expectedToken string, next http.Handler) http.Handler {
	return httpauth.WrapAdminAuth(expectedToken, next)
}
