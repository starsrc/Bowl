package ingress_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/ingress"
)

const testSandboxDomain = "sandbox.example.com"

func startGuestHTTPServer(t *testing.T, handler http.Handler) string {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
}

func newStaticDialer(targets map[string]string) ingress.GuestDialer {
	return ingress.GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		key := fmt.Sprintf("%s:%d", sandboxID, guestPort)
		addr, ok := targets[key]
		if !ok {
			return nil, fmt.Errorf("unexpected dial target %s", key)
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	})
}

func mustRegister(t *testing.T, store *ingress.MemoryRouteStore, route ingress.Route) {
	t.Helper()
	if err := store.Register(route); err != nil {
		t.Fatalf("store.Register(%q): %v", route.SandboxID, err)
	}
}

func newTestProxy(t *testing.T, opts ingress.ProxyOptions) *ingress.Proxy {
	t.Helper()
	if opts.SandboxDomain == "" {
		opts.SandboxDomain = testSandboxDomain
	}
	proxy, err := ingress.NewProxy(opts)
	if err != nil {
		t.Fatalf("ingress.NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)
	return proxy
}
