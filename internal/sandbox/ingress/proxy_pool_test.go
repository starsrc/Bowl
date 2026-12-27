package ingress

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

const poolTestDomain = "sandbox.example.com"

func TestProxy_PerSandboxTransportIsolation(t *testing.T) {
	t.Parallel()

	var sb1Dials, sb2Dials atomic.Int32
	guest1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("from-sb1"))
	}))
	t.Cleanup(guest1.Close)
	guest2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("from-sb2"))
	}))
	t.Cleanup(guest2.Close)

	dialer := GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		var d net.Dialer
		switch sandboxID {
		case "sb1":
			sb1Dials.Add(1)
			return d.DialContext(ctx, "tcp", guest1.Listener.Addr().String())
		case "sb2":
			sb2Dials.Add(1)
			return d.DialContext(ctx, "tcp", guest2.Listener.Addr().String())
		default:
			return nil, fmt.Errorf("unknown sandbox %s", sandboxID)
		}
	})

	store := NewMemoryRouteStore()
	if err := store.Register(Route{SandboxID: "sb1", ExposedPorts: map[uint16]struct{}{8000: {}}, Public: true}); err != nil {
		t.Fatalf("Register sb1: %v", err)
	}
	if err := store.Register(Route{SandboxID: "sb2", ExposedPorts: map[uint16]struct{}{8000: {}}, Public: true}); err != nil {
		t.Fatalf("Register sb2: %v", err)
	}

	proxy, err := NewProxy(ProxyOptions{
		SandboxDomain:     poolTestDomain,
		Store:             store,
		Dialer:            dialer,
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	call := func(host string) (int, string) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+host+"/", nil)
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}

	if code, body := call("8000-sb1." + poolTestDomain); code != http.StatusOK || body != "from-sb1" {
		t.Fatalf("sb1 first call = (%d, %q), want (%d, %q)", code, body, http.StatusOK, "from-sb1")
	}
	if code, body := call("8000-sb2." + poolTestDomain); code != http.StatusOK || body != "from-sb2" {
		t.Fatalf("sb2 first call = (%d, %q), want (%d, %q)", code, body, http.StatusOK, "from-sb2")
	}
	if sb1Dials.Load() != 1 || sb2Dials.Load() != 1 {
		t.Fatalf("dials = (sb1=%d, sb2=%d), want (1, 1)", sb1Dials.Load(), sb2Dials.Load())
	}

	proxy.mu.Lock()
	tr1 := proxy.pools["sb1"].transport
	tr2 := proxy.pools["sb2"].transport
	proxy.mu.Unlock()
	if tr1 == nil || tr2 == nil || tr1 == tr2 {
		t.Fatalf("sandbox transports = (%p, %p), want distinct non-nil instances", tr1, tr2)
	}

	if code, body := call("8000-sb1." + poolTestDomain); code != http.StatusOK || body != "from-sb1" {
		t.Fatalf("sb1 second call = (%d, %q), want (%d, %q)", code, body, http.StatusOK, "from-sb1")
	}
	if got := sb1Dials.Load(); got != 1 {
		t.Fatalf("sb1 dials after keep-alive reuse = %d, want 1", got)
	}

	store.Unregister("sb1")
	proxy.mu.Lock()
	_, exists := proxy.pools["sb1"]
	proxy.mu.Unlock()
	if exists {
		t.Fatalf("sb1 pool still present after Unregister, want evicted")
	}
	if code, _ := call("8000-sb1." + poolTestDomain); code != http.StatusNotFound {
		t.Fatalf("unregistered sb1 status = %d, want %d", code, http.StatusNotFound)
	}

	if err := store.Register(Route{SandboxID: "sb1", ExposedPorts: map[uint16]struct{}{8000: {}}, Public: true}); err != nil {
		t.Fatalf("re-Register sb1: %v", err)
	}
	if code, body := call("8000-sb1." + poolTestDomain); code != http.StatusOK || body != "from-sb1" {
		t.Fatalf("sb1 after re-register = (%d, %q), want (%d, %q)", code, body, http.StatusOK, "from-sb1")
	}
	if got := sb1Dials.Load(); got != 2 {
		t.Fatalf("sb1 dials after Unregister+Register = %d, want 2", got)
	}
	proxy.mu.Lock()
	tr1New := proxy.pools["sb1"].transport
	proxy.mu.Unlock()
	if tr1New == tr1 {
		t.Fatalf("sb1 transport after re-register reused old instance %p, want new instance", tr1)
	}

	store.Unregister("sb2")
	if _, ok := store.Lookup("sb2"); ok {
		t.Errorf("store.Lookup(sb2) = true, want false")
	}
	proxy.mu.Lock()
	_, exists2 := proxy.pools["sb2"]
	proxy.mu.Unlock()
	if exists2 {
		t.Errorf("sb2 pool still present after Unregister, want evicted")
	}
}

func TestProxy_UnregisterPoolRaceNoLeak(t *testing.T) {
	t.Parallel()

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(backend.Close)

	store := NewMemoryRouteStore()
	route := Route{
		SandboxID:    "sbrace",
		ExposedPorts: map[uint16]struct{}{8080: {}},
		Public:       true,
	}
	if err := store.Register(route); err != nil {
		t.Fatalf("Register: %v", err)
	}

	dialer := GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		if sandboxID != "sbrace" || guestPort != 8080 {
			return nil, fmt.Errorf("unexpected dial target %s:%d", sandboxID, guestPort)
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", backend.Listener.Addr().String())
	})

	proxy, err := NewProxy(ProxyOptions{
		SandboxDomain:     poolTestDomain,
		Store:             store,
		Dialer:            dialer,
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	store.Unregister("sbrace")
	if pool := proxy.getOrCreatePool(route); pool != nil {
		t.Fatalf("getOrCreatePool(unregistered) = %+v, want nil", pool)
	}
	proxy.mu.Lock()
	leaked := len(proxy.pools)
	proxy.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("pools count after unregistered getOrCreatePool = %d, want 0", leaked)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	var stopOnce sync.Once
	stopWorkers := func() { stopOnce.Do(func() { close(stop) }) }
	defer func() {
		stopWorkers()
		wg.Wait()
	}()

	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8080-sbrace."+poolTestDomain+"/", nil)
					rec := httptest.NewRecorder()
					proxy.ServeHTTP(rec, req)
				}
			}
		})
	}

	for i := range 100 {
		if err := store.Register(route); err != nil {
			t.Fatalf("Register iter %d: %v", i, err)
		}
		store.Unregister("sbrace")
	}
	stopWorkers()
	wg.Wait()
	store.Unregister("sbrace")

	proxy.mu.Lock()
	remaining := len(proxy.pools)
	proxy.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("pools count after concurrent ServeHTTP + Unregister = %d, want 0", remaining)
	}
}
