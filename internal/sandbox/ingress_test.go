package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/ratelimit"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/sandbox/vmm/vmmtest"
	"github.com/starsrc/bowl/internal/volume"
)

func TestValidateExposedPorts(t *testing.T) {
	invalidCases := []struct {
		name      string
		ports     []uint16
		agentPort uint32
	}{
		{name: "zero_port", ports: []uint16{0}, agentPort: agentproto.DefaultPort},
		{name: "reserved_default", ports: []uint16{5200}, agentPort: agentproto.DefaultPort},
		{name: "reserved_mixed", ports: []uint16{8080, 5200}, agentPort: agentproto.DefaultPort},
		{name: "reserved_ingress", ports: []uint16{uint16(agentproto.IngressPort)}, agentPort: agentproto.DefaultPort},
		{name: "custom_agent_port", ports: []uint16{6000}, agentPort: 6000},
	}
	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if _, _, err := validateExposedPorts(tc.ports, tc.agentPort); !errors.Is(err, ErrInvalidInput) {
				t.Errorf("validateExposedPorts(%v, %d) err = %v, want ErrInvalidInput", tc.ports, tc.agentPort, err)
			}
		})
	}

	t.Run("dedupe_and_sort", func(t *testing.T) {
		ports, set, err := validateExposedPorts([]uint16{8080, 3000, 8080}, agentproto.DefaultPort)
		if err != nil {
			t.Fatalf("validateExposedPorts: %v", err)
		}
		if want := []uint16{3000, 8080}; !slices.Equal(ports, want) {
			t.Errorf("validateExposedPorts ports = %v, want %v", ports, want)
		}
		for _, p := range []uint16{3000, 8080} {
			if _, ok := set[p]; !ok {
				t.Errorf("port %d missing from exposed port set", p)
			}
		}
	})
}

func TestDialIngressEndToEndAndRateLimit(t *testing.T) {
	ctx := t.Context()
	var (
		gotPort  atomic.Uint32
		denyNext atomic.Bool
		pipeWG   sync.WaitGroup
	)
	t.Cleanup(pipeWG.Wait)

	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnDialIngress: func(_ context.Context, _ *vmmtest.FakeVM, port uint32) (net.Conn, error) {
			gotPort.Store(port)
			deny := denyNext.Load()

			clientConn, serverConn := net.Pipe()
			pipeWG.Go(func() {
				defer serverConn.Close()
				line, err := agentproto.ReadLineExact(serverConn, agentproto.IngressHandshakeMaxLineBytes)
				if err != nil {
					return
				}
				if deny || line != "OPEN 8080\n" {
					_, _ = io.WriteString(serverConn, "ERR denied\n")
					return
				}
				_, _ = io.WriteString(serverConn, "OK\n")
				buf := make([]byte, 80*1024)
				if _, err := io.ReadFull(serverConn, buf); err != nil {
					return
				}
				_, _ = serverConn.Write(buf)
			})
			return clientConn, nil
		},
	})

	vm, err := drv.Start(ctx, vmm.StartConfig{SandboxID: "sb-ing-1"})
	if err != nil {
		t.Fatalf("drv.Start: %v", err)
	}
	t.Cleanup(func() { _ = vm.Stop(context.Background()) })

	ports, portSet, err := validateExposedPorts([]uint16{8080}, agentproto.DefaultPort)
	if err != nil {
		t.Fatalf("validateExposedPorts: %v", err)
	}

	mgr := &Manager{
		sandboxes: make(map[ID]*instance),
	}
	inst := &instance{
		id:             "sb-ing-1",
		agentPort:      agentproto.DefaultPort,
		exposedPorts:   ports,
		exposedPortSet: portSet,
		ingressLimiter: newIngressBucket(100 * 1024),
		vm:             vm,
	}
	mgr.sandboxes["sb-ing-1"] = inst

	for _, p := range []uint16{0, 5200, 9999} {
		if _, err := mgr.DialIngress(ctx, "sb-ing-1", p); !errors.Is(err, ErrPortNotExposed) {
			t.Errorf("DialIngress(%d) err = %v, want ErrPortNotExposed", p, err)
		}
	}

	conn, err := mgr.DialIngress(ctx, "sb-ing-1", 8080)
	if err != nil {
		t.Fatalf("DialIngress(8080): %v", err)
	}
	if got, want := gotPort.Load(), uint32(agentproto.IngressPort); got != want {
		t.Errorf("dialed guest port = %d, want %d", got, want)
	}
	if _, ok := conn.(*ratelimit.Conn); !ok {
		t.Errorf("DialIngress conn type = %T, want *ratelimit.Conn", conn)
	}

	payload := make([]byte, 80*1024)
	for i := range payload {
		payload[i] = byte(i & 0xff)
	}
	start := time.Now()
	var (
		writeErr error
		writeWG  sync.WaitGroup
	)
	writeWG.Go(func() {
		_, writeErr = conn.Write(payload)
	})
	echoed := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, echoed); err != nil {
		t.Fatalf("ReadFull: %v", err)
	}
	writeWG.Wait()
	if writeErr != nil {
		t.Fatalf("Write: %v", writeErr)
	}
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond {
		t.Errorf("rate-limited transfer duration = %v, want >= 200ms", elapsed)
	}
	_ = conn.Close()

	denyNext.Store(true)
	if _, err := mgr.DialIngress(ctx, "sb-ing-1", 8080); !errors.Is(err, ErrIngressHandshake) {
		t.Errorf("denied handshake err = %v, want ErrIngressHandshake", err)
	}

	inst.markDestroyed(time.Now().UTC())
	if _, err := mgr.DialIngress(ctx, "sb-ing-1", 8080); !errors.Is(err, ErrNotRunning) {
		t.Errorf("destroyed sandbox DialIngress err = %v, want ErrNotRunning", err)
	}
}

func TestCreateIngressRollbackAfterRegisterOnClose(t *testing.T) {
	memStore := ingress.NewMemoryRouteStore()
	hookStore := &hookRouteStore{RouteStore: memStore}
	mgr := newTestManager(t, ManagerOptions{
		Ingress: hookStore,
	})

	hookStore.onRegister = func(_ ingress.Route) {
		_ = mgr.Close()
	}

	secret := []byte(strings.Repeat("k", ingress.MinAuthSecretBytes))
	_, err := mgr.Create(t.Context(), CreateOptions{
		ID: "sb-close-rb",
		Existing: &ExistingVolumeSpec{
			VolumeID: "vol-1",
			Branch:   "main",
		},
		ExposedPorts: []uint16{8080},
		Ingress: &IngressOptions{
			AuthSecret: secret,
		},
	})
	if !errors.Is(err, ErrClosed) {
		t.Errorf("Create err = %v, want ErrClosed", err)
	}
	if _, ok := memStore.Lookup("sb-close-rb"); ok {
		t.Errorf("ingress route for sb-close-rb was not unregistered during rollback")
	}
}

func TestCreateAutoGeneratesAuthSecretAndMintIngressTokenInMemory(t *testing.T) {
	ctx := t.Context()
	routeStore := ingress.NewMemoryRouteStore()
	mgr := newTestManager(t, ManagerOptions{
		Ingress: routeStore,
	})

	sbPriv, err := mgr.Create(ctx, CreateOptions{
		ID:           "sb-priv-auto",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		VCPUCount:    2,
		MemSizeMiB:   512,
		ExposedPorts: []uint16{8080, 3000},
		Ingress: &IngressOptions{
			Public:         false,
			MaxBytesPerSec: 4096,
		},
	})
	if err != nil {
		t.Fatalf("Create private auto-secret: %v", err)
	}
	if sbPriv.VCPUCount != 2 || sbPriv.MemSizeMiB != 512 {
		t.Errorf("vcpu/mem = (%d, %d), want (2, 512)", sbPriv.VCPUCount, sbPriv.MemSizeMiB)
	}
	if sbPriv.Ingress == nil || sbPriv.Ingress.Public || sbPriv.Ingress.MaxConns != ingress.DefaultMaxConns || sbPriv.Ingress.MaxBytesPerSec != 4096 {
		t.Errorf("IngressSummary = %+v, want private maxConns=%d maxBytesPerSec=4096", sbPriv.Ingress, ingress.DefaultMaxConns)
	}
	if !sbPriv.StoppedAt.IsZero() {
		t.Errorf("running sandbox StoppedAt = %v, want zero", sbPriv.StoppedAt)
	}

	route, ok := routeStore.Lookup(string(sbPriv.ID))
	if !ok {
		t.Fatalf("missing registered route for %s", sbPriv.ID)
	}
	if got, want := len(route.AuthSecret), ingress.MinAuthSecretBytes; got != want {
		t.Errorf("auto-generated AuthSecret len = %d, want %d", got, want)
	}

	beforeMint := time.Now().UTC()
	tokDefault, err := mgr.MintIngressToken(ctx, sbPriv.ID, 0)
	if err != nil {
		t.Fatalf("MintIngressToken(default ttl): %v", err)
	}
	if tokDefault.SandboxID != sbPriv.ID {
		t.Errorf("SandboxID = %s, want %s", tokDefault.SandboxID, sbPriv.ID)
	}
	if want := []uint16{3000, 8080}; !slices.Equal(tokDefault.ExposedPorts, want) {
		t.Errorf("ExposedPorts = %v, want %v", tokDefault.ExposedPorts, want)
	}
	if ttl := tokDefault.ExpiresAt.Sub(beforeMint); ttl < 14*time.Minute || ttl > 16*time.Minute {
		t.Errorf("default TTL = %v, want within [14m, 16m]", ttl)
	}
	verifiedExp, err := ingress.VerifyToken(route.AuthSecret, string(sbPriv.ID), tokDefault.Token, time.Now().UTC())
	if err != nil {
		t.Fatalf("VerifyToken(default): %v", err)
	}
	if !verifiedExp.Equal(tokDefault.ExpiresAt) {
		t.Errorf("verified exp = %v, want %v", verifiedExp, tokDefault.ExpiresAt)
	}

	tokCustom, err := mgr.MintIngressToken(ctx, sbPriv.ID, 2*time.Minute)
	if err != nil {
		t.Fatalf("MintIngressToken(custom ttl): %v", err)
	}
	if _, err := ingress.VerifyToken(route.AuthSecret, string(sbPriv.ID), tokCustom.Token, time.Now().UTC()); err != nil {
		t.Errorf("VerifyToken(custom): %v", err)
	}
	if ttl := tokCustom.ExpiresAt.Sub(beforeMint); ttl < time.Minute || ttl > 3*time.Minute {
		t.Errorf("custom TTL = %v, want within [1m, 3m]", ttl)
	}

	sbPub, err := mgr.Create(ctx, CreateOptions{
		ID:           "sb-pub",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{Public: true, MaxConns: 10},
	})
	if err != nil {
		t.Fatalf("Create public: %v", err)
	}
	if _, err := mgr.MintIngressToken(ctx, sbPub.ID, time.Minute); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("MintIngressToken(public) = %v, want ErrInvalidInput", err)
	}

	sbNoIng, err := mgr.Create(ctx, CreateOptions{
		ID:       "sb-no-ing",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create without ingress: %v", err)
	}
	if sbNoIng.Ingress != nil {
		t.Errorf("sbNoIng.Ingress = %+v, want nil", sbNoIng.Ingress)
	}
	if _, err := mgr.MintIngressToken(ctx, sbNoIng.ID, time.Minute); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("MintIngressToken(no ingress) = %v, want ErrInvalidInput", err)
	}

	if _, err := mgr.MintIngressToken(nil, sbPriv.ID, time.Minute); !errors.Is(err, ErrNilContext) {
		t.Errorf("MintIngressToken(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := mgr.MintIngressToken(ctx, "", time.Minute); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("MintIngressToken(empty id) = %v, want ErrInvalidInput", err)
	}
	if _, err := mgr.MintIngressToken(ctx, "sb-missing", time.Minute); !errors.Is(err, ErrNotFound) {
		t.Errorf("MintIngressToken(missing) = %v, want ErrNotFound", err)
	}

	listRunning, err := mgr.List(ctx, ListOptions{IncludeStopped: false})
	if err != nil || len(listRunning) != 3 {
		t.Errorf("List(false) = (%d, %v), want (3, nil)", len(listRunning), err)
	}
	listAll, err := mgr.List(ctx, ListOptions{IncludeStopped: true})
	if err != nil || len(listAll) != 3 {
		t.Errorf("List(true) = (%d, %v), want (3, nil)", len(listAll), err)
	}

	mgr.mu.RLock()
	instPriv := mgr.sandboxes[sbPriv.ID]
	mgr.mu.RUnlock()
	instPriv.markDestroyed(time.Now().UTC())
	if _, err := mgr.MintIngressToken(ctx, sbPriv.ID, time.Minute); !errors.Is(err, ErrNotRunning) {
		t.Errorf("MintIngressToken(destroyed) = %v, want ErrNotRunning", err)
	}
}

func TestManagerIngressProxyLifecycleValidationRollbackAndFork(t *testing.T) {
	ctx := t.Context()

	guestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Has-Token", strconv.FormatBool(r.Header.Get(ingress.HeaderIngressToken) != ""))
		_, _ = io.WriteString(w, "guest:"+r.URL.Path)
	}))
	t.Cleanup(guestSrv.Close)

	var (
		failNextBootstrap atomic.Bool
		dialWG            sync.WaitGroup
	)
	t.Cleanup(dialWG.Wait)

	mockVMM := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnBootstrap: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
			if failNextBootstrap.Swap(false) {
				return agentproto.BootstrapResponse{}, errors.New("simulated bootstrap failure")
			}
			return agentproto.BootstrapResponse{ExposedPorts: req.ExposedPorts}, nil
		},
		OnDialIngress: func(_ context.Context, _ *vmmtest.FakeVM, port uint32) (net.Conn, error) {
			if port != agentproto.IngressPort {
				return nil, fmt.Errorf("unexpected ingress port %d", port)
			}
			clientConn, serverConn := net.Pipe()
			dialWG.Go(func() {
				defer serverConn.Close()
				line, err := agentproto.ReadLineExact(serverConn, agentproto.IngressHandshakeMaxLineBytes)
				if err != nil {
					return
				}
				if line != "OPEN 8080\n" {
					_, _ = io.WriteString(serverConn, "ERR denied\n")
					return
				}
				_, _ = io.WriteString(serverConn, "OK\n")
				upstream, err := net.Dial("tcp", guestSrv.Listener.Addr().String())
				if err != nil {
					return
				}
				defer upstream.Close()
				var copyWG sync.WaitGroup
				copyWG.Go(func() {
					_, _ = io.Copy(upstream, serverConn)
					if tc, ok := upstream.(*net.TCPConn); ok {
						_ = tc.CloseWrite()
					}
				})
				copyWG.Go(func() {
					_, _ = io.Copy(serverConn, upstream)
				})
				copyWG.Wait()
			})
			return clientConn, nil
		},
	})

	vols := &stubVolumeStore{}
	resolver := func(_ context.Context, imageRef string) (volume.RootfsSource, error) {
		return volume.RootfsSource{ImageRef: imageRef}, nil
	}

	noIngMgr := newTestManager(t, ManagerOptions{
		Volumes: vols,
		VMM:     mockVMM,
		Images:  resolver,
	})
	if noIngMgr.egressMgr != nil {
		t.Errorf("egressMgr = %v, want nil", noIngMgr.egressMgr)
	}

	secret := bytes.Repeat([]byte{0x51}, ingress.MinAuthSecretBytes)
	childSecret := bytes.Repeat([]byte{0x52}, ingress.MinAuthSecretBytes)

	if _, err := noIngMgr.Create(ctx, CreateOptions{
		ID:           "sb-no-store",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{AuthSecret: secret},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("Create(Ingress without RouteStore) err = %v, want ErrInvalidInput", err)
	}

	routeStore := ingress.NewMemoryRouteStore()
	mgr := newTestManager(t, ManagerOptions{
		Volumes: vols,
		Ingress: routeStore,
		VMM:     mockVMM,
		Images:  resolver,
	})

	proxy, err := ingress.NewProxy(ingress.ProxyOptions{
		SandboxDomain:     "sb.example.test",
		Store:             routeStore,
		Dialer:            mgr.IngressDialer(),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("ingress.NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	validationCases := []struct {
		name string
		opts CreateOptions
	}{
		{
			name: "ingress_without_exposed_ports",
			opts: CreateOptions{
				ID:       "sb-no-ports",
				Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
				Ingress:  &IngressOptions{AuthSecret: secret},
			},
		},
		{
			name: "exposed_ports_without_ingress",
			opts: CreateOptions{
				ID:           "sb-fail-closed",
				Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
				ExposedPorts: []uint16{8080},
			},
		},
		{
			name: "short_private_auth_secret",
			opts: CreateOptions{
				ID:           "sb-short-secret",
				Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
				ExposedPorts: []uint16{8080},
				Ingress:      &IngressOptions{AuthSecret: []byte("short")},
			},
		},
		{
			name: "non_dns_sandbox_id",
			opts: CreateOptions{
				ID:           "SB_Invalid_DNS",
				NewVolume:    &NewRootfsVolumeSpec{ImageRef: "alpine:3.20"},
				ExposedPorts: []uint16{8080},
				Ingress:      &IngressOptions{AuthSecret: secret},
			},
		},
	}
	for _, tc := range validationCases {
		t.Run("validation/"+tc.name, func(t *testing.T) {
			if _, err := mgr.Create(ctx, tc.opts); !errors.Is(err, ErrInvalidInput) {
				t.Errorf("Create err = %v, want ErrInvalidInput", err)
			}
			if _, ok := routeStore.Lookup(string(tc.opts.ID)); ok {
				t.Errorf("route leaked for %s", tc.opts.ID)
			}
		})
	}
	if vols.getCalls.Load() != 0 || vols.createCalls.Load() != 0 {
		t.Errorf("early validation touched volumes: getCalls=%d createCalls=%d, want 0, 0", vols.getCalls.Load(), vols.createCalls.Load())
	}

	failNextBootstrap.Store(true)
	if _, err := mgr.Create(ctx, CreateOptions{
		ID:           "sb-boot-fail",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{AuthSecret: secret},
	}); err == nil {
		t.Fatalf("Create(bootstrap fail) err = nil, want error")
	}
	if _, ok := routeStore.Lookup("sb-boot-fail"); ok {
		t.Errorf("bootstrap failure leaked route")
	}

	sb, err := mgr.Create(ctx, CreateOptions{
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress: &IngressOptions{
			AuthSecret: secret,
			MaxConns:   8,
		},
	})
	if err != nil {
		t.Fatalf("Create with Ingress: %v", err)
	}
	route, ok := routeStore.Lookup(string(sb.ID))
	if !ok || route.Public || route.MaxConns != 8 {
		t.Errorf("registered route = (ok=%v, %+v), want ok=true private maxConns=8", ok, route)
	}

	parentURL := "http://8080-" + string(sb.ID) + ".sb.example.test/hello"
	unauthRec := httptest.NewRecorder()
	proxy.ServeHTTP(unauthRec, httptest.NewRequestWithContext(ctx, http.MethodGet, parentURL, nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Errorf("unauth status = %d, want %d", unauthRec.Code, http.StatusUnauthorized)
	}

	parentTok, err := ingress.SignToken(secret, string(sb.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken parent: %v", err)
	}
	authReq := httptest.NewRequestWithContext(ctx, http.MethodGet, parentURL, nil)
	authReq.Header.Set(ingress.HeaderIngressToken, parentTok)
	authRec := httptest.NewRecorder()
	proxy.ServeHTTP(authRec, authReq)
	if authRec.Code != http.StatusOK || authRec.Body.String() != "guest:/hello" {
		t.Errorf("auth response = (%d, %q), want (200, %q)", authRec.Code, authRec.Body.String(), "guest:/hello")
	}
	if got := authRec.Header().Get("X-Has-Token"); got != "false" {
		t.Errorf("X-Has-Token = %q, want %q", got, "false")
	}

	child, err := mgr.Fork(ctx, sb.ID, ForkOptions{
		NewBranch:    "child-ing",
		ExposedPorts: []uint16{8080},
		Ingress: &IngressOptions{
			AuthSecret: childSecret,
			MaxConns:   12,
		},
	})
	if err != nil {
		t.Fatalf("Fork with Ingress: %v", err)
	}
	childRoute, ok := routeStore.Lookup(string(child.ID))
	if !ok || childRoute.Public || childRoute.MaxConns != 12 {
		t.Errorf("child route = (ok=%v, %+v), want ok=true private maxConns=12", ok, childRoute)
	}

	childTok, err := ingress.SignToken(childSecret, string(child.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken child: %v", err)
	}
	childURL := "http://8080-" + string(child.ID) + ".sb.example.test/child"
	childReq := httptest.NewRequestWithContext(ctx, http.MethodGet, childURL, nil)
	childReq.Header.Set(ingress.HeaderIngressToken, childTok)
	childRec := httptest.NewRecorder()
	proxy.ServeHTTP(childRec, childReq)
	if childRec.Code != http.StatusOK || childRec.Body.String() != "guest:/child" {
		t.Errorf("child response = (%d, %q), want (200, %q)", childRec.Code, childRec.Body.String(), "guest:/child")
	}

	if err := mgr.Destroy(ctx, child.ID); err != nil {
		t.Fatalf("Destroy child: %v", err)
	}
	if _, ok := routeStore.Lookup(string(child.ID)); ok {
		t.Errorf("child route still registered after Destroy")
	}
	afterChildReq := httptest.NewRequestWithContext(ctx, http.MethodGet, childURL, nil)
	afterChildReq.Header.Set(ingress.HeaderIngressToken, childTok)
	afterChildRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterChildRec, afterChildReq)
	if afterChildRec.Code != http.StatusNotFound {
		t.Errorf("child request after Destroy status = %d, want %d", afterChildRec.Code, http.StatusNotFound)
	}

	if err := mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy parent: %v", err)
	}
	if _, ok := routeStore.Lookup(string(sb.ID)); ok {
		t.Errorf("parent route still registered after Destroy")
	}
	afterParentReq := httptest.NewRequestWithContext(ctx, http.MethodGet, parentURL, nil)
	afterParentReq.Header.Set(ingress.HeaderIngressToken, parentTok)
	afterParentRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterParentRec, afterParentReq)
	if afterParentRec.Code != http.StatusNotFound {
		t.Errorf("parent request after Destroy status = %d, want %d", afterParentRec.Code, http.StatusNotFound)
	}
}
