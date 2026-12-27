package sandbox_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vmm/vmmtest"
	"github.com/starsrc/bowl/internal/volume"
)

func TestEgressPolicyMITMSecretInjectionAndRedactedAudit(t *testing.T) {
	ctx := t.Context()
	const placeholder = "BOWL_SECRET_API_TOKEN_PLACEHOLDER"
	const realSecret = "sk-live-super-secret-value-99999"

	var gotUpstreamAuth atomic.Pointer[string]
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		val := r.Header.Get("Authorization")
		gotUpstreamAuth.Store(&val)
		_, _ = w.Write([]byte("upstream-mitm-ok"))
	}))
	t.Cleanup(upstream.Close)

	uParsed, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("url.Parse upstream: %v", err)
	}
	upstreamPort, err := strconv.Atoi(uParsed.Port())
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}

	upstreamRoots := x509.NewCertPool()
	upstreamRoots.AddCert(upstream.Certificate())

	masterKey := bytes.Repeat([]byte{0x42}, 32)
	resolver := &staticResolver{
		records: map[string][]netip.Addr{
			"api.allowed.test": {netip.MustParseAddr("127.0.0.1")},
			"api.blocked.test": {netip.MustParseAddr("127.0.0.1")},
		},
	}

	env := setupSandboxEnv(t, &egress.ManagerOptions{
		MasterKey: masterKey,
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    upstreamRoots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})

	pol, err := env.egressMgr.CreatePolicy(ctx, egress.CreatePolicyOptions{
		Name:            "sandbox-egress-pol",
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"api.allowed.test"},
		DenyDomains:     []string{"api.blocked.test"},
		AllowedPorts:    []int{upstreamPort},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CreatePolicy: %v", err)
	}
	sec, err := env.egressMgr.CreateSecret(ctx, egress.CreateSecretOptions{
		Name:         "api-token",
		Placeholder:  placeholder,
		Value:        realSecret,
		AllowedHosts: []string{"api.allowed.test"},
		HeaderNames:  []string{"Authorization"},
	})
	if err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
	if err := env.egressMgr.BindSecret(ctx, pol.ID, sec.ID); err != nil {
		t.Fatalf("BindSecret: %v", err)
	}

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "egress-test-vol",
		},
		EgressPolicyID: pol.ID,
	})
	if err != nil {
		t.Fatalf("Create sandbox with egress policy: %v", err)
	}
	t.Cleanup(func() { _ = env.mgr.Destroy(context.Background(), sb.ID) })

	if sb.Egress == nil || sb.Egress.ProxyURL == "" || len(sb.Egress.CACertPEM) == 0 {
		t.Fatalf("sb.Egress = %+v, want non-nil with ProxyURL and CACertPEM", sb.Egress)
	}

	proxyURL, err := url.Parse(sb.Egress.ProxyURL)
	if err != nil {
		t.Fatalf("url.Parse ProxyURL: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(sb.Egress.CACertPEM) {
		t.Fatalf("AppendCertsFromPEM failed")
	}

	transport := &http.Transport{
		Proxy:             http.ProxyURL(proxyURL),
		DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{
			RootCAs:    caPool,
			MinVersion: tls.VersionTLS12,
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}

	reqAllowed, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("https://api.allowed.test:%d/v1/secret?token=dropme", upstreamPort), nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext(allowed): %v", err)
	}
	reqAllowed.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := client.Do(reqAllowed)
	if err != nil {
		t.Fatalf("MITM allowed HTTPS request failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("ReadAll MITM response: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(body) != "upstream-mitm-ok" {
		t.Errorf("MITM response = (%d, %q), want (200, %q)", resp.StatusCode, string(body), "upstream-mitm-ok")
	}
	gotAuth := gotUpstreamAuth.Load()
	if gotAuth == nil || *gotAuth != "Bearer "+realSecret {
		var gotStr string
		if gotAuth != nil {
			gotStr = *gotAuth
		}
		t.Errorf("upstream Authorization = %q, want %q", gotStr, "Bearer "+realSecret)
	}

	reqDenied, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("https://api.blocked.test:%d/v1/nope", upstreamPort), nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext(denied): %v", err)
	}
	if respDenied, err := client.Do(reqDenied); err == nil {
		_ = respDenied.Body.Close()
		t.Errorf("denied domain request status = %d, want error", respDenied.StatusCode)
	}

	var events []egress.AuditEvent
	deadline := time.Now().Add(2 * time.Second)
	for {
		events, err = env.egressMgr.ListAuditEvents(ctx, egress.AuditFilter{
			SandboxID: string(sb.ID),
			Limit:     20,
		})
		if err != nil {
			t.Fatalf("ListAuditEvents: %v", err)
		}
		if len(events) >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(events) < 2 {
		t.Fatalf("audit events count = %d, want >= 2", len(events))
	}
	sawAllowed := false
	sawDenied := false
	for _, ev := range events {
		if strings.Contains(ev.Path, "dropme") || strings.Contains(ev.Reason, realSecret) || strings.Contains(ev.Path, realSecret) {
			t.Errorf("audit event leaked query or secret: %+v", ev)
		}
		if ev.Host == "api.allowed.test" && ev.Decision == egress.ActionAllow && ev.SecretInjected {
			sawAllowed = true
		}
		if ev.Host == "api.blocked.test" && ev.Decision == egress.ActionDeny {
			sawDenied = true
		}
	}
	if !sawAllowed || !sawDenied {
		t.Errorf("audit events = %+v, want both allowed (injected) and denied", events)
	}
}

func TestSandboxBootstrapEnvHardeningAndDialIngress(t *testing.T) {
	ctx := t.Context()
	masterKey := bytes.Repeat([]byte{0x33}, 32)
	env := setupSandboxEnv(t, &egress.ManagerOptions{
		MasterKey: masterKey,
		Isolator:  egress.NewLoopbackIsolator(),
	})

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "bad-port-vol",
		},
		ExposedPorts: []uint16{5200},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Errorf("Create(ExposedPorts=[5200]) = %v, want ErrInvalidInput", err)
	}

	var (
		execMu          sync.Mutex
		capturedExecEnv []string
		dialWG          sync.WaitGroup
	)
	t.Cleanup(dialWG.Wait)

	env.mockVMM = vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnExec: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			execMu.Lock()
			capturedExecEnv = slices.Clone(req.Env)
			execMu.Unlock()
			return agentproto.ExecResponse{ExitCode: 0}, nil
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
				payload, _ := io.ReadAll(io.LimitReader(serverConn, 5))
				_, _ = serverConn.Write(append([]byte("pong:"), payload...))
			})
			return clientConn, nil
		},
	})
	env.vmmDriver.Driver = env.mockVMM

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "ingress-bootstrap-vol",
		},
		InlineSecrets: []egress.InlineSecret{
			{
				Name:         "bootstrap-secret",
				Placeholder:  "BOWL_SECRET_BOOTSTRAP",
				Value:        "real-secret-value",
				AllowedHosts: []string{"api.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
		ExposedPorts: []uint16{8080},
	})
	if err != nil {
		t.Fatalf("Create sandbox: %v", err)
	}
	t.Cleanup(func() { _ = env.mgr.Destroy(context.Background(), sb.ID) })

	mvm, ok := env.mockVMM.VM(string(sb.ID))
	if !ok {
		t.Fatalf("missing FakeVM for %s", sb.ID)
	}
	if got := mvm.BootstrapCount(); got != 1 {
		t.Errorf("BootstrapCount() = %d, want 1", got)
	}
	bootReq, ok := mvm.LastBootstrap()
	if !ok || !slices.Equal(bootReq.ExposedPorts, []uint16{8080}) {
		t.Errorf("LastBootstrap = (ok=%v, %+v), want ExposedPorts=[8080]", ok, bootReq)
	}
	if len(bootReq.CACertPEM) == 0 {
		t.Errorf("BootstrapRequest.CACertPEM is empty, want non-empty")
	}
	if mvm.Config().GuestIP != sb.Egress.GuestIP || mvm.Config().HostIP != sb.Egress.HostIP {
		t.Errorf("VMM GuestIP/HostIP = (%q, %q), want (%q, %q)",
			mvm.Config().GuestIP, mvm.Config().HostIP, sb.Egress.GuestIP, sb.Egress.HostIP)
	}

	if _, err := env.mgr.Exec(ctx, sb.ID, sandbox.ExecRequest{
		Command: "env",
		Env: []string{
			"USER_VAR=keep",
			"HTTP_PROXY=http://evil.local:1",
			"https_proxy=http://evil.local:2",
			"NO_PROXY=*",
			"SSL_CERT_FILE=/tmp/evil.pem",
		},
	}); err != nil {
		t.Fatalf("Exec: %v", err)
	}
	execMu.Lock()
	gotEnv := slices.Clone(capturedExecEnv)
	execMu.Unlock()
	envMap := make(map[string]string, len(gotEnv))
	for _, kv := range gotEnv {
		if k, v, ok := strings.Cut(kv, "="); ok {
			if strings.Contains(v, "evil") {
				t.Errorf("evil override leaked into Exec env: %q", kv)
			}
			envMap[k] = v
		}
	}
	if got := envMap["USER_VAR"]; got != "keep" {
		t.Errorf("USER_VAR = %q, want %q", got, "keep")
	}
	for _, k := range []string{"SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS", "REQUESTS_CA_BUNDLE"} {
		if got := envMap[k]; got != agentproto.DefaultCACertPath {
			t.Errorf("%s = %q, want %q", k, got, agentproto.DefaultCACertPath)
		}
	}

	if _, err := env.mgr.DialIngress(ctx, sb.ID, 5200); !errors.Is(err, sandbox.ErrPortNotExposed) {
		t.Errorf("DialIngress(5200) = %v, want ErrPortNotExposed", err)
	}
	if _, err := env.mgr.DialIngress(ctx, sb.ID, 9090); !errors.Is(err, sandbox.ErrPortNotExposed) {
		t.Errorf("DialIngress(9090) = %v, want ErrPortNotExposed", err)
	}

	conn, err := env.mgr.DialIngress(ctx, sb.ID, 8080)
	if err != nil {
		t.Fatalf("DialIngress(8080): %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("write ingress: %v", err)
	}
	reply, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read ingress: %v", err)
	}
	if got, want := string(reply), "pong:hello"; got != want {
		t.Errorf("ingress reply = %q, want %q", got, want)
	}
}

func TestIngressManagerProxyLifecycleAndFork(t *testing.T) {
	ctx := t.Context()
	env := setupSandboxEnv(t, nil)

	guestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Has-Token", strconv.FormatBool(r.Header.Get(ingress.HeaderIngressToken) != ""))
		_, _ = io.WriteString(w, "hello-from-guest:"+r.URL.Path)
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

	routeStore := ingress.NewMemoryRouteStore()
	workDir := shortIntegrationTempDir(t, "bowl-sb-ing-*")

	resolver := func(_ context.Context, imageRef string) (volume.RootfsSource, error) {
		return volume.RootfsSource{
			ImageRef:    imageRef,
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		}, nil
	}

	ingMgr, err := sandbox.NewManager(sandbox.ManagerOptions{
		Volumes:     env.volumes,
		Ingress:     routeStore,
		VMM:         mockVMM,
		BlockDriver: env.blkSpy,
		Images:      resolver,
		WorkDir:     workDir,
		LeaseTTL:    3 * time.Second,
	})
	if err != nil {
		t.Fatalf("sandbox.NewManager: %v", err)
	}
	t.Cleanup(func() { _ = ingMgr.Close() })

	proxy, err := ingress.NewProxy(ingress.ProxyOptions{
		SandboxDomain:     "sb.example.test",
		Store:             routeStore,
		Dialer:            ingMgr.IngressDialer(),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("ingress.NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	secret := bytes.Repeat([]byte{0x41}, ingress.MinAuthSecretBytes)
	childSecret := bytes.Repeat([]byte{0x42}, ingress.MinAuthSecretBytes)

	volsBefore, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "no-store-vol",
		},
		ExposedPorts: []uint16{8080},
		Ingress:      &sandbox.IngressOptions{AuthSecret: secret},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Errorf("Create(Ingress without RouteStore) = %v, want ErrInvalidInput", err)
	}

	validationCases := []struct {
		name string
		opts sandbox.CreateOptions
	}{
		{
			name: "ingress_without_exposed_ports",
			opts: sandbox.CreateOptions{
				ID: "sb-no-ports",
				NewVolume: &sandbox.NewRootfsVolumeSpec{
					ImageRef:   "bowl/base:v8",
					VolumeName: "no-ports-vol",
				},
				Ingress: &sandbox.IngressOptions{AuthSecret: secret},
			},
		},
		{
			name: "exposed_ports_without_ingress",
			opts: sandbox.CreateOptions{
				ID: "sb-fail-closed",
				NewVolume: &sandbox.NewRootfsVolumeSpec{
					ImageRef:   "bowl/base:v8",
					VolumeName: "fail-closed-vol",
				},
				ExposedPorts: []uint16{8080},
			},
		},
		{
			name: "short_private_auth_secret",
			opts: sandbox.CreateOptions{
				ID: "sb-short-secret",
				NewVolume: &sandbox.NewRootfsVolumeSpec{
					ImageRef:   "bowl/base:v8",
					VolumeName: "short-secret-vol",
				},
				ExposedPorts: []uint16{8080},
				Ingress:      &sandbox.IngressOptions{AuthSecret: []byte("too-short")},
			},
		},
		{
			name: "non_dns_sandbox_id",
			opts: sandbox.CreateOptions{
				ID: "SB_Invalid_DNS",
				NewVolume: &sandbox.NewRootfsVolumeSpec{
					ImageRef:   "bowl/base:v8",
					VolumeName: "non-dns-vol",
				},
				ExposedPorts: []uint16{8080},
				Ingress:      &sandbox.IngressOptions{AuthSecret: secret},
			},
		},
	}
	for _, tc := range validationCases {
		t.Run("validation/"+tc.name, func(t *testing.T) {
			if _, err := ingMgr.Create(ctx, tc.opts); !errors.Is(err, sandbox.ErrInvalidInput) {
				t.Errorf("Create err = %v, want ErrInvalidInput", err)
			}
			if _, ok := routeStore.Lookup(string(tc.opts.ID)); ok {
				t.Errorf("route leaked for %s", tc.opts.ID)
			}
		})
	}

	volsAfterValidation, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after validation: %v", err)
	}
	if len(volsAfterValidation) != len(volsBefore) {
		t.Errorf("volumes count after early validation = %d, want %d", len(volsAfterValidation), len(volsBefore))
	}

	failNextBootstrap.Store(true)
	if _, err := ingMgr.Create(ctx, sandbox.CreateOptions{
		ID: "sb-boot-fail",
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "boot-fail-vol",
		},
		ExposedPorts: []uint16{8080},
		Ingress:      &sandbox.IngressOptions{AuthSecret: secret},
	}); err == nil {
		t.Fatalf("Create(bootstrap fail) = nil, want error")
	}
	if _, ok := routeStore.Lookup("sb-boot-fail"); ok {
		t.Errorf("bootstrap failure leaked route for sb-boot-fail")
	}
	volsAfterBootFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after bootstrap failure: %v", err)
	}
	if len(volsAfterBootFail) != len(volsBefore) {
		t.Errorf("volumes count after bootstrap failure = %d, want %d", len(volsAfterBootFail), len(volsBefore))
	}

	sb, err := ingMgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "ingress-live-vol",
		},
		ExposedPorts: []uint16{8080},
		Ingress: &sandbox.IngressOptions{
			AuthSecret: secret,
			MaxConns:   8,
		},
	})
	if err != nil {
		t.Fatalf("Create with Ingress: %v", err)
	}

	route, ok := routeStore.Lookup(string(sb.ID))
	if !ok {
		t.Fatalf("missing route for %s", sb.ID)
	}
	if route.Public || route.MaxConns != 8 {
		t.Errorf("route = %+v, want private maxConns=8", route)
	}
	if _, exposed := route.ExposedPorts[8080]; !exposed {
		t.Errorf("route.ExposedPorts = %+v, want port 8080", route.ExposedPorts)
	}

	parentURL := "http://8080-" + string(sb.ID) + ".sb.example.test/hello"
	unauthRec := httptest.NewRecorder()
	proxy.ServeHTTP(unauthRec, httptest.NewRequestWithContext(ctx, http.MethodGet, parentURL, nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Errorf("unauth status = %d, want %d", unauthRec.Code, http.StatusUnauthorized)
	}

	parentToken, err := ingress.SignToken(secret, string(sb.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken parent: %v", err)
	}
	authReq := httptest.NewRequestWithContext(ctx, http.MethodGet, parentURL, nil)
	authReq.Header.Set(ingress.HeaderIngressToken, parentToken)
	authRec := httptest.NewRecorder()
	proxy.ServeHTTP(authRec, authReq)
	if authRec.Code != http.StatusOK || authRec.Body.String() != "hello-from-guest:/hello" {
		t.Errorf("auth response = (%d, %q), want (200, %q)", authRec.Code, authRec.Body.String(), "hello-from-guest:/hello")
	}
	if got := authRec.Header().Get("X-Has-Token"); got != "false" {
		t.Errorf("X-Has-Token = %q, want %q", got, "false")
	}

	child, err := ingMgr.Fork(ctx, sb.ID, sandbox.ForkOptions{
		NewBranch:    "ingress-child",
		ExposedPorts: []uint16{8080},
		Ingress: &sandbox.IngressOptions{
			AuthSecret: childSecret,
			MaxConns:   12,
		},
	})
	if err != nil {
		t.Fatalf("Fork with Ingress: %v", err)
	}
	childRoute, ok := routeStore.Lookup(string(child.ID))
	if !ok || childRoute.MaxConns != 12 || childRoute.Public {
		t.Errorf("child route = (ok=%v, %+v), want ok=true private maxConns=12", ok, childRoute)
	}

	childToken, err := ingress.SignToken(childSecret, string(child.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken child: %v", err)
	}
	childURL := "http://8080-" + string(child.ID) + ".sb.example.test/child"
	childReq := httptest.NewRequestWithContext(ctx, http.MethodGet, childURL, nil)
	childReq.Header.Set(ingress.HeaderIngressToken, childToken)
	childRec := httptest.NewRecorder()
	proxy.ServeHTTP(childRec, childReq)
	if childRec.Code != http.StatusOK || childRec.Body.String() != "hello-from-guest:/child" {
		t.Errorf("child response = (%d, %q), want (200, %q)", childRec.Code, childRec.Body.String(), "hello-from-guest:/child")
	}

	if err := ingMgr.Destroy(ctx, child.ID); err != nil {
		t.Fatalf("Destroy child: %v", err)
	}
	if _, ok := routeStore.Lookup(string(child.ID)); ok {
		t.Errorf("child route still registered after Destroy")
	}
	afterChildDestroyReq := httptest.NewRequestWithContext(ctx, http.MethodGet, childURL, nil)
	afterChildDestroyReq.Header.Set(ingress.HeaderIngressToken, childToken)
	afterChildDestroyRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterChildDestroyRec, afterChildDestroyReq)
	if afterChildDestroyRec.Code != http.StatusNotFound {
		t.Errorf("child request after Destroy status = %d, want %d", afterChildDestroyRec.Code, http.StatusNotFound)
	}

	if err := ingMgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy parent: %v", err)
	}
	if _, ok := routeStore.Lookup(string(sb.ID)); ok {
		t.Errorf("parent route still registered after Destroy")
	}
	afterDestroyReq := httptest.NewRequestWithContext(ctx, http.MethodGet, parentURL, nil)
	afterDestroyReq.Header.Set(ingress.HeaderIngressToken, parentToken)
	afterDestroyRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterDestroyRec, afterDestroyReq)
	if afterDestroyRec.Code != http.StatusNotFound {
		t.Errorf("parent request after Destroy status = %d, want %d", afterDestroyRec.Code, http.StatusNotFound)
	}
}
