package compute_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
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

type c8RecordedFCReq struct {
	VMID   string
	Method string
	Path   string
	Body   map[string]any
}

type c8FakeVMProc struct {
	pid      int
	exitCh   chan struct{}
	exitOnce sync.Once
	onKill   func()
	mu       sync.Mutex
	killErr  error
}

func (p *c8FakeVMProc) PID() int { return p.pid }

func (p *c8FakeVMProc) Wait() error {
	<-p.exitCh
	return nil
}

func (p *c8FakeVMProc) setKillErr(err error) {
	p.mu.Lock()
	p.killErr = err
	p.mu.Unlock()
}

func (p *c8FakeVMProc) Kill() error {
	p.mu.Lock()
	err := p.killErr
	p.mu.Unlock()
	if err != nil {
		return err
	}
	p.exitOnce.Do(func() {
		if p.onKill != nil {
			p.onKill()
		}
		close(p.exitCh)
	})
	return nil
}

type c8InMemoryNetworkController struct {
	netnsPath string
	ipam      *bowlvs.IPAM
	slots     *egress.SlotTable
	genSeq    atomic.Uint64

	mu             sync.Mutex
	healthErr      error
	activeByTap    map[string]bowlvs.Slot
	activeAllocs   map[string]sandbox.NetworkAllocation
	cleanedOrphans []string
	batchCalls     int
}

func newC8InMemoryNetworkController(t *testing.T, clock *c7FakeClock) *c8InMemoryNetworkController {
	t.Helper()
	ipam, err := bowlvs.NewIPAM(bowlvs.IPAMConfig{
		IPv4CIDR: config.DefaultComputeNetworkCIDR,
		IPv6CIDR: config.DefaultComputeNetworkIPv6CIDR,
		Cooldown: 5 * time.Second,
		Now:      clock.Now,
	})
	require.NoError(t, err)
	return &c8InMemoryNetworkController{
		netnsPath:    "/run/netns/bowl-data",
		ipam:         ipam,
		slots:        egress.NewSlotTable(egress.SlotTableOptions{Now: clock.Now}),
		activeByTap:  make(map[string]bowlvs.Slot),
		activeAllocs: make(map[string]sandbox.NetworkAllocation),
	}
}

func (n *c8InMemoryNetworkController) setHealthErr(err error) {
	n.mu.Lock()
	n.healthErr = err
	n.mu.Unlock()
}

func (n *c8InMemoryNetworkController) NetNSPath() string {
	return n.netnsPath
}

func (n *c8InMemoryNetworkController) Healthy() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.healthErr
}

func (n *c8InMemoryNetworkController) Allocate(_ context.Context, req sandbox.NetworkAllocateRequest) (sandbox.NetworkAllocation, error) {
	if err := n.Healthy(); err != nil {
		return sandbox.NetworkAllocation{}, err
	}
	slot, err := n.ipam.Allocate()
	if err != nil {
		return sandbox.NetworkAllocation{}, err
	}
	tapName := fmt.Sprintf("btap%x", req.SandboxInstanceUID[11:16])
	alloc := sandbox.NetworkAllocation{
		SandboxInstanceUID: req.SandboxInstanceUID,
		TapName:            tapName,
		SlotIPv4:           slot.NATIPv4.String(),
		SlotIPv6:           slot.NATIPv6.String(),
		GuestMAC:           net.HardwareAddr(slot.GuestMAC[:]).String(),
		Generation:         n.genSeq.Add(1),
		EgressPolicy:       req.EgressPolicy.Clone(),
	}
	n.mu.Lock()
	n.activeByTap[tapName] = slot
	n.activeAllocs[tapName] = alloc
	n.mu.Unlock()
	return alloc, nil
}

func (n *c8InMemoryNetworkController) BatchRegister(_ context.Context, allocs []sandbox.NetworkAllocation) error {
	if len(allocs) == 0 {
		return nil
	}
	if err := n.Healthy(); err != nil {
		return err
	}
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
			if a.EgressPolicy.MaxConns > 0 {
				pol.MaxConns = a.EgressPolicy.MaxConns
			}
			if a.EgressPolicy.MaxDNSQPS > 0 {
				pol.MaxDNSQPS = a.EgressPolicy.MaxDNSQPS
			}
		}
		bindings = append(bindings, egress.SlotBinding{
			SlotIPv4:           a.SlotIPv4,
			SlotIPv6:           a.SlotIPv6,
			SandboxInstanceUID: a.SandboxInstanceUID.String(),
			Generation:         a.Generation,
			Policy:             pol,
		})
	}
	if err := n.slots.BatchUpsertSlots(bindings); err != nil {
		return err
	}
	n.mu.Lock()
	n.batchCalls++
	n.mu.Unlock()
	return nil
}

func (n *c8InMemoryNetworkController) Release(_ context.Context, alloc sandbox.NetworkAllocation) error {
	_ = n.slots.DeregisterSlot(egress.DeregisterSlotRequest{
		SlotIPv4:           alloc.SlotIPv4,
		SlotIPv6:           alloc.SlotIPv6,
		SandboxInstanceUID: alloc.SandboxInstanceUID.String(),
		Generation:         alloc.Generation,
	})
	n.mu.Lock()
	slot, ok := n.activeByTap[alloc.TapName]
	delete(n.activeByTap, alloc.TapName)
	delete(n.activeAllocs, alloc.TapName)
	n.mu.Unlock()
	if ok {
		n.ipam.Release(slot)
	}
	return nil
}

func (n *c8InMemoryNetworkController) GetDenialStats(_ context.Context, sandboxInstanceUID uuid.UUID) (sandbox.NetworkDenialStats, error) {
	if err := n.Healthy(); err != nil {
		return sandbox.NetworkDenialStats{}, err
	}
	entries := n.slots.GetDenialStats(sandboxInstanceUID.String())
	if len(entries) == 0 {
		return sandbox.NetworkDenialStats{}, nil
	}
	best := entries[0]
	for i := 1; i < len(entries); i++ {
		if entries[i].Generation >= best.Generation {
			best = entries[i]
		}
	}
	var counts map[string]uint64
	if len(best.Counts) > 0 {
		counts = make(map[string]uint64, len(best.Counts))
		for reason, count := range best.Counts {
			counts[string(reason)] = count
		}
	}
	return sandbox.NetworkDenialStats{
		LastReason: string(best.LastReason),
		LastTarget: best.LastTarget,
		LastAt:     best.LastAt,
		Counts:     counts,
	}, nil
}

func (n *c8InMemoryNetworkController) CleanOrphanTAP(_ context.Context, tapName string) error {
	n.mu.Lock()
	n.cleanedOrphans = append(n.cleanedOrphans, tapName)
	slot, ok := n.activeByTap[tapName]
	delete(n.activeByTap, tapName)
	delete(n.activeAllocs, tapName)
	n.mu.Unlock()
	if ok {
		n.ipam.Release(slot)
	}
	return nil
}

func (n *c8InMemoryNetworkController) activeCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.activeAllocs)
}

func (n *c8InMemoryNetworkController) hasActiveTap(tapName string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	_, ok := n.activeAllocs[tapName]
	return ok
}

type c8E2EStack struct {
	t           *testing.T
	dir         string
	chrootBase  string
	cgroupRoot  string
	snapDir     string
	computeDir  string
	endpoint    string
	bearerToken string

	clock        *c7FakeClock
	node         *disk.NodeStore
	blkDrv       *e2eBlkDriver
	blkMgr       *blk.Manager
	computeStore *computestore.Store
	netCtrl      *c8InMemoryNetworkController
	mgr          *sandbox.Manager
	rpcClient    computev1connect.ComputeServiceClient
	httpSrv      *http.Server
	serveDone    chan struct{}

	mu               sync.Mutex
	procs            map[string]*c8FakeVMProc
	jailerArgsByVM   map[string][]string
	fcReqs           []c8RecordedFCReq
	onRestorePrepare func(ctx context.Context, spec firecracker.RestoreSpec) error
	nextPID          atomic.Int32
	stopped          sync.Once
}

func newC8E2EStack(t *testing.T, enableNetwork bool) *c8E2EStack {
	t.Helper()

	dir, err := os.MkdirTemp("/tmp", "c8e-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clock := newC7FakeClock()

	st := &c8E2EStack{
		t:              t,
		dir:            dir,
		chrootBase:     filepath.Join(dir, "j"),
		cgroupRoot:     filepath.Join(dir, "cg"),
		snapDir:        filepath.Join(dir, "snaps"),
		computeDir:     filepath.Join(dir, "c"),
		bearerToken:    "c8-e2e-bearer-token",
		clock:          clock,
		procs:          make(map[string]*c8FakeVMProc),
		jailerArgsByVM: make(map[string][]string),
	}
	st.nextPID.Store(51000)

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
		UIDPoolStart: 121000,
		UIDPoolEnd:   121100,
		Now:          clock.Now,
	})
	require.NoError(t, err)

	var netIface sandbox.NetworkController
	if enableNetwork {
		st.netCtrl = newC8InMemoryNetworkController(t, clock)
		netIface = st.netCtrl
	}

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
		RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(rCtx context.Context, spec firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
			st.mu.Lock()
			hook := st.onRestorePrepare
			st.mu.Unlock()
			if hook != nil {
				if hErr := hook(rCtx, spec); hErr != nil {
					return hErr
				}
			}
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, args []string) (firecracker.ProcessHandle, error) {
			return st.startFakeVMProcess(args)
		}),
		APISocketTimeout: 3 * time.Second,
	})

	st.mgr, err = sandbox.NewManager(sandbox.ManagerOptions{
		Node:              st.node,
		BlkManager:        st.blkMgr,
		ComputeStore:      st.computeStore,
		Driver:            driver,
		FirecrackerBin:    "/usr/bin/firecracker",
		JailerBin:         "/usr/bin/jailer",
		KernelPath:        "/var/lib/bowl/vmlinux",
		BaseEROFSPath:     "/var/lib/bowl/base.erofs",
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		ChrootBaseDir:     st.chrootBase,
		ParentCgroup:      "bowl",
		CgroupRoot:        st.cgroupRoot,
		DefaultVCPUs:      2,
		DefaultMemMiB:     512,
		SnapshotDir:       st.snapDir,
		GlobalBudget:      uffd.NewGlobalBudget(64 << 20),
		RestoreBackend:    firecracker.MemBackendUffd,
		MaxForkFanout:     8,
		MaxDiffChainDepth: 4,
		Network:           netIface,
		SocketChown:       func(_ string, _, _ int) error { return nil },
		UFFDListenerFactory: func(socketPath string) (uffd.Listener, error) {
			if mkErr := os.MkdirAll(filepath.Dir(socketPath), 0o750); mkErr != nil {
				return nil, mkErr
			}
			if wErr := os.WriteFile(socketPath, nil, 0o600); wErr != nil {
				return nil, wErr
			}
			return newC7FakeUFFDListener(), nil
		},
		Logger: logger,
		Now:    clock.Now,
	})
	require.NoError(t, err)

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

	st.rpcClient, err = rpc.NewComputeClientFromConfig(rpc.ClientConfig{
		Endpoint: st.endpoint,
		Token:    st.bearerToken,
	})
	require.NoError(t, err)

	t.Cleanup(st.shutdown)
	return st
}

func (st *c8E2EStack) shutdown() {
	st.stopped.Do(func() {
		st.mu.Lock()
		for _, p := range st.procs {
			p.setKillErr(nil)
		}
		st.mu.Unlock()
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = st.httpSrv.Shutdown(stopCtx)
		<-st.serveDone
		_ = st.mgr.StopAll(stopCtx)
		_ = st.blkMgr.DetachAll(stopCtx)
		_ = st.computeStore.Close()
		_ = st.node.Close(stopCtx)
	})
}

func (st *c8E2EStack) runCLI(args ...string) (code int, stdout, stderr string) {
	fullArgs := append([]string{"--endpoint", st.endpoint, "--token", st.bearerToken}, args...)
	var outBuf, errBuf bytes.Buffer
	exitCode := cli.Execute(fullArgs, &outBuf, &errBuf)
	return exitCode, outBuf.String(), errBuf.String()
}

func (st *c8E2EStack) runCLIJSON(dst any, args ...string) (code int, stdout, stderr string) {
	fullArgs := append([]string{"--json"}, args...)
	exitCode, outStr, errStr := st.runCLI(fullArgs...)
	if exitCode == 0 && dst != nil {
		require.NoError(st.t, json.Unmarshal([]byte(outStr), dst), "stdout=%s stderr=%s", outStr, errStr)
	}
	return exitCode, outStr, errStr
}

func (st *c8E2EStack) startFakeVMProcess(args []string) (firecracker.ProcessHandle, error) {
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

	st.mu.Lock()
	st.jailerArgsByVM[vmID] = append([]string(nil), args...)
	st.mu.Unlock()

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
	copy(memPayload, "C8-E2E-PAGE-0")

	apiSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()

		var body map[string]any
		if len(raw) > 0 {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			_ = dec.Decode(&body)
		}

		st.mu.Lock()
		st.fcReqs = append(st.fcReqs, c8RecordedFCReq{
			VMID:   vmID,
			Method: r.Method,
			Path:   r.URL.Path,
			Body:   body,
		})
		st.mu.Unlock()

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
	ctrlSrv := guestproto.NewControlServer(func(_ context.Context, method string, _ json.RawMessage) (any, error) {
		switch method {
		case guestproto.MethodPing:
			return guestproto.PingResponse{PID: 1, Ready: true, WorkspaceMounted: true}, nil
		case guestproto.MethodQuiesce:
			return guestproto.QuiesceResponse{}, nil
		case guestproto.MethodThaw:
			return guestproto.ThawResponse{}, nil
		case guestproto.MethodPostRestore:
			return guestproto.PostRestoreResponse{}, nil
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

func (st *c8E2EStack) fcRequestsFor(vmID, path string) []c8RecordedFCReq {
	st.mu.Lock()
	defer st.mu.Unlock()
	var out []c8RecordedFCReq
	for _, r := range st.fcReqs {
		if r.VMID == vmID && r.Path == path {
			out = append(out, r)
		}
	}
	return out
}

func (st *c8E2EStack) jailerArgs(vmID string) []string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return append([]string(nil), st.jailerArgsByVM[vmID]...)
}

func TestC8Step64_FullStackE2E_GivenAirGapDefaultAndDisabledOrUnhealthyNetwork_ThenEnforcesFailClosedAndRejectsEgressFlags(t *testing.T) {
	t.Run("default network mode is air-gapped none with zero NIC or TAP and rejects egress flags", func(t *testing.T) {
		st := newC8E2EStack(t, true)

		var created map[string]any
		code, stdout, stderr := st.runCLIJSON(&created, "sandbox", "create", "sb-airgap-e2e")
		require.Equal(t, 0, code, "stdout=%s stderr=%s", stdout, stderr)
		netObj, ok := created["network"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "none", netObj["mode"])
		require.Empty(t, netObj["slot_ipv4"])
		require.Empty(t, netObj["tap_name"])
		require.Equal(t, 0, st.netCtrl.activeCount())
		require.Empty(t, st.fcRequestsFor("sb-airgap-e2e", "/network-interfaces/eth0"))
		require.NotContains(t, st.jailerArgs("sb-airgap-e2e"), "--netns")

		code, _, stderr = st.runCLI("sandbox", "create", "sb-airgap-bad", "--egress-default-deny")
		require.Equal(t, 2, code, "stderr=%s", stderr)

		_, rpcErr := st.rpcClient.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
			SandboxId:   "sb-airgap-rpc-bad",
			NetworkMode: computev1.NetworkMode_NETWORK_MODE_NONE,
			EgressPolicy: &computev1.EgressPolicy{
				DefaultDeny: true,
			},
		}))
		require.Error(t, rpcErr)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(rpcErr))
	})

	t.Run("network disabled rejects --network egress with FailedPrecondition and never silently downgrades", func(t *testing.T) {
		st := newC8E2EStack(t, false)

		code, _, stderr := st.runCLI("sandbox", "create", "sb-disabled-e2e", "--network", "egress")
		require.Equal(t, 1, code)
		require.Contains(t, stderr, "BOWL_COMPUTE_NETWORK_ENABLED=true")
		require.Contains(t, stderr, "bowld egress")

		_, rpcErr := st.rpcClient.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
			SandboxId:   "sb-disabled-rpc",
			NetworkMode: computev1.NetworkMode_NETWORK_MODE_EGRESS,
		}))
		require.Error(t, rpcErr)
		require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(rpcErr))

		_, getErr := st.rpcClient.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
			SandboxId: "sb-disabled-e2e",
		}))
		require.Error(t, getErr)
		require.Equal(t, connect.CodeNotFound, connect.CodeOf(getErr))
	})

	t.Run("unhealthy egress supervisor rejects --network egress with FailedPrecondition and never silently downgrades", func(t *testing.T) {
		st := newC8E2EStack(t, true)
		st.netCtrl.setHealthErr(errors.New("egress child crashed"))

		code, _, stderr := st.runCLI("sandbox", "create", "sb-unhealthy-e2e", "--network", "egress")
		require.Equal(t, 1, code)
		require.Contains(t, stderr, "bowld egress")
		require.Contains(t, stderr, "egress child crashed")
		require.Equal(t, 0, st.netCtrl.activeCount())

		_, getErr := st.rpcClient.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
			SandboxId: "sb-unhealthy-e2e",
		}))
		require.Error(t, getErr)
		require.Equal(t, connect.CodeNotFound, connect.CodeOf(getErr))
	})
}

func TestC8Step64_FullStackE2E_GivenEgressCreateDenialsCheckpointDeleteAndForkFanout_ThenInheritsOverridesRejectsToggleAndRollsBackOnFailure(t *testing.T) {
	st := newC8E2EStack(t, true)

	var parent struct {
		SandboxID          string `json:"sandbox_id"`
		SandboxInstanceUID string `json:"sandbox_instance_uid"`
		State              string `json:"state"`
		Network            struct {
			Mode     string `json:"mode"`
			SlotIPv4 string `json:"slot_ipv4"`
			SlotIPv6 string `json:"slot_ipv6"`
			TapName  string `json:"tap_name"`
			Policy   struct {
				DefaultDeny     bool     `json:"default_deny"`
				AllowDomains    []string `json:"allow_domains"`
				AllowPorts      []uint32 `json:"allow_ports"`
				RateBytesPerSec uint64   `json:"rate_bytes_per_sec"`
				MaxConns        uint32   `json:"max_conns"`
				MaxDNSQPS       uint32   `json:"max_dns_qps"`
			} `json:"policy"`
			Denials *struct {
				LastReason string            `json:"last_reason"`
				LastTarget string            `json:"last_target"`
				Counts     map[string]uint64 `json:"counts"`
			} `json:"denials"`
		} `json:"network"`
	}

	code, stdout, stderr := st.runCLIJSON(&parent,
		"sandbox", "create", "sb-c8-parent",
		"--network", "egress",
		"--egress-default-deny",
		"--egress-allow-domain", "api.github.com",
		"--egress-allow-port", "443",
		"--egress-bps", "5000000",
		"--egress-max-conns", "64",
		"--egress-max-dns-qps", "25",
	)
	require.Equal(t, 0, code, "stdout=%s stderr=%s", stdout, stderr)
	require.Equal(t, "running", parent.State)
	require.Equal(t, "egress", parent.Network.Mode)
	require.NotEmpty(t, parent.Network.SlotIPv4)
	require.NotEmpty(t, parent.Network.SlotIPv6)
	require.NotEmpty(t, parent.Network.TapName)
	require.True(t, parent.Network.Policy.DefaultDeny)
	require.Equal(t, []string{"api.github.com"}, parent.Network.Policy.AllowDomains)
	require.Equal(t, []uint32{443}, parent.Network.Policy.AllowPorts)

	jailerArgs := st.jailerArgs("sb-c8-parent")
	netnsIdx := slices.Index(jailerArgs, "--netns")
	require.GreaterOrEqual(t, netnsIdx, 0, "jailer args=%v", jailerArgs)
	require.Equal(t, "/run/netns/bowl-data", jailerArgs[netnsIdx+1])

	eth0Reqs := st.fcRequestsFor("sb-c8-parent", "/network-interfaces/eth0")
	require.Len(t, eth0Reqs, 1)
	require.Equal(t, parent.Network.TapName, eth0Reqs[0].Body["host_dev_name"])

	slotAddr := netip.MustParseAddr(parent.Network.SlotIPv4)
	slotSnap, found := st.netCtrl.slots.Lookup(slotAddr)
	require.True(t, found)
	require.Equal(t, parent.SandboxInstanceUID, slotSnap.SandboxInstanceUID)
	require.True(t, slotSnap.Policy.DefaultDeny)
	require.Equal(t, 64, slotSnap.Policy.MaxConns)

	st.netCtrl.slots.RecordDenial(parent.SandboxInstanceUID, slotSnap.Generation, egress.DenialSSRF, "169.254.169.254:80")
	st.netCtrl.slots.RecordDenial(parent.SandboxInstanceUID, slotSnap.Generation, egress.DenialBowlDNSTunnel, "exfil.bad.example")
	st.netCtrl.slots.RecordDenial(parent.SandboxInstanceUID, slotSnap.Generation, egress.DenialStratumMining, "pool.mine.example:3333")
	st.netCtrl.slots.RecordDenial(parent.SandboxInstanceUID, slotSnap.Generation, egress.DenialPolicyDenied, "blocked.example:443")

	code, humanGet, stderr := st.runCLI("sandbox", "get", "sb-c8-parent")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Contains(t, humanGet, "Network:")
	require.Contains(t, humanGet, "egress")
	require.Contains(t, humanGet, parent.Network.SlotIPv4)
	require.Contains(t, humanGet, "policy_denied")
	require.Contains(t, humanGet, "blocked.example:443")
	require.Contains(t, humanGet, "ssrf=1")
	require.Contains(t, humanGet, "bowldns_tunnel=1")
	require.Contains(t, humanGet, "stratum_mining=1")

	var gotParent struct {
		Network struct {
			Denials struct {
				LastReason string            `json:"last_reason"`
				LastTarget string            `json:"last_target"`
				Counts     map[string]uint64 `json:"counts"`
			} `json:"denials"`
		} `json:"network"`
	}
	code, stdout, stderr = st.runCLIJSON(&gotParent, "sandbox", "get", "sb-c8-parent")
	require.Equal(t, 0, code, "stdout=%s stderr=%s", stdout, stderr)
	require.Equal(t, "policy_denied", gotParent.Network.Denials.LastReason)
	require.Equal(t, "blocked.example:443", gotParent.Network.Denials.LastTarget)
	require.Equal(t, uint64(1), gotParent.Network.Denials.Counts["ssrf"])
	require.Equal(t, uint64(1), gotParent.Network.Denials.Counts["bowldns_tunnel"])
	require.Equal(t, uint64(1), gotParent.Network.Denials.Counts["stratum_mining"])
	require.Equal(t, uint64(1), gotParent.Network.Denials.Counts["policy_denied"])

	var snap struct {
		SnapshotID   string `json:"snapshot_id"`
		NetworkMode  string `json:"network_mode"`
		EgressPolicy struct {
			DefaultDeny  bool     `json:"default_deny"`
			AllowDomains []string `json:"allow_domains"`
		} `json:"egress_policy"`
	}
	code, stdout, stderr = st.runCLIJSON(&snap, "sandbox", "checkpoint", "sb-c8-parent", "--label", "c8-base")
	require.Equal(t, 0, code, "stdout=%s stderr=%s", stdout, stderr)
	require.NotEmpty(t, snap.SnapshotID)
	require.Equal(t, "egress", snap.NetworkMode)
	require.True(t, snap.EgressPolicy.DefaultDeny)
	require.Equal(t, []string{"api.github.com"}, snap.EgressPolicy.AllowDomains)

	code, _, stderr = st.runCLI("sandbox", "rm", "sb-c8-parent")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, 0, st.netCtrl.activeCount())

	var forkOut struct {
		SnapshotID string `json:"snapshot_id"`
		Sandboxes  []struct {
			SandboxID string `json:"sandbox_id"`
			Network   struct {
				Mode     string `json:"mode"`
				SlotIPv4 string `json:"slot_ipv4"`
				SlotIPv6 string `json:"slot_ipv6"`
				TapName  string `json:"tap_name"`
				Policy   struct {
					DefaultDeny  bool     `json:"default_deny"`
					AllowDomains []string `json:"allow_domains"`
				} `json:"policy"`
			} `json:"network"`
		} `json:"sandboxes"`
	}
	code, stdout, stderr = st.runCLIJSON(&forkOut,
		"sandbox", "fork-many",
		"--from-snapshot", snap.SnapshotID,
		"--count", "4",
		"--prefix", "sb-c8-child",
	)
	require.Equal(t, 0, code, "stdout=%s stderr=%s", stdout, stderr)
	require.Len(t, forkOut.Sandboxes, 4)
	require.Equal(t, 4, st.netCtrl.activeCount())

	seenIPv4 := make(map[string]struct{}, 4)
	seenTAP := make(map[string]struct{}, 4)
	for _, ch := range forkOut.Sandboxes {
		require.Equal(t, "egress", ch.Network.Mode)
		require.NotEmpty(t, ch.Network.SlotIPv4)
		require.NotEmpty(t, ch.Network.TapName)
		require.True(t, ch.Network.Policy.DefaultDeny)
		require.Equal(t, []string{"api.github.com"}, ch.Network.Policy.AllowDomains)
		seenIPv4[ch.Network.SlotIPv4] = struct{}{}
		seenTAP[ch.Network.TapName] = struct{}{}

		loadReqs := st.fcRequestsFor(ch.SandboxID, "/snapshot/load")
		require.Len(t, loadReqs, 1)
		overrides, ok := loadReqs[0].Body["network_overrides"].([]any)
		require.True(t, ok, "expected network_overrides on snapshot/load for %s", ch.SandboxID)
		require.Len(t, overrides, 1)
		ov0, ok := overrides[0].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "eth0", ov0["iface_id"])
		require.Equal(t, ch.Network.TapName, ov0["host_dev_name"])

		chArgs := st.jailerArgs(ch.SandboxID)
		require.Contains(t, chArgs, "--netns")
	}
	require.Len(t, seenIPv4, 4)
	require.Len(t, seenTAP, 4)

	_, toggleErr := st.rpcClient.ForkSandbox(context.Background(), connect.NewRequest(&computev1.ForkSandboxRequest{
		FromSnapshotId:   snap.SnapshotID,
		TargetSandboxIds: []string{"sb-c8-bad-toggle"},
		NetworkMode:      computev1.NetworkMode_NETWORK_MODE_NONE,
	}))
	require.Error(t, toggleErr)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(toggleErr))

	var restoreCalls atomic.Int32
	st.mu.Lock()
	st.onRestorePrepare = func(_ context.Context, _ firecracker.RestoreSpec) error {
		if restoreCalls.Add(1) == 3 {
			return errors.New("injected mid-fanout restore failure")
		}
		return nil
	}
	st.mu.Unlock()

	code, _, stderr = st.runCLI(
		"sandbox", "fork-many",
		"--from-snapshot", snap.SnapshotID,
		"--count", "4",
		"--prefix", "sb-c8-rollback",
	)
	require.Equal(t, 1, code)
	require.Contains(t, stderr, "injected mid-fanout restore failure")
	require.Equal(t, 4, st.netCtrl.activeCount(), "failed mid-fanout fork must roll back all newly allocated slots")
}

func TestC8Step64_FullStackE2E_GivenHibernateWakeStopFailureAndOrphanReconcile_ThenPreservesStateAndCleansOrphanTAPs(t *testing.T) {
	st := newC8E2EStack(t, true)

	var created struct {
		SandboxID string `json:"sandbox_id"`
		Network   struct {
			Mode     string `json:"mode"`
			SlotIPv4 string `json:"slot_ipv4"`
			TapName  string `json:"tap_name"`
		} `json:"network"`
	}
	code, stdout, stderr := st.runCLIJSON(&created,
		"sandbox", "create", "sb-c8-hib",
		"--network", "egress",
		"--egress-default-deny",
		"--egress-allow-port", "443",
	)
	require.Equal(t, 0, code, "stdout=%s stderr=%s", stdout, stderr)
	origTap := created.Network.TapName
	require.True(t, st.netCtrl.hasActiveTap(origTap))

	code, _, stderr = st.runCLI("sandbox", "hibernate", "sb-c8-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.False(t, st.netCtrl.hasActiveTap(origTap))
	require.Equal(t, 0, st.netCtrl.activeCount())

	st.netCtrl.setHealthErr(errors.New("egress supervisor restarting"))
	code, _, stderr = st.runCLI("sandbox", "wake", "sb-c8-hib")
	require.Equal(t, 1, code)
	require.Contains(t, stderr, "bowld egress")

	var stillHib struct {
		State   string `json:"state"`
		Network struct {
			Mode string `json:"mode"`
		} `json:"network"`
	}
	code, stdout, stderr = st.runCLIJSON(&stillHib, "sandbox", "get", "sb-c8-hib")
	require.Equal(t, 0, code, "stdout=%s stderr=%s", stdout, stderr)
	require.Equal(t, "hibernated", stillHib.State)
	require.Equal(t, "egress", stillHib.Network.Mode)

	st.netCtrl.setHealthErr(nil)
	var woken struct {
		State   string `json:"state"`
		Network struct {
			Mode     string `json:"mode"`
			SlotIPv4 string `json:"slot_ipv4"`
			TapName  string `json:"tap_name"`
		} `json:"network"`
	}
	code, stdout, stderr = st.runCLIJSON(&woken, "sandbox", "wake", "sb-c8-hib")
	require.Equal(t, 0, code, "stdout=%s stderr=%s", stdout, stderr)
	require.Equal(t, "running", woken.State)
	require.Equal(t, "egress", woken.Network.Mode)
	require.NotEmpty(t, woken.Network.TapName)
	require.NotEmpty(t, woken.Network.SlotIPv4)
	require.True(t, st.netCtrl.hasActiveTap(woken.Network.TapName))

	loadReqs := st.fcRequestsFor("sb-c8-hib", "/snapshot/load")
	require.Len(t, loadReqs, 1)
	overrides, ok := loadReqs[0].Body["network_overrides"].([]any)
	require.True(t, ok)
	require.Len(t, overrides, 1)

	st.mu.Lock()
	hibProc := st.procs["sb-c8-hib"]
	st.mu.Unlock()
	require.NotNil(t, hibProc)
	hibProc.setKillErr(errors.New("simulated EPERM killing vm"))

	code, _, stderr = st.runCLI("sandbox", "stop", "sb-c8-hib")
	require.Equal(t, 1, code)
	require.Contains(t, stderr, "simulated EPERM killing vm")
	require.True(t, st.netCtrl.hasActiveTap(woken.Network.TapName), "slot/TAP must be preserved when VM stop fails")

	hibProc.setKillErr(nil)
	code, _, stderr = st.runCLI("sandbox", "stop", "sb-c8-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.False(t, st.netCtrl.hasActiveTap(woken.Network.TapName))

	orphanRec, err := st.computeStore.ReserveSpawnIntent(context.Background(), computestore.SpawnIntentRequest{
		SandboxID:   "sb-c8-orphan",
		NetworkMode: computestore.NetworkModeEgress,
		TapName:     "btaporph99",
		SlotIPv4:    "100.64.0.99",
	})
	require.NoError(t, err)
	require.Equal(t, "btaporph99", orphanRec.TapName)

	st.shutdown()

	reopenedStore, err := computestore.Open(computestore.Options{
		Dir:          st.computeDir,
		UIDPoolStart: 121000,
		UIDPoolEnd:   121100,
		Now:          st.clock.Now,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopenedStore.Close() })

	osCleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		AllowedChrootBaseDir:   st.chrootBase,
		AllowedSnapshotBaseDir: st.snapDir,
		TapCleaner:             st.netCtrl.CleanOrphanTAP,
	})
	report, err := reopenedStore.ReconcileOrphans(context.Background(), osCleaner)
	require.NoError(t, err)
	require.Equal(t, 1, report.Found)
	require.Equal(t, 1, report.Cleaned)

	gotOrphan, err := reopenedStore.GetBySandboxID(context.Background(), "sb-c8-orphan")
	require.NoError(t, err)
	require.Equal(t, computestore.StateOrphaned, gotOrphan.State)

	st.netCtrl.mu.Lock()
	cleaned := append([]string(nil), st.netCtrl.cleanedOrphans...)
	st.netCtrl.mu.Unlock()
	require.Contains(t, cleaned, "btaporph99")
}
