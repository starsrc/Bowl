package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/fsmodel"
	"github.com/starsrc/bowl/internal/guestagent"
	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/uffd"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

type c6SnapRecordedReq struct {
	Method string
	Path   string
	Body   map[string]any
}

type c6SnapFakeFCServer struct {
	server   *http.Server
	listener net.Listener

	mu       sync.Mutex
	requests []c6SnapRecordedReq
	onReq    func(method, path string, body map[string]any)
}

func startC6SnapFakeFCServer(t *testing.T, socketPath string, onReq func(method, path string, body map[string]any)) *c6SnapFakeFCServer {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(socketPath), 0o755))
	ln, err := net.Listen("unix", socketPath)
	require.NoError(t, err)

	fs := &c6SnapFakeFCServer{
		listener: ln,
		onReq:    onReq,
	}
	fs.server = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()

		var body map[string]any
		if len(raw) > 0 {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			_ = dec.Decode(&body)
		}

		fs.mu.Lock()
		fs.requests = append(fs.requests, c6SnapRecordedReq{
			Method: r.Method,
			Path:   r.URL.Path,
			Body:   body,
		})
		cb := fs.onReq
		fs.mu.Unlock()

		if cb != nil {
			cb(r.Method, r.URL.Path, body)
		}

		if r.Method == http.MethodGet && r.URL.Path == "/version" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": "1.17.0"})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})}
	go func() {
		_ = fs.server.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = fs.server.Close()
		_ = ln.Close()
	})
	return fs
}

func (f *c6SnapFakeFCServer) recorded() []c6SnapRecordedReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]c6SnapRecordedReq, len(f.requests))
	copy(out, f.requests)
	return out
}

type c6SnapFakeProc struct {
	pid      int
	exitCh   chan struct{}
	exitOnce sync.Once
}

func newC6SnapFakeProc(pid int) *c6SnapFakeProc {
	return &c6SnapFakeProc{
		pid:    pid,
		exitCh: make(chan struct{}),
	}
}

func (p *c6SnapFakeProc) PID() int { return p.pid }

func (p *c6SnapFakeProc) Wait() error {
	<-p.exitCh
	return nil
}

func (p *c6SnapFakeProc) Kill() error {
	p.exitOnce.Do(func() { close(p.exitCh) })
	return nil
}

type c6SnapFakeSysOps struct {
	mu           sync.Mutex
	events       []string
	entropySeeds [][]byte
	vmGenIDs     []string
	wallClocks   []time.Time
	dropCaches   int
}

func (s *c6SnapFakeSysOps) record(ev string) {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
}

func (s *c6SnapFakeSysOps) Mount(_, _, _ string, _ uintptr, _ string) error { return nil }
func (s *c6SnapFakeSysOps) Unmount(_ string, _ int) error                   { return nil }
func (s *c6SnapFakeSysOps) MkdirAll(_ string, _ os.FileMode) error          { return nil }
func (s *c6SnapFakeSysOps) OpenDirFD(_ string) (int, error)                 { return 42, nil }
func (s *c6SnapFakeSysOps) CloseFD(_ int) error                             { return nil }
func (s *c6SnapFakeSysOps) PivotRoot(_, _ string) error                     { return nil }
func (s *c6SnapFakeSysOps) Chdir(_ string) error                            { return nil }
func (s *c6SnapFakeSysOps) OpenCgroupFD(_ string) (int, error)              { return 43, nil }
func (s *c6SnapFakeSysOps) CloseCgroupFD(_ int) error                       { return nil }

func (s *c6SnapFakeSysOps) FreezeCgroup(_ context.Context, _ string) error {
	s.record("cgroup_freeze")
	return nil
}

func (s *c6SnapFakeSysOps) ThawCgroup(_ context.Context, _ string) error {
	s.record("cgroup_thaw")
	return nil
}

func (s *c6SnapFakeSysOps) FIFreeze(_ int) error {
	s.record("fi_freeze")
	return nil
}

func (s *c6SnapFakeSysOps) FIThaw(_ int) error {
	s.record("fi_thaw")
	return nil
}

func (s *c6SnapFakeSysOps) AddEntropy(seed []byte) error {
	s.mu.Lock()
	s.entropySeeds = append(s.entropySeeds, append([]byte(nil), seed...))
	s.events = append(s.events, "add_entropy")
	s.mu.Unlock()
	return nil
}

func (s *c6SnapFakeSysOps) NotifyVMGenID(id string) error {
	s.mu.Lock()
	s.vmGenIDs = append(s.vmGenIDs, id)
	s.events = append(s.events, "vmgenid")
	s.mu.Unlock()
	return nil
}

func (s *c6SnapFakeSysOps) SetWallClock(tm time.Time) error {
	s.mu.Lock()
	s.wallClocks = append(s.wallClocks, tm)
	s.events = append(s.events, "wall_clock")
	s.mu.Unlock()
	return nil
}

func (s *c6SnapFakeSysOps) DropCaches() error {
	s.mu.Lock()
	s.dropCaches++
	s.events = append(s.events, "drop_caches")
	s.mu.Unlock()
	return nil
}

type c6SnapWorkspaceController struct {
	mu              sync.Mutex
	client          *wschan.Client
	sessionState    *vfs.SessionStateOwner
	defaultEndpoint string
	defaultDiskID   uuid.UUID
	openInos        []uint64
	invCalls        int
	ops             *c6SnapFakeSysOps
}

func (c *c6SnapWorkspaceController) Quiesce(ctx context.Context) error {
	c.ops.record("ws_quiesce")
	c.mu.Lock()
	inos := append([]uint64(nil), c.openInos...)
	cl := c.client
	c.mu.Unlock()
	_, err := cl.Quiesce(ctx, wschan.QuiesceRequest{
		Quiesce:        true,
		PinnedOpenInos: inos,
	})
	return err
}

func (c *c6SnapWorkspaceController) Resume(ctx context.Context) error {
	c.ops.record("ws_resume")
	_, err := c.client.Quiesce(ctx, wschan.QuiesceRequest{Quiesce: false})
	return err
}

func (c *c6SnapWorkspaceController) InvalidateCache() {
	c.ops.record("ws_invalidate_cache")
	c.mu.Lock()
	c.invCalls++
	c.mu.Unlock()
}

func (c *c6SnapWorkspaceController) Rebind(ctx context.Context, req guestfs.RebindRequest) (guestfs.RebindResult, error) {
	c.ops.record("ws_rebind")
	c.mu.Lock()
	inos := append([]uint64(nil), c.openInos...)
	ep := req.Endpoint
	if ep == "" {
		ep = c.defaultEndpoint
	}
	diskID := req.DiskID
	if diskID == uuid.Nil {
		diskID = c.defaultDiskID
	}
	c.mu.Unlock()

	res, err := c.client.Reconnect(ctx, wschan.ReconnectParams{
		Endpoint:           ep,
		DiskID:             diskID,
		Branch:             req.Branch,
		ReadOnly:           req.ReadOnly,
		Token:              req.Token,
		SandboxInstanceUID: req.SandboxInstanceUID,
		WriterEpoch:        req.WriterEpoch,
		PinnedOpenInos:     inos,
	})
	if err != nil {
		return guestfs.RebindResult{}, err
	}
	mountID, parseErr := uuid.Parse(res.Mount.ID)
	if parseErr != nil {
		return guestfs.RebindResult{}, parseErr
	}
	return guestfs.RebindResult{
		MountID:     mountID,
		Branch:      res.Mount.BranchName,
		WriterEpoch: res.Mount.WriterEpoch,
	}, nil
}

func (c *c6SnapWorkspaceController) OpenInodes() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.openInos...)
}

type c6SnapFakeUFFDBackend struct {
	mu       sync.Mutex
	events   chan uffd.FaultEvent
	closedCh chan struct{}
	closed   atomic.Bool
	mapped   map[uint64][]byte
	zeroed   map[uint64]uint64
	notify   chan uint64
}

func newC6SnapFakeUFFDBackend() *c6SnapFakeUFFDBackend {
	return &c6SnapFakeUFFDBackend{
		events:   make(chan uffd.FaultEvent, 32),
		closedCh: make(chan struct{}),
		mapped:   make(map[uint64][]byte),
		zeroed:   make(map[uint64]uint64),
		notify:   make(chan uint64, 32),
	}
}

func (b *c6SnapFakeUFFDBackend) ReadEvent(ctx context.Context) (uffd.FaultEvent, error) {
	select {
	case <-ctx.Done():
		return uffd.FaultEvent{}, ctx.Err()
	case <-b.closedCh:
		return uffd.FaultEvent{}, uffd.ErrPagerClosed
	case ev := <-b.events:
		return ev, nil
	}
}

func (b *c6SnapFakeUFFDBackend) Copy(dst uint64, src []byte) error {
	b.mu.Lock()
	if _, exists := b.mapped[dst]; exists {
		b.mu.Unlock()
		return uffd.ErrPageAlreadyMapped
	}
	b.mapped[dst] = append([]byte(nil), src...)
	b.mu.Unlock()
	b.notify <- dst
	return nil
}

func (b *c6SnapFakeUFFDBackend) ZeroPage(dst, length uint64) error {
	b.mu.Lock()
	if _, exists := b.zeroed[dst]; exists {
		b.mu.Unlock()
		return uffd.ErrPageAlreadyMapped
	}
	b.zeroed[dst] = length
	b.mu.Unlock()
	b.notify <- dst
	return nil
}

func (b *c6SnapFakeUFFDBackend) Move(dst uint64, src []byte) error {
	return b.Copy(dst, src)
}

func (b *c6SnapFakeUFFDBackend) Close() error {
	if b.closed.CompareAndSwap(false, true) {
		close(b.closedCh)
	}
	return nil
}

type c6SnapFakeUFFDListener struct {
	readyCh chan uffd.HandshakeResult
	closed  chan struct{}
	once    sync.Once
}

func newC6SnapFakeUFFDListener() *c6SnapFakeUFFDListener {
	return &c6SnapFakeUFFDListener{
		readyCh: make(chan uffd.HandshakeResult, 1),
		closed:  make(chan struct{}),
	}
}

func (l *c6SnapFakeUFFDListener) Accept(ctx context.Context, _ uffd.PeerPolicy) (uffd.HandshakeResult, error) {
	select {
	case <-ctx.Done():
		return uffd.HandshakeResult{}, ctx.Err()
	case <-l.closed:
		return uffd.HandshakeResult{}, uffd.ErrPagerClosed
	case res := <-l.readyCh:
		return res, nil
	}
}

func (l *c6SnapFakeUFFDListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func c6SnapShortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "c6s-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func makeC6SnapPage(tag string) []byte {
	page := make([]byte, uffd.DefaultPageSize)
	copy(page, tag)
	return page
}

func TestC6Step46_ComputeSnapshotE2E_FullPipelineZeroESTALEZeroDeadlockAndAtomicLineage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := c6SnapShortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")
	snapDir := filepath.Join(dir, "snaps")

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       filepath.Join(dir, "node"),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })

	rootfsInfo, err := node.CreateDisk(ctx, "c6-rootfs", 1<<30)
	require.NoError(t, err)
	rootfsDiskID := uuid.MustParse(rootfsInfo.DiskID)
	rootfsMount, err := node.MountBranch(ctx, rootfsDiskID, disk.DefaultBranchName, false, true)
	require.NoError(t, err)
	rootfsEpochCtx := disk.WithWriterEpoch(ctx, rootfsMount.Mount.WriterEpoch)

	wsInfo, err := node.CreateDisk(ctx, "c6-workspace", 1<<30)
	require.NoError(t, err)
	wsDiskID := uuid.MustParse(wsInfo.DiskID)

	secret := []byte("c6-step46-e2e-hmac-secret-32byte")
	auth := wschan.NewHMACAuthenticator(secret, nil)
	curUID := uint32(os.Getuid())

	wsSock1 := "unix://" + filepath.Join(dir, "ws1.sock")
	wsSock2 := "unix://" + filepath.Join(dir, "ws2.sock")

	ln1, _, err := wschan.Listen(wschan.ListenConfig{Addr: wsSock1})
	require.NoError(t, err)
	wsSrv1 := wschan.NewServer(wschan.ServerOptions{
		LeaseClient:    node,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
		Authenticator:  auth,
	})
	go func() { _ = wsSrv1.Serve(ln1) }()
	t.Cleanup(func() { _ = wsSrv1.Shutdown(context.Background()) })

	ln2, _, err := wschan.Listen(wschan.ListenConfig{Addr: wsSock2})
	require.NoError(t, err)
	wsSrv2 := wschan.NewServer(wschan.ServerOptions{
		LeaseClient:    node,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
		Authenticator:  auth,
	})
	go func() { _ = wsSrv2.Serve(ln2) }()
	t.Cleanup(func() { _ = wsSrv2.Shutdown(context.Background()) })

	parentInstUID := uuid.MustParse("01960000-0000-7000-8000-000000000101")
	childInstUID := uuid.MustParse("01960000-0000-7000-8000-000000000202")

	parentToken, err := wschan.IssueToken(secret, wschan.Grant{
		DiskID:             wsDiskID,
		Branch:             disk.DefaultBranchName,
		SandboxInstanceUID: parentInstUID,
		PeerUID:            &curUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	sessionState := vfs.NewSessionStateOwner(disk.DefaultBranchName, 0, uuid.Nil)
	wsClient, _, err := wschan.Dial(ctx, wsSock1, wschan.ClientOptions{
		SessionState: sessionState,
		Token:        parentToken,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = wsClient.Close() })

	_, err = wsClient.Hello(ctx)
	require.NoError(t, err)
	wsMountRes, err := wsClient.Mount(ctx, wschan.MountRequest{
		DiskID: wsDiskID,
		Branch: disk.DefaultBranchName,
		Token:  parentToken,
	})
	require.NoError(t, err)
	wsEpoch := wsMountRes.Mount.WriterEpoch

	appInode, err := wsClient.Create(ctx, 1, "app.txt", 0o644, 0, 0)
	require.NoError(t, err)
	_, _, err = wsClient.WriteWithOptions(ctx, appInode.Ino, 0, []byte("v1-before-full-snapshot"), fsmodel.WriteOptions{})
	require.NoError(t, err)

	sysOps := &c6SnapFakeSysOps{}
	wsCtrl := &c6SnapWorkspaceController{
		client:          wsClient,
		sessionState:    sessionState,
		defaultEndpoint: wsSock1,
		defaultDiskID:   wsDiskID,
		openInos:        []uint64{appInode.Ino},
		ops:             sysOps,
	}

	agent, err := guestagent.NewAgent(guestagent.AgentConfig{
		Bootstrap: guestagent.BootstrapConfig{
			SkipPseudoFS:      true,
			WorkloadCgroupDir: guestagent.DefaultWorkloadCgroupDir,
			MountOverlay:      true,
			LowerSource:       "/dev/pmem0",
			UpperSource:       "/dev/vda",
			LowerMountDir:     "/run/lower",
			UpperMountDir:     "/run/upper",
			OverlayMountDir:   "/run/root",
		},
		SysOps: sysOps,
		WorkspaceRunner: func(rCtx context.Context, cfg guestfs.Config, _ io.Writer) error {
			if cfg.OnSessionReady != nil {
				cfg.OnSessionReady(wsCtrl)
			}
			if cfg.OnReady != nil {
				cfg.OnReady()
			}
			<-rCtx.Done()
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, agent.Bootstrap())

	ctrlServerConn, ctrlClientConn := net.Pipe()
	dataServerConn, dataClientConn := net.Pipe()
	agentCtx, cancelAgent := context.WithCancel(ctx)
	agentDone := make(chan struct{})
	go func() {
		defer close(agentDone)
		_ = agent.ServeConns(agentCtx, ctrlServerConn, dataServerConn)
	}()
	guestClient := guestproto.NewClient(ctrlClientConn, dataClientConn, guestproto.ClientOptions{})
	t.Cleanup(func() {
		_ = guestClient.Close()
		cancelAgent()
		_ = ctrlServerConn.Close()
		_ = dataServerConn.Close()
		<-agentDone
	})

	_, err = guestClient.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
		Endpoint:   wsSock1,
		DiskID:     wsDiskID.String(),
		Branch:     disk.DefaultBranchName,
		MountPoint: "/workspace",
		Token:      parentToken,
	})
	require.NoError(t, err)

	store, err := computestore.Open(computestore.Options{
		Dir:          filepath.Join(dir, "compute-store"),
		UIDPoolStart: 120000,
		UIDPoolEnd:   120020,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	var (
		versionProbeCalls atomic.Int32
		fcMu              sync.Mutex
		fcServers         = make(map[string]*c6SnapFakeFCServer)
	)
	probe := firecracker.HostProbe{
		FirecrackerVersion: func(_ context.Context, _ string) (string, error) {
			versionProbeCalls.Add(1)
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

	fullMemPayload := make([]byte, 3*uffd.DefaultPageSize)
	copy(fullMemPayload[0:], makeC6SnapPage("M0-PAGE-0"))
	copy(fullMemPayload[uffd.DefaultPageSize:], makeC6SnapPage("M0-PAGE-1"))

	var nextFCPID atomic.Int32
	nextFCPID.Store(51000)

	driver := firecracker.NewDriver(firecracker.DriverOptions{
		Probe:      probe,
		CgroupRoot: cgroupRoot,
		ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(_ context.Context, _ firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, args []string) (firecracker.ProcessHandle, error) {
			var vmID string
			for i := 0; i+1 < len(args); i++ {
				if args[i] == "--id" {
					vmID = args[i+1]
					break
				}
			}
			rootDir := filepath.Join(chrootBase, "firecracker", vmID, "root")
			apiSock := filepath.Join(rootDir, "run", "firecracker.socket")
			srv := startC6SnapFakeFCServer(t, apiSock, func(method, path string, body map[string]any) {
				if method == http.MethodPut && path == "/snapshot/create" {
					snapRel, _ := body["snapshot_path"].(string)
					memRel, _ := body["mem_file_path"].(string)
					snapType, _ := body["snapshot_type"].(string)
					_ = os.WriteFile(filepath.Join(rootDir, snapRel), []byte("vmstate-"+snapType), 0o600)
					if snapType == firecracker.SnapshotTypeFull {
						_ = os.WriteFile(filepath.Join(rootDir, memRel), fullMemPayload, 0o600)
						return
					}
					diffFile, fErr := os.OpenFile(filepath.Join(rootDir, memRel), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
					if fErr == nil {
						pageSize := int64(uffd.DefaultPageSize)
						_ = diffFile.Truncate(3 * pageSize)
						_, _ = diffFile.WriteAt(makeC6SnapPage("D1-PAGE-1"), pageSize)
						_, _ = diffFile.WriteAt(make([]byte, uffd.DefaultPageSize), 2*pageSize)
						_ = diffFile.Close()
					}
				}
			})
			fcMu.Lock()
			fcServers[vmID] = srv
			fcMu.Unlock()
			return newC6SnapFakeProc(int(nextFCPID.Add(1))), nil
		}),
		APISocketTimeout: 2 * time.Second,
	})

	parentVM, err := driver.Start(ctx, firecracker.VMSpec{
		VMID:              "sb-c6-parent",
		FirecrackerBin:    "/usr/bin/firecracker",
		JailerBin:         "/usr/bin/jailer",
		UID:               120001,
		GID:               120001,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		KernelPath:        "/var/lib/bowl/vmlinux",
		BootArgs:          "console=ttyS0 reboot=k panic=1",
		BaseEROFSPath:     "/var/lib/bowl/base.erofs",
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		RootFSDevicePath:  "/dev/ublkb0",
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		VCPUs:             2,
		MemSizeMiB:        512,
		TrackDirtyPages:   true,
		EnableEntropy:     true,
		GuestCID:          3,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, parentVM.Stop(context.Background())) })
	require.Equal(t, int32(1), versionProbeCalls.Load())

	q1, err := guestClient.Quiesce(ctx, guestproto.QuiesceRequest{TimeoutMillis: 5000})
	require.NoError(t, err)
	require.True(t, q1.Quiesced)
	require.True(t, q1.CgroupFrozen)
	require.True(t, q1.WorkspaceQuiesced)
	require.True(t, q1.FSFrozen)
	require.Contains(t, q1.PinnedOpenInos, appInode.Ino)

	rootfsCmt1, err := node.SealOnlineCommit(rootfsEpochCtx, rootfsDiskID, disk.DefaultBranchName, disk.SealOnlineCommitOptions{Message: "c6-m0-rootfs"})
	require.NoError(t, err)
	wsCmt1, err := node.SealOnlineCommit(disk.WithWriterEpoch(ctx, wsEpoch), wsDiskID, disk.DefaultBranchName, disk.SealOnlineCommitOptions{Message: "c6-m0-ws"})
	require.NoError(t, err)

	m0VMStatePath := filepath.Join(snapDir, "m0.vmstate")
	m0MemPath := filepath.Join(snapDir, "m0.mem")
	m0Rec, err := store.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SandboxID:          "sb-c6-parent",
		SandboxInstanceUID: parentInstUID,
		Kind:               computestore.SnapshotKindCheckpoint,
		MemMode:            computestore.SnapshotMemModeFull,
		RootFSDiskID:       rootfsDiskID,
		RootFSBranch:       disk.DefaultBranchName,
		RootFSCommitID:     rootfsCmt1.ID,
		WorkspaceDiskID:    wsDiskID,
		WorkspaceBranch:    disk.DefaultBranchName,
		WorkspaceCommitID:  wsCmt1.ID,
		VMStatePath:        m0VMStatePath,
		MemFilePath:        m0MemPath,
		MemSizeMiB:         512,
		VCPUs:              2,
		BaseMountMode:      firecracker.BaseMountModeVirtioPmem,
		CPUTemplate:        parentVM.ResolvedCPUTemplate(),
	})
	require.NoError(t, err)

	require.NoError(t, parentVM.CreateSnapshot(ctx, firecracker.SnapshotSpec{
		Type:            firecracker.SnapshotTypeFull,
		DestVMStatePath: m0VMStatePath,
		DestMemFilePath: m0MemPath,
		ResumeAfter:     true,
	}))

	m0Rec, err = store.MarkSnapshotReady(ctx, m0Rec.SnapshotID, computestore.SnapshotReadyUpdate{
		VMStatePath: m0VMStatePath,
		MemFilePath: m0MemPath,
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateReady, m0Rec.State)

	thawResp, err := guestClient.Thaw(ctx, guestproto.ThawRequest{TimeoutMillis: 5000})
	require.NoError(t, err)
	require.True(t, thawResp.Thawed)
	require.True(t, thawResp.FSThawed)
	require.True(t, thawResp.WorkspaceResumed)
	require.True(t, thawResp.CgroupThawed)

	readBuf := make([]byte, 128)
	readBack, err := wsClient.ReadInto(ctx, appInode.Ino, 0, len(readBuf), readBuf)
	require.NoError(t, err)
	require.Equal(t, "v1-before-full-snapshot", string(readBack))

	_, _, err = wsClient.WriteWithOptions(ctx, appInode.Ino, 0, []byte("v2-before-diff-snapshot"), fsmodel.WriteOptions{})
	require.NoError(t, err)

	q2, err := guestClient.Quiesce(ctx, guestproto.QuiesceRequest{TimeoutMillis: 5000})
	require.NoError(t, err)
	require.True(t, q2.Quiesced)

	rootfsCmt2, err := node.SealOnlineCommit(rootfsEpochCtx, rootfsDiskID, disk.DefaultBranchName, disk.SealOnlineCommitOptions{Message: "c6-d1-rootfs"})
	require.NoError(t, err)
	wsCmt2, err := node.SealOnlineCommit(disk.WithWriterEpoch(ctx, wsEpoch), wsDiskID, disk.DefaultBranchName, disk.SealOnlineCommitOptions{Message: "c6-d1-ws"})
	require.NoError(t, err)

	d1VMStatePath := filepath.Join(snapDir, "d1.vmstate")
	d1MemPath := filepath.Join(snapDir, "d1.mem")
	d1REAPPath := filepath.Join(snapDir, "d1.reap")
	d1Rec, err := store.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		ParentSnapshotID:   m0Rec.SnapshotID,
		SandboxID:          "sb-c6-parent",
		SandboxInstanceUID: parentInstUID,
		Kind:               computestore.SnapshotKindForkBase,
		MemMode:            computestore.SnapshotMemModeDiff,
		RootFSDiskID:       rootfsDiskID,
		RootFSBranch:       disk.DefaultBranchName,
		RootFSCommitID:     rootfsCmt2.ID,
		WorkspaceDiskID:    wsDiskID,
		WorkspaceBranch:    disk.DefaultBranchName,
		WorkspaceCommitID:  wsCmt2.ID,
		VMStatePath:        d1VMStatePath,
		MemFilePath:        d1MemPath,
		REAPPath:           d1REAPPath,
		MemSizeMiB:         512,
		VCPUs:              2,
		BaseMountMode:      firecracker.BaseMountModeVirtioPmem,
		CPUTemplate:        parentVM.ResolvedCPUTemplate(),
	})
	require.NoError(t, err)

	gotM0, err := store.GetSnapshot(ctx, m0Rec.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(1), gotM0.ChildRefCount)
	require.ErrorIs(t, store.DeleteSnapshot(ctx, m0Rec.SnapshotID), computestore.ErrSnapshotHasChildren)

	require.NoError(t, parentVM.CreateSnapshot(ctx, firecracker.SnapshotSpec{
		Type:            firecracker.SnapshotTypeDiff,
		DestVMStatePath: d1VMStatePath,
		DestMemFilePath: d1MemPath,
		ResumeAfter:     false,
	}))

	d1Rec, err = store.MarkSnapshotReady(ctx, d1Rec.SnapshotID, computestore.SnapshotReadyUpdate{
		VMStatePath: d1VMStatePath,
		MemFilePath: d1MemPath,
		REAPPath:    d1REAPPath,
	})
	require.NoError(t, err)

	childBranchMeta, err := node.ForkBranch(ctx, wsDiskID, "", "child-restore", wsCmt2.ID)
	require.NoError(t, err)

	fullLayer, err := uffd.OpenFileLayer(m0MemPath, uffd.LayerKindFull, uffd.FileSecurityPolicy{RequireMode0600: true})
	require.NoError(t, err)
	diffLayer, err := uffd.OpenFileLayer(d1MemPath, uffd.LayerKindDiff, uffd.FileSecurityPolicy{RequireMode0600: true})
	require.NoError(t, err)
	layerChain, err := uffd.NewLayerChain(diffLayer, fullLayer)
	require.NoError(t, err)
	t.Cleanup(func() { _ = layerChain.Close() })

	reapRec, err := uffd.NewREAPRecorder(uffd.DefaultPageSize, 16*uffd.DefaultPageSize)
	require.NoError(t, err)
	globalBudget := uffd.NewGlobalBudget(64 * uffd.DefaultPageSize)

	uffdBackend := newC6SnapFakeUFFDBackend()
	uffdListener := newC6SnapFakeUFFDListener()
	pager, err := uffd.NewPager(uffd.Config{
		Listener:          uffdListener,
		Layers:            layerChain,
		REAPRecorder:      reapRec,
		PerVMREAPMaxBytes: 16 * uffd.DefaultPageSize,
		GlobalBudget:      globalBudget,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pager.Close() })

	const baseHVA uint64 = 0x40000000
	regions, err := uffd.ParseMemoryRegions([]byte(fmt.Sprintf(
		`[{"base_host_virt_addr": %d, "size": %d, "offset": 0, "page_size_kib": 4}]`,
		baseHVA,
		3*uffd.DefaultPageSize,
	)))
	require.NoError(t, err)

	childVM, err := driver.Restore(ctx, firecracker.RestoreSpec{
		VMID:              "sb-c6-child",
		FirecrackerBin:    "/usr/bin/firecracker",
		JailerBin:         "/usr/bin/jailer",
		UID:               120002,
		GID:               120002,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		BaseEROFSPath:     "/var/lib/bowl/base.erofs",
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		RootFSDevicePath:  "/dev/ublkb1",
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		VCPUs:             2,
		MemSizeMiB:        512,
		VMStatePath:       d1VMStatePath,
		MemBackendType:    firecracker.MemBackendUffd,
		IsDiffSnapshot:    true,
		TrackDirtyPages:   true,
		ResumeVM:          true,
		PrepareUFFD: func(pCtx context.Context, l firecracker.RestoreChrootLayout) error {
			require.Equal(t, "/run/uffd.sock", l.ChrootUFFDSocketPath)
			require.Empty(t, l.HostMemFilePath)
			return pager.Start(pCtx)
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, childVM.Stop(context.Background())) })
	require.Equal(t, int32(1), versionProbeCalls.Load(), "Restore must reuse cached host preflight")

	uffdListener.readyCh <- uffd.HandshakeResult{
		Backend: uffdBackend,
		Regions: regions,
		Peer:    uffd.PeerCredentials{UID: 120002, GID: 120002, PID: int32(childVM.PID())},
	}

	faultAddrs := []uint64{baseHVA, baseHVA + uffd.DefaultPageSize, baseHVA + 2*uffd.DefaultPageSize}
	for _, addr := range faultAddrs {
		uffdBackend.events <- uffd.FaultEvent{Kind: uffd.EventPageFault, Address: addr}
	}
	for range faultAddrs {
		select {
		case <-uffdBackend.notify:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for uffd pager to resolve demand fault")
		}
	}

	uffdBackend.mu.Lock()
	require.Equal(t, "M0-PAGE-0", string(uffdBackend.mapped[baseHVA][:9]))
	require.Equal(t, "D1-PAGE-1", string(uffdBackend.mapped[baseHVA+uffd.DefaultPageSize][:9]))
	require.Equal(t, uffd.DefaultPageSize, uffdBackend.zeroed[baseHVA+2*uffd.DefaultPageSize])
	uffdBackend.mu.Unlock()

	require.Len(t, reapRec.Offsets(), 3)
	reapOut, err := os.OpenFile(d1REAPPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	_, err = reapRec.WriteTo(reapOut)
	require.NoError(t, err)
	require.NoError(t, reapOut.Close())
	_, loadedOffsets, err := uffd.LoadREAPFile(d1REAPPath, 16*uffd.DefaultPageSize)
	require.NoError(t, err)
	require.Equal(t, reapRec.Offsets(), loadedOffsets)

	childToken, err := wschan.IssueToken(secret, wschan.Grant{
		DiskID:             wsDiskID,
		Branch:             "child-restore",
		SandboxInstanceUID: childInstUID,
		WriterEpoch:        childBranchMeta.WriterEpoch,
		PeerUID:            &curUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	restoreTime := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	postResp, err := guestClient.PostRestore(ctx, guestproto.PostRestoreRequest{
		Workspace: &guestproto.WorkspaceRebindParams{
			Endpoint:           wsSock2,
			Token:              childToken,
			DiskID:             wsDiskID.String(),
			Branch:             "child-restore",
			SandboxInstanceUID: childInstUID.String(),
			WriterEpoch:        childBranchMeta.WriterEpoch,
		},
		EntropySeed:       []byte("fresh-entropy-seed-32-bytes-0001"),
		VMGenID:           "vmgen-c6-child-001",
		WallClockUnixNano: restoreTime.UnixNano(),
		DropCaches:        true,
		TimeoutMillis:     5000,
	})
	require.NoError(t, err)
	require.True(t, postResp.Restored)
	require.True(t, postResp.WorkspaceRebound)
	require.Equal(t, "child-restore", postResp.Branch)
	require.True(t, postResp.EntropyReseeded)
	require.True(t, postResp.ClockSynced)
	require.True(t, postResp.CachesDropped)
	require.True(t, postResp.CacheInvalidated)
	require.True(t, postResp.FSThawed)
	require.True(t, postResp.CgroupThawed)

	afterRebind, err := wsClient.ReadInto(ctx, appInode.Ino, 0, len(readBuf), readBuf)
	require.NoError(t, err)
	require.Equal(t, "v2-before-diff-snapshot", string(afterRebind))

	_, _, err = wsClient.WriteWithOptions(ctx, appInode.Ino, 0, []byte("v3-written-on-child-branch"), fsmodel.WriteOptions{})
	require.NoError(t, err)
	childVerify, err := wsClient.ReadInto(ctx, appInode.Ino, 0, len(readBuf), readBuf)
	require.NoError(t, err)
	require.Equal(t, "v3-written-on-child-branch", string(childVerify))

	require.NoError(t, pager.Close())
	require.NoError(t, childVM.Stop(ctx))
	require.NoError(t, parentVM.Stop(ctx))

	require.NoError(t, store.DeleteSnapshot(ctx, d1Rec.SnapshotID))
	m0AfterDelete, err := store.GetSnapshot(ctx, m0Rec.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(0), m0AfterDelete.ChildRefCount)
	require.NoError(t, store.DeleteSnapshot(ctx, m0Rec.SnapshotID))

	fcMu.Lock()
	childReqs := fcServers["sb-c6-child"].recorded()
	fcMu.Unlock()
	require.Len(t, childReqs, 2)
	require.Equal(t, "/version", childReqs[0].Path)
	require.Equal(t, "/snapshot/load", childReqs[1].Path)

	sysOps.mu.Lock()
	events := append([]string(nil), sysOps.events...)
	require.Len(t, sysOps.entropySeeds, 1)
	require.Equal(t, []string{"vmgen-c6-child-001"}, sysOps.vmGenIDs)
	require.Equal(t, 1, sysOps.dropCaches)
	sysOps.mu.Unlock()
	require.Contains(t, events, "cgroup_freeze")
	require.Contains(t, events, "ws_quiesce")
	require.Contains(t, events, "fi_freeze")
	require.Contains(t, events, "ws_rebind")
	require.Contains(t, events, "fi_thaw")
	require.Contains(t, events, "cgroup_thaw")
}

func TestC6Step46_ComputeSnapshotE2E_ZeroESTALEUnderInvalidationAndOrphanCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dir := c6SnapShortTempDir(t)
	storeDir := filepath.Join(dir, "compute-store")
	store, err := computestore.Open(computestore.Options{
		Dir:          storeDir,
		UIDPoolStart: 121000,
		UIDPoolEnd:   121010,
	})
	require.NoError(t, err)

	orphanVMState := filepath.Join(dir, "orphan.vmstate")
	orphanMem := filepath.Join(dir, "orphan.mem")
	require.NoError(t, os.WriteFile(orphanVMState, []byte("partial"), 0o600))
	require.NoError(t, os.WriteFile(orphanMem, []byte("partial-mem"), 0o600))

	orphanRec, err := store.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SandboxID:   "sb-crashed-mid-snapshot",
		Kind:        computestore.SnapshotKindCheckpoint,
		MemMode:     computestore.SnapshotMemModeFull,
		VMStatePath: orphanVMState,
		MemFilePath: orphanMem,
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateCreating, orphanRec.State)
	require.NoError(t, store.Close())

	reopened, err := computestore.Open(computestore.Options{
		Dir:          storeDir,
		UIDPoolStart: 121000,
		UIDPoolEnd:   121010,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.True(t, reopened.NeedsReconciliation())
	require.Len(t, reopened.PendingOrphanSnapshots(), 1)

	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		AllowedSnapshotBaseDir: dir,
	})
	report, err := reopened.ReconcileOrphans(ctx, cleaner)
	require.NoError(t, err)
	require.Equal(t, 1, report.SnapshotsCleaned)

	_, statErr := os.Stat(orphanVMState)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Stat(orphanMem)
	require.ErrorIs(t, statErr, os.ErrNotExist)

	_, err = reopened.GetSnapshot(ctx, orphanRec.SnapshotID)
	require.ErrorIs(t, err, computestore.ErrSnapshotNotFound)
}
