package sandbox

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/sandbox/vmm/vmmtest"
	"github.com/starsrc/bowl/internal/volume"
)

type stubVolumeStore struct {
	getCalls    atomic.Int64
	createCalls atomic.Int64
	branches    sync.Map
}

func (s *stubVolumeStore) GetVolume(_ context.Context, id volume.VolumeID) (volume.Volume, error) {
	s.getCalls.Add(1)
	return volume.Volume{ID: id, Kind: volume.KindRootfs, DefaultBranch: "main"}, nil
}

func (s *stubVolumeStore) CreateVolume(_ context.Context, _ volume.CreateOptions) (volume.Volume, volume.Commit, error) {
	s.createCalls.Add(1)
	return volume.Volume{ID: "vol-created", Kind: volume.KindRootfs, DefaultBranch: "main"}, volume.Commit{ID: "c1"}, nil
}

func (s *stubVolumeStore) DeleteVolume(_ context.Context, _ volume.VolumeID) error {
	return nil
}

func (s *stubVolumeStore) OpenBlockMount(_ context.Context, _ volume.AcquireMountOptions) (*volume.BlockMount, error) {
	return nil, nil
}

func (s *stubVolumeStore) ResolveRef(_ context.Context, _ volume.VolumeID, _ string) (volume.Commit, error) {
	return volume.Commit{ID: "c1"}, nil
}

func (s *stubVolumeStore) CreateBranch(_ context.Context, _ volume.VolumeID, name, _ string) (volume.Branch, error) {
	s.branches.Store(name, true)
	return volume.Branch{Name: name}, nil
}

func (s *stubVolumeStore) DeleteBranch(_ context.Context, _ volume.VolumeID, name string) error {
	s.branches.Delete(name)
	return nil
}

type fakeBlockServer struct {
	sockPath  string
	closed    *atomic.Bool
	stopAfter func() bool
	closeOnce sync.Once
}

func (s *fakeBlockServer) SocketPath() string { return s.sockPath }

func (s *fakeBlockServer) Close() error {
	s.closeOnce.Do(func() {
		if s.stopAfter != nil {
			s.stopAfter()
		}
		if s.closed != nil {
			s.closed.Store(true)
		}
		_ = os.Remove(s.sockPath)
	})
	return nil
}

type fakeBlockDriver struct {
	mu       sync.Mutex
	serveCtx context.Context
	closed   atomic.Bool
}

func (d *fakeBlockDriver) Serve(ctx context.Context, socketPath string, _ vhostblk.BlockBackend) (vhostblk.Server, error) {
	if err := os.WriteFile(socketPath, []byte("sock"), 0o600); err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.serveCtx = ctx
	d.mu.Unlock()

	srv := &fakeBlockServer{
		sockPath: socketPath,
		closed:   &d.closed,
	}
	if ctx != nil && ctx.Done() != nil {
		srv.stopAfter = context.AfterFunc(ctx, func() {
			_ = srv.Close()
		})
	}
	return srv, nil
}

func (d *fakeBlockDriver) lastServeCtx() context.Context {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.serveCtx
}

type failingStartVMM struct {
	startErr error
}

func (d *failingStartVMM) Start(_ context.Context, _ vmm.StartConfig) (vmm.VM, error) {
	return nil, d.startErr
}

type failingJailerVMM struct {
	chrootBase   string
	observedMode os.FileMode
	startErr     error
}

func (d *failingJailerVMM) SandboxRuntimePaths(sandboxID string) vmm.RuntimePaths {
	chrootRoot := filepath.Join(d.chrootBase, "firecracker", sandboxID, "root")
	return vmm.RuntimePaths{
		UseJailer:       true,
		GID:             1002,
		ChrootDir:       chrootRoot,
		HostRootfsSock:  filepath.Join(chrootRoot, "blk.sock"),
		HostVsockPath:   filepath.Join(chrootRoot, "vsock.sock"),
		GuestVsockPath:  "/vsock.sock",
		HostAPISockPath: filepath.Join(chrootRoot, "run", "firecracker.socket"),
	}
}

func (d *failingJailerVMM) Start(_ context.Context, cfg vmm.StartConfig) (vmm.VM, error) {
	if fi, err := os.Stat(cfg.RootfsVhostSocket); err == nil {
		d.observedMode = fi.Mode().Perm()
	}
	return nil, d.startErr
}

type hookRouteStore struct {
	ingress.RouteStore
	onRegister func(route ingress.Route)
}

func (s *hookRouteStore) Register(route ingress.Route) error {
	if err := s.RouteStore.Register(route); err != nil {
		return err
	}
	if s.onRegister != nil {
		s.onRegister(route)
	}
	return nil
}

func shortTempDir(t *testing.T, prefix string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", prefix)
	if err != nil {
		t.Fatalf("os.MkdirTemp(%q): %v", prefix, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func newTestManager(t *testing.T, opts ManagerOptions) *Manager {
	t.Helper()
	if opts.Volumes == nil {
		opts.Volumes = &stubVolumeStore{}
	}
	if opts.VMM == nil {
		opts.VMM = vmmtest.NewFakeDriver(vmmtest.Hooks{})
	}
	if opts.BlockDriver == nil {
		opts.BlockDriver = &fakeBlockDriver{}
	}
	if opts.WorkDir == "" {
		opts.WorkDir = shortTempDir(t, "bowl-sb-*")
	}
	mgr, err := NewManager(opts)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}
