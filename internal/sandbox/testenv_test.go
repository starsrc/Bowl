package sandbox_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pgtest"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/sandbox/vmm/vmmtest"
	"github.com/starsrc/bowl/internal/volume"
)

type faultableObjectStore struct {
	*objectstore.Store
	mu      sync.Mutex
	failAll bool
	failErr error
	puts    atomic.Int64
}

func (f *faultableObjectStore) SetFailAll(err error) {
	f.mu.Lock()
	f.failAll = err != nil
	f.failErr = err
	f.mu.Unlock()
}

func (f *faultableObjectStore) PutCount() int64 {
	return f.puts.Load()
}

func (f *faultableObjectStore) Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error) {
	f.puts.Add(1)
	f.mu.Lock()
	if f.failAll && f.failErr != nil {
		err := f.failErr
		f.mu.Unlock()
		return nil, err
	}
	f.mu.Unlock()
	return f.Store.Put(ctx, payload)
}

type failingVMMDriver struct {
	vmm.Driver
	failNext atomic.Bool
}

func (d *failingVMMDriver) Start(ctx context.Context, cfg vmm.StartConfig) (vmm.VM, error) {
	if d.failNext.Swap(false) {
		return nil, errors.New("simulated vmm start failure")
	}
	return d.Driver.Start(ctx, cfg)
}

type staticResolver struct {
	records map[string][]netip.Addr
}

func (r *staticResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if ips, ok := r.records[host]; ok {
		return ips, nil
	}
	return nil, fmt.Errorf("unknown host %s", host)
}

type recordingBlockServer struct {
	driver sandbox.BlockDriver
	mu     sync.Mutex
	mounts map[sandbox.ID]*volume.BlockMount
}

func (r *recordingBlockServer) Serve(ctx context.Context, socketPath string, backend vhostblk.BlockBackend) (vhostblk.Server, error) {
	srv, err := r.driver.Serve(ctx, socketPath, backend)
	if err != nil {
		return nil, err
	}
	if bm, ok := backend.(*volume.BlockMount); ok {
		r.mu.Lock()
		if r.mounts == nil {
			r.mounts = make(map[sandbox.ID]*volume.BlockMount)
		}
		r.mounts[sandbox.ID(bm.Mount().HolderID)] = bm
		r.mu.Unlock()
	}
	return srv, nil
}

func (r *recordingBlockServer) blockMount(id sandbox.ID) (*volume.BlockMount, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	bm, ok := r.mounts[id]
	return bm, ok
}

type sandboxTestEnv struct {
	cache        *faultableObjectStore
	volumes      *volume.Store
	blockDataDir string
	egressMgr    *egress.Manager
	mockVMM      *vmmtest.FakeDriver
	vmmDriver    *failingVMMDriver
	blkSpy       *recordingBlockServer
	mgr          *sandbox.Manager
	baseLayer    layer.LayerID
	baseUsage    volume.Usage
}

func (e *sandboxTestEnv) blockDevice(t *testing.T, id sandbox.ID) *volume.BlockMount {
	t.Helper()
	dev, ok := e.blkSpy.blockMount(id)
	if !ok {
		t.Fatalf("no recorded BlockMount for sandbox %s", id)
	}
	return dev
}

func (e *sandboxTestEnv) assertNoVolumeDeltaEntries(t *testing.T, volID volume.VolumeID) {
	t.Helper()
	dir := filepath.Join(e.blockDataDir, "branch-deltas", string(volID))
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Errorf("residual mount delta entries under %s = %v, want empty", dir, names)
	}
}

func shortIntegrationTempDir(t *testing.T, prefix string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", prefix)
	if err != nil {
		t.Fatalf("os.MkdirTemp(%q): %v", prefix, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func setupSandboxEnv(t *testing.T, egressOpts *egress.ManagerOptions) *sandboxTestEnv {
	t.Helper()
	ctx := t.Context()
	pool := pgtest.OpenPool(t)

	objects, err := objectstore.New(ctx, objectstore.Options{
		DataDir: filepath.Join(t.TempDir(), "objects"),
	})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}

	layers, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objects,
	})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}

	cache := &faultableObjectStore{Store: objects}

	blockDataDir := filepath.Join(t.TempDir(), "volume-block")
	volumes, err := volume.New(ctx, volume.Options{
		DB:              pool,
		Layers:          layers,
		Objects:         cache,
		BlockDataDir:    blockDataDir,
		MaxCachedImages: 8,
		DefaultMaxBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = volumes.Close() })

	var egMgr *egress.Manager
	var sandboxEgress sandbox.EgressManager
	if egressOpts != nil {
		opts := *egressOpts
		opts.DB = pool
		egMgr, err = egress.NewManager(ctx, opts)
		if err != nil {
			t.Fatalf("egress.NewManager: %v", err)
		}
		sandboxEgress = egMgr
		t.Cleanup(func() { _ = egMgr.Close() })
	}

	lm, err := layers.Create(ctx)
	if err != nil {
		t.Fatalf("create base image layer: %v", err)
	}
	etcDir, err := layers.Mkdir(ctx, lm.ID, layer.RootIno, "etc", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("mkdir /etc: %v", err)
	}
	osRel, err := layers.CreateFile(ctx, lm.ID, etcDir.Ino, "os-release", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("create /etc/os-release: %v", err)
	}
	osRelData := []byte("NAME=BowlLinux\nVERSION=8\n")
	if _, err := layers.WriteFile(ctx, lm.ID, osRel.Ino, bytes.NewReader(osRelData)); err != nil {
		t.Fatalf("write /etc/os-release: %v", err)
	}
	if _, err := layers.Seal(ctx, lm.ID); err != nil {
		t.Fatalf("seal base image layer: %v", err)
	}

	mockVMM := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnExec: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			return agentproto.ExecResponse{
				ExitCode: 0,
				Stdout:   []byte(req.Command + ":" + strings.Join(req.Args, ",")),
			}, nil
		},
	})
	failDriver := &failingVMMDriver{Driver: mockVMM}
	blkSpy := &recordingBlockServer{driver: vhostblk.NewDriver()}

	resolver := func(_ context.Context, imageRef string) (volume.RootfsSource, error) {
		if imageRef == "bad/image:missing" {
			return volume.RootfsSource{}, errors.New("image not found")
		}
		return volume.RootfsSource{
			ImageRef:    imageRef,
			BaseLayerID: lm.ID,
			BaseUsage: volume.Usage{
				Bytes: int64(len(osRelData)),
				Files: 2,
			},
		}, nil
	}

	workDir := shortIntegrationTempDir(t, "bowl-sb-*")

	mgr, err := sandbox.NewManager(sandbox.ManagerOptions{
		Volumes:     volumes,
		Egress:      sandboxEgress,
		VMM:         failDriver,
		BlockDriver: blkSpy,
		Images:      resolver,
		WorkDir:     workDir,
		LeaseTTL:    3 * time.Second,
	})
	if err != nil {
		t.Fatalf("sandbox.NewManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	return &sandboxTestEnv{
		cache:        cache,
		volumes:      volumes,
		blockDataDir: blockDataDir,
		egressMgr:    egMgr,
		mockVMM:      mockVMM,
		vmmDriver:    failDriver,
		blkSpy:       blkSpy,
		mgr:          mgr,
		baseLayer:    lm.ID,
		baseUsage:    volume.Usage{Bytes: int64(len(osRelData)), Files: 2},
	}
}

func mutateSandboxFS(t *testing.T, dev *volume.BlockMount, cmds []string) {
	t.Helper()
	if _, err := exec.LookPath("debugfs"); err != nil {
		t.Skip("debugfs not installed")
	}

	tmpDir := t.TempDir()
	imgPath := filepath.Join(tmpDir, "disk.img")
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatalf("Create temp img: %v", err)
	}
	if err := f.Truncate(dev.Size()); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate temp img: %v", err)
	}

	const bs = 4096
	totalBlocks := dev.Size() / bs
	origBlocks := make(map[int64][]byte)
	buf := make([]byte, bs)
	zeroBlk := make([]byte, bs)
	for blk := range totalBlocks {
		off := blk * bs
		if _, err := dev.ReadAt(buf, off); err != nil {
			_ = f.Close()
			t.Fatalf("dev.ReadAt blk %d: %v", blk, err)
		}
		if !bytes.Equal(buf, zeroBlk) {
			cp := slices.Clone(buf)
			origBlocks[blk] = cp
			if _, err := f.WriteAt(cp, off); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt temp img: %v", err)
			}
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close temp img: %v", err)
	}

	cmdFile := filepath.Join(tmpDir, "cmds.txt")
	if err := os.WriteFile(cmdFile, []byte(strings.Join(cmds, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("WriteFile cmds: %v", err)
	}
	out, err := exec.CommandContext(t.Context(), "debugfs", "-w", "-f", cmdFile, imgPath).CombinedOutput()
	if err != nil {
		t.Fatalf("debugfs failed: %v\noutput:\n%s", err, string(out))
	}

	rf, err := os.Open(imgPath)
	if err != nil {
		t.Fatalf("Open modified img: %v", err)
	}
	defer rf.Close()

	for blk := range totalBlocks {
		off := blk * bs
		if _, err := rf.ReadAt(buf, off); err != nil {
			t.Fatalf("rf.ReadAt blk %d: %v", blk, err)
		}
		orig, hadOrig := origBlocks[blk]
		if !hadOrig {
			if bytes.Equal(buf, zeroBlk) {
				continue
			}
		} else if bytes.Equal(buf, orig) {
			continue
		}
		if _, err := dev.WriteAt(buf, off); err != nil {
			t.Fatalf("dev.WriteAt dirty blk %d: %v", blk, err)
		}
	}
}
