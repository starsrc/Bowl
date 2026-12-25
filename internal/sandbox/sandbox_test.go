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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

type faultableObjectStore struct {
	objectstore.Store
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

type sandboxTestEnv struct {
	pool         *pgxpool.Pool
	objects      objectstore.Store
	layers       layer.Store
	cache        *faultableObjectStore
	volumes      volume.Store
	blockDataDir string
	egressMgr    egress.Manager
	mockVMM      *vmm.MockDriver
	vmmDriver    *failingVMMDriver
	blkDriver    vhostblk.Driver
	mgr          *sandbox.Manager
	baseLayer    layer.LayerID
	baseUsage    volume.Usage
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
		t.Fatalf("expected no residual mount delta entries under %s, got %v", dir, names)
	}
}

func setupSandboxEnv(t *testing.T, egressOpts *egress.ManagerOptions) *sandboxTestEnv {
	t.Helper()
	ctx := context.Background()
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
		DB:                    pool,
		Layers:                layers,
		Objects:               cache,
		BlockDataDir:          blockDataDir,
		MaxCachedImages:       8,
		DefaultVolumeMaxBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() {
		_ = volumes.Close()
	})

	var egMgr egress.Manager
	if egressOpts != nil {
		opts := *egressOpts
		opts.DB = pool
		egMgr, err = egress.NewManager(ctx, opts)
		if err != nil {
			t.Fatalf("egress.NewManager: %v", err)
		}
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
	if _, err := layers.WriteAt(ctx, lm.ID, osRel.Ino, osRelData, 0); err != nil {
		t.Fatalf("write /etc/os-release: %v", err)
	}
	if _, err := layers.Seal(ctx, lm.ID); err != nil {
		t.Fatalf("seal base image layer: %v", err)
	}

	mockVMM := vmm.NewMockDriver(vmm.MockHooks{
		OnExec: func(ctx context.Context, vm *vmm.MockVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			return agentproto.ExecResponse{
				ExitCode: 0,
				Stdout:   []byte(req.Command + ":" + strings.Join(req.Args, ",")),
			}, nil
		},
	})
	failDriver := &failingVMMDriver{Driver: mockVMM}
	blkDriver := vhostblk.NewDriver()

	resolver := sandbox.ImageResolverFunc(func(ctx context.Context, imageRef string) (volume.RootfsSource, error) {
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
	})

	workDir, err := os.MkdirTemp("/tmp", "bowl-sb-*")
	if err != nil {
		t.Fatalf("MkdirTemp workDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	mgr, err := sandbox.NewManager(sandbox.Options{
		Volumes:     volumes,
		Egress:      egMgr,
		VMM:         failDriver,
		BlockServer: blkDriver,
		Images:      resolver,
		WorkDir:     workDir,
		LeaseTTL:    3 * time.Second,
	})
	if err != nil {
		t.Fatalf("sandbox.NewManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	env := &sandboxTestEnv{
		pool:         pool,
		objects:      objects,
		layers:       layers,
		cache:        cache,
		volumes:      volumes,
		blockDataDir: blockDataDir,
		egressMgr:    egMgr,
		mockVMM:      mockVMM,
		vmmDriver:    failDriver,
		blkDriver:    blkDriver,
		mgr:          mgr,
		baseLayer:    lm.ID,
		baseUsage:    volume.Usage{Bytes: int64(len(osRelData)), Files: 2},
	}

	return env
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
	out, err := exec.Command("debugfs", "-w", "-f", cmdFile, imgPath).CombinedOutput()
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

func TestValidationAndRollbackBehavior(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := context.Background()

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when neither Existing nor NewVolume is set, got %v", err)
	}
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing:  &sandbox.ExistingVolumeSpec{VolumeID: "v1", Branch: "main"},
		NewVolume: &sandbox.NewRootfsVolumeSpec{ImageRef: "alpine:latest"},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when both Existing and NewVolume are set, got %v", err)
	}
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{ImageRef: ""},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for empty ImageRef, got %v", err)
	}

	dataVol, _, err := env.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name: "data-only",
		Kind: volume.VolumeKindData,
	})
	if err != nil {
		t.Fatalf("CreateVolume data: %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{VolumeID: dataVol.ID, Branch: ""},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for missing Branch, got %v", err)
	}
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{VolumeID: "", Branch: "main"},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for missing VolumeID, got %v", err)
	}
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{VolumeID: dataVol.ID, Branch: dataVol.DefaultBranch},
	}); !errors.Is(err, sandbox.ErrVolumeKindMismatch) {
		t.Fatalf("expected ErrVolumeKindMismatch for data volume, got %v", err)
	}

	volsBefore, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}
	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "alpine:3.20",
			VolumeName: "should-rollback-vmm-fail",
		},
	}); err == nil {
		t.Fatalf("expected Create(NewVolume) to fail on VMM Start error")
	}
	volsAfterVMMFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after VMM fail: %v", err)
	}
	if len(volsAfterVMMFail) != len(volsBefore) {
		t.Fatalf("expected new volume rollback on VMM failure: before=%d after=%d", len(volsBefore), len(volsAfterVMMFail))
	}

	env.cache.SetFailAll(errors.New("cache disk offline"))
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "alpine:3.20",
			VolumeName: "should-rollback-cache-fail",
		},
	}); err == nil {
		t.Fatalf("expected Create(NewVolume) to fail when cache build fails")
	}
	env.cache.SetFailAll(nil)

	volsAfterCacheFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after cache fail: %v", err)
	}
	if len(volsAfterCacheFail) != len(volsBefore) {
		t.Fatalf("expected no leaked volume on cache build failure: before=%d after=%d", len(volsBefore), len(volsAfterCacheFail))
	}

	existingVol, _, err := env.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name: "preserve-me",
		Kind: volume.VolumeKindRootfs,
		Rootfs: &volume.RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume existing rootfs: %v", err)
	}

	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: existingVol.ID,
			Branch:   existingVol.DefaultBranch,
		},
	}); err == nil {
		t.Fatalf("expected Create(Existing) to fail on VMM Start error")
	}
	if _, err := env.volumes.GetVolume(ctx, existingVol.ID); err != nil {
		t.Fatalf("existing volume must NEVER be deleted on sandbox failure: %v", err)
	}
	mounts, err := env.volumes.ListMounts(ctx, existingVol.ID)
	if err != nil {
		t.Fatalf("ListMounts: %v", err)
	}
	if len(mounts) != 0 {
		t.Fatalf("expected lease released after failed Create(Existing), got %d mounts", len(mounts))
	}
}

func TestHotCommitConsecutiveAndImmediateMount(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := context.Background()

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "hot-commit-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create(NewVolume): %v", err)
	}

	execResp, err := env.mgr.Exec(ctx, sb.ID, sandbox.ExecRequest{
		Command: "uname",
		Args:    []string{"-a"},
	})
	if err != nil || execResp.ExitCode != 0 || string(execResp.Stdout) != "uname:-a" {
		t.Fatalf("Exec unexpected result: resp=%+v err=%v", execResp, err)
	}

	dev, err := env.mgr.BlockDevice(sb.ID)
	if err != nil {
		t.Fatalf("BlockDevice: %v", err)
	}

	payloadDir := t.TempDir()
	f1 := filepath.Join(payloadDir, "step1.txt")
	if err := os.WriteFile(f1, []byte("from-hot-commit-c2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile f1: %v", err)
	}
	mutateSandboxFS(t, dev, []string{
		"mkdir /workspace",
		fmt.Sprintf("write %s /workspace/step1.txt", f1),
	})

	c2, err := env.mgr.Commit(ctx, sb.ID, sandbox.CommitOptions{
		Message: "hot commit C2",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Hot Commit C2: %v", err)
	}

	execResp2, err := env.mgr.Exec(ctx, sb.ID, sandbox.ExecRequest{Command: "echo", Args: []string{"still-alive"}})
	if err != nil || execResp2.ExitCode != 0 {
		t.Fatalf("running sandbox must remain usable after hot commit: resp=%+v err=%v", execResp2, err)
	}

	f2 := filepath.Join(payloadDir, "step2.txt")
	if err := os.WriteFile(f2, []byte("from-hot-commit-c3\n"), 0o644); err != nil {
		t.Fatalf("WriteFile f2: %v", err)
	}
	mutateSandboxFS(t, dev, []string{
		fmt.Sprintf("write %s /workspace/step2.txt", f2),
	})

	c3, err := env.mgr.Commit(ctx, sb.ID, sandbox.CommitOptions{
		Message: "hot commit C3",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Consecutive Hot Commit C3: %v", err)
	}
	if len(c3.ParentIDs) != 1 || c3.ParentIDs[0] != c2.ID {
		t.Fatalf("expected C3 parent=%s, got %v", c2.ID, c3.ParentIDs)
	}

	if err := env.mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy original sandbox: %v", err)
	}

	roMount, err := env.volumes.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID:   sb.VolumeID,
		Branch:     sb.Branch,
		Mode:       volume.MountModeRO,
		HolderKind: volume.MountHolderSandbox,
		HolderID:   "sb-reader-1",
	})
	if err != nil {
		t.Fatalf("AcquireMount(ro) after commit: %v", err)
	}
	if roMount.CommitID != c3.ID || roMount.LayerID != c3.LayerID {
		t.Fatalf("RO mount returned stale commit/layer: got (%s, %s), want (%s, %s)",
			roMount.CommitID, roMount.LayerID, c3.ID, c3.LayerID)
	}
	rawTree, err := env.volumes.LoadRawTree(ctx, roMount.LayerID)
	if err != nil {
		t.Fatalf("LoadRawTree: %v", err)
	}
	if len(rawTree) < 5 {
		t.Fatalf("expected full raw tree with new files, got %d inodes", len(rawTree))
	}
	if err := env.volumes.ReleaseMount(ctx, roMount.ID); err != nil {
		t.Fatalf("ReleaseMount: %v", err)
	}

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb.VolumeID,
			Branch:   sb.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create(Existing) after commit: %v", err)
	}
	if sb2.BaseCommitID != c3.ID {
		t.Fatalf("expected sb2 BaseCommitID=%s, got %s", c3.ID, sb2.BaseCommitID)
	}

	dev2, err := env.mgr.BlockDevice(sb2.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb2: %v", err)
	}
	parsed, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	got1, err := parsed.ReadFile(parsed.ByPath["/workspace/step1.txt"])
	if err != nil || string(got1) != "from-hot-commit-c2\n" {
		t.Fatalf("sb2 /workspace/step1.txt mismatch: got=%q err=%v", string(got1), err)
	}
	got2, err := parsed.ReadFile(parsed.ByPath["/workspace/step2.txt"])
	if err != nil || string(got2) != "from-hot-commit-c3\n" {
		t.Fatalf("sb2 /workspace/step2.txt mismatch: got=%q err=%v", string(got2), err)
	}

	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2: %v", err)
	}
}

func TestForkDiffMergeAndFailFast(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := context.Background()

	parent, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "fork-merge-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create parent: %v", err)
	}

	parentDev, err := env.mgr.BlockDevice(parent.ID)
	if err != nil {
		t.Fatalf("BlockDevice parent: %v", err)
	}
	pFile := filepath.Join(t.TempDir(), "parent.txt")
	if err := os.WriteFile(pFile, []byte("parent-state\n"), 0o644); err != nil {
		t.Fatalf("WriteFile parent: %v", err)
	}
	mutateSandboxFS(t, parentDev, []string{
		fmt.Sprintf("write %s /parent.txt", pFile),
	})

	env.cache.SetFailAll(errors.New("cache boom during fork"))
	if _, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "failed-fork",
		CommitBeforeFork: true,
		CommitOptions:    sandbox.CommitOptions{Message: "commit before failed fork"},
	}); err == nil {
		t.Fatalf("expected Fork(CommitBeforeFork=true) to fail when cache build fails")
	}
	if _, err := env.volumes.GetBranch(ctx, parent.VolumeID, "failed-fork"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("expected no branch created when CommitBeforeFork cache build fails, got err=%v", err)
	}

	env.cache.SetFailAll(nil)

	childNoCommit, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "feat-no-commit",
		CommitBeforeFork: false,
	})
	if err != nil {
		t.Fatalf("Fork(CommitBeforeFork=false): %v", err)
	}
	childNoCommitDev, err := env.mgr.BlockDevice(childNoCommit.ID)
	if err != nil {
		t.Fatalf("BlockDevice childNoCommit: %v", err)
	}
	cFile := filepath.Join(t.TempDir(), "child.txt")
	if err := os.WriteFile(cFile, []byte("child-feature-work\n"), 0o644); err != nil {
		t.Fatalf("WriteFile child: %v", err)
	}
	mutateSandboxFS(t, childNoCommitDev, []string{
		fmt.Sprintf("write %s /child.txt", cFile),
	})
	if _, err := env.mgr.Commit(ctx, childNoCommit.ID, sandbox.CommitOptions{Message: "child feature"}); err != nil {
		t.Fatalf("Commit child: %v", err)
	}

	p2File := filepath.Join(t.TempDir(), "parent2.txt")
	if err := os.WriteFile(p2File, []byte("parent-v2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile parent2: %v", err)
	}
	mutateSandboxFS(t, parentDev, []string{
		fmt.Sprintf("write %s /parent2.txt", p2File),
	})

	childWithCommit, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "feat-with-commit",
		CommitBeforeFork: true,
		CommitOptions:    sandbox.CommitOptions{Message: "commit before fork"},
	})
	if err != nil {
		t.Fatalf("Fork(CommitBeforeFork=true): %v", err)
	}
	gotP2, err := env.volumes.ReadFile(ctx, parent.VolumeID, "feat-with-commit", "/parent2.txt")
	if err != nil || string(gotP2) != "parent-v2\n" {
		t.Fatalf("feat-with-commit missing /parent2.txt: got=%q err=%v", string(gotP2), err)
	}

	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "rollback-branch",
		CommitBeforeFork: false,
	}); err == nil {
		t.Fatalf("expected Fork to fail when child VMM start fails")
	}
	if _, err := env.volumes.GetBranch(ctx, parent.VolumeID, "rollback-branch"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("expected newly created branch to be rolled back on child Create failure, got err=%v", err)
	}

	diffs, err := env.volumes.Diff(ctx, parent.VolumeID, "main", "feat-no-commit", "/")
	if err != nil {
		t.Fatalf("volume.Diff: %v", err)
	}
	foundChildDiff := false
	for _, d := range diffs {
		if d.Path == "/child.txt" && d.Kind == layer.DiffAdded {
			foundChildDiff = true
		}
	}
	if !foundChildDiff {
		t.Fatalf("expected /child.txt added in Diff, got %+v", diffs)
	}

	if _, err := env.volumes.Merge(ctx, parent.VolumeID, "main", "feat-no-commit", volume.MergeOptions{
		Message: "merge feat-no-commit into main",
	}); err != nil {
		t.Fatalf("volume.Merge: %v", err)
	}
	mergedChild, err := env.volumes.ReadFile(ctx, parent.VolumeID, "main", "/child.txt")
	if err != nil || string(mergedChild) != "child-feature-work\n" {
		t.Fatalf("merged /child.txt mismatch: got=%q err=%v", string(mergedChild), err)
	}
	mergedParent2, err := env.volumes.ReadFile(ctx, parent.VolumeID, "main", "/parent2.txt")
	if err != nil || string(mergedParent2) != "parent-v2\n" {
		t.Fatalf("merged /parent2.txt mismatch: got=%q err=%v", string(mergedParent2), err)
	}

	_ = env.mgr.Destroy(ctx, childWithCommit.ID)
	_ = env.mgr.Destroy(ctx, childNoCommit.ID)
	_ = env.mgr.Destroy(ctx, parent.ID)
}

func TestEgressPolicyMITMSecretInjectionAndRedactedAudit(t *testing.T) {
	ctx := context.Background()
	const placeholder = "BOWL_SECRET_API_TOKEN_PLACEHOLDER"
	const realSecret = "sk-live-super-secret-value-99999"

	var gotUpstreamAuth atomic.Value
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUpstreamAuth.Store(r.Header.Get("Authorization"))
		_, _ = w.Write([]byte("upstream-mitm-ok"))
	}))
	defer upstream.Close()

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
	defer env.mgr.Destroy(ctx, sb.ID)

	if sb.Egress == nil || sb.Egress.ProxyURL == "" || len(sb.Egress.CACertPEM) == 0 {
		t.Fatalf("expected egress attachment with ProxyURL and CACertPEM, got %+v", sb.Egress)
	}

	proxyURL, err := url.Parse(sb.Egress.ProxyURL)
	if err != nil {
		t.Fatalf("parse ProxyURL: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(sb.Egress.CACertPEM) {
		t.Fatalf("failed to parse sandbox ephemeral CA PEM")
	}

	client := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:    caPool,
				MinVersion: tls.VersionTLS12,
			},
		},
	}

	reqAllowed, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("https://api.allowed.test:%d/v1/secret?token=dropme", upstreamPort), nil)
	reqAllowed.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := client.Do(reqAllowed)
	if err != nil {
		t.Fatalf("MITM allowed HTTPS request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "upstream-mitm-ok" {
		t.Fatalf("unexpected MITM response: status=%d body=%q", resp.StatusCode, string(body))
	}
	if got := gotUpstreamAuth.Load().(string); got != "Bearer "+realSecret {
		t.Fatalf("expected real secret injected upstream, got %q", got)
	}

	reqDenied, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("https://api.blocked.test:%d/v1/nope", upstreamPort), nil)
	if respDenied, err := client.Do(reqDenied); err == nil {
		_ = respDenied.Body.Close()
		t.Fatalf("expected denied domain request to fail CONNECT, got status %d", respDenied.StatusCode)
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
		t.Fatalf("expected at least 2 persisted audit events, got %d", len(events))
	}
	sawAllowed := false
	sawDenied := false
	for _, ev := range events {
		if strings.Contains(ev.Path, "dropme") || strings.Contains(ev.Reason, realSecret) || strings.Contains(ev.Path, realSecret) {
			t.Fatalf("audit event leaked query or secret: %+v", ev)
		}
		if ev.Host == "api.allowed.test" && ev.Decision == egress.ActionAllow && ev.SecretInjected {
			sawAllowed = true
		}
		if ev.Host == "api.blocked.test" && ev.Decision == egress.ActionDeny {
			sawDenied = true
		}
	}
	if !sawAllowed || !sawDenied {
		t.Fatalf("expected both allowed (MITM injected) and denied audit events, got %+v", events)
	}
}

func TestLeaseExclusivityAndMountProtection(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := context.Background()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "lease-exclusivity-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	}); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected rw sandbox conflict to return ErrMountActive, got %v", err)
	}

	if err := env.volumes.DeleteVolume(ctx, sb1.VolumeID); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected DeleteVolume blocked with ErrMountActive, got %v", err)
	}
	if _, err := env.volumes.ResetBranch(ctx, sb1.VolumeID, sb1.Branch, string(sb1.BaseCommitID), volume.ResetBranchOptions{}); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected ResetBranch blocked with ErrMountActive, got %v", err)
	}

	sbRO, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
			ReadOnly: true,
		},
	})
	if err != nil {
		t.Fatalf("expected ro sandbox alongside rw sandbox to succeed, got %v", err)
	}
	if _, err := env.mgr.Commit(ctx, sbRO.ID, sandbox.CommitOptions{Message: "ro commit"}); !errors.Is(err, sandbox.ErrReadOnly) {
		t.Fatalf("expected Commit on ro sandbox to return ErrReadOnly, got %v", err)
	}

	list, err := env.mgr.List(ctx)
	if err != nil || len(list) != 2 {
		t.Fatalf("expected 2 running sandboxes, got %d (err=%v)", len(list), err)
	}

	if err := env.mgr.Destroy(ctx, sbRO.ID); err != nil {
		t.Fatalf("Destroy sbRO: %v", err)
	}
	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	if _, err := env.volumes.GetVolume(ctx, sb1.VolumeID); err != nil {
		t.Fatalf("Destroy must NEVER delete volume: %v", err)
	}

	if _, err := env.volumes.CreateBranch(ctx, sb1.VolumeID, "temp-branch", sb1.Branch); err != nil {
		t.Fatalf("CreateBranch temp-branch: %v", err)
	}
	sbBranch, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   "temp-branch",
		},
	})
	if err != nil {
		t.Fatalf("Create sbBranch: %v", err)
	}
	if err := env.volumes.DeleteBranch(ctx, sb1.VolumeID, "temp-branch"); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected DeleteBranch blocked with ErrMountActive, got %v", err)
	}
	if err := env.mgr.Destroy(ctx, sbBranch.ID); err != nil {
		t.Fatalf("Destroy sbBranch: %v", err)
	}
	if err := env.volumes.DeleteBranch(ctx, sb1.VolumeID, "temp-branch"); err != nil {
		t.Fatalf("expected DeleteBranch allowed after Destroy, got %v", err)
	}

	if _, err := env.volumes.ResetBranch(ctx, sb1.VolumeID, sb1.Branch, string(sb1.BaseCommitID), volume.ResetBranchOptions{}); err != nil {
		t.Fatalf("expected ResetBranch allowed after Destroy, got %v", err)
	}
	if err := env.volumes.DeleteVolume(ctx, sb1.VolumeID); err != nil {
		t.Fatalf("expected DeleteVolume allowed after Destroy, got %v", err)
	}
}

func TestUncommittedDestroyDiscardsDeltaAndLeavesBranchClean(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := context.Background()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "ephemeral-destroy-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	if _, err := env.volumes.CreateBranch(ctx, sb1.VolumeID, "feat", sb1.Branch); err != nil {
		t.Fatalf("CreateBranch feat: %v", err)
	}
	if _, err := env.volumes.WriteFile(ctx, sb1.VolumeID, "feat", "/feat.txt", []byte("from-feat\n"), volume.WritePathOptions{Mode: 0o644, Message: "feat commit"}); err != nil {
		t.Fatalf("WriteFile feat: %v", err)
	}

	dev1, err := env.mgr.BlockDevice(sb1.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb1: %v", err)
	}
	fileA := filepath.Join(t.TempDir(), "a.txt")
	if err := os.WriteFile(fileA, []byte("alpha-uncommitted\n"), 0o644); err != nil {
		t.Fatalf("WriteFile a.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /a.txt", fileA),
	})

	cachePutsBefore := env.cache.PutCount()
	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	vm1, ok := env.mockVMM.VM(string(sb1.ID))
	if !ok {
		t.Fatalf("expected mock VM record for %s", sb1.ID)
	}
	if vm1.FreezeCount() != 0 {
		t.Fatalf("expected no Freeze on uncommitted RW destroy, got freezeCount=%d", vm1.FreezeCount())
	}

	commitsAfterDestroy, err := env.volumes.Log(ctx, sb1.VolumeID, sb1.Branch, volume.LogOptions{})
	if err != nil {
		t.Fatalf("Log after uncommitted destroy: %v", err)
	}
	if len(commitsAfterDestroy) != 1 {
		t.Fatalf("expected no new commit on uncommitted destroy, got %d commits", len(commitsAfterDestroy))
	}
	if gotPuts := env.cache.PutCount(); gotPuts != cachePutsBefore {
		t.Fatalf("expected zero cache builds on uncommitted destroy: before=%d after=%d", cachePutsBefore, gotPuts)
	}

	br, err := env.volumes.GetBranch(ctx, sb1.VolumeID, sb1.Branch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if br.CommitID != sb1.BaseCommitID {
		t.Fatalf("expected branch CommitID=%s after uncommitted RW destroy, got %s", sb1.BaseCommitID, br.CommitID)
	}
	env.assertNoVolumeDeltaEntries(t, sb1.VolumeID)

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create sb2: %v", err)
	}
	dev2, err := env.mgr.BlockDevice(sb2.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb2: %v", err)
	}
	parsed2, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	if _, exists := parsed2.ByPath["/a.txt"]; exists {
		t.Fatalf("restarted RW sandbox must not see discarded /a.txt")
	}
	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2: %v", err)
	}
	env.assertNoVolumeDeltaEntries(t, sb1.VolumeID)

	if _, err := env.volumes.Merge(ctx, sb1.VolumeID, sb1.Branch, "feat", volume.MergeOptions{
		Message: "merge after clean destroy",
	}); err != nil {
		t.Fatalf("volumes.Merge after uncommitted destroy: %v", err)
	}
	gotFeat, err := env.volumes.ReadFile(ctx, sb1.VolumeID, sb1.Branch, "/feat.txt")
	if err != nil || string(gotFeat) != "from-feat\n" {
		t.Fatalf("merged /feat.txt mismatch: got=%q err=%v", string(gotFeat), err)
	}
	if _, err := env.volumes.ReadFile(ctx, sb1.VolumeID, sb1.Branch, "/a.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("expected /a.txt absent on branch after uncommitted destroy, got err=%v", err)
	}
}

func TestCommitThenUncommittedDestroyKeepsCommittedOnly(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := context.Background()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "commit-then-discard-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	dev1, err := env.mgr.BlockDevice(sb1.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb1: %v", err)
	}
	payloadDir := t.TempDir()
	fileBase := filepath.Join(payloadDir, "c1.txt")
	if err := os.WriteFile(fileBase, []byte("from-commit-c1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile c1.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /c1.txt", fileBase),
	})

	c1, err := env.mgr.Commit(ctx, sb1.ID, sandbox.CommitOptions{
		Message: "commit C1",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Commit C1: %v", err)
	}

	fileC := filepath.Join(payloadDir, "c.txt")
	if err := os.WriteFile(fileC, []byte("uncommitted-c-after-c1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile c.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /c.txt", fileC),
	})

	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	br, err := env.volumes.GetBranch(ctx, sb1.VolumeID, sb1.Branch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if br.CommitID != c1.ID {
		t.Fatalf("expected branch at C1, got commit=%s", br.CommitID)
	}
	env.assertNoVolumeDeltaEntries(t, sb1.VolumeID)

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create sb2: %v", err)
	}
	if sb2.BaseCommitID != c1.ID {
		t.Fatalf("expected sb2 BaseCommitID=%s, got %s", c1.ID, sb2.BaseCommitID)
	}

	dev2, err := env.mgr.BlockDevice(sb2.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb2: %v", err)
	}
	parsed2, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	if got, err := parsed2.ReadFile(parsed2.ByPath["/c1.txt"]); err != nil || string(got) != "from-commit-c1\n" {
		t.Fatalf("sb2 missing /c1.txt: got=%q err=%v", string(got), err)
	}
	if _, exists := parsed2.ByPath["/c.txt"]; exists {
		t.Fatalf("sb2 must not see discarded uncommitted /c.txt")
	}

	fileC2 := filepath.Join(payloadDir, "c2.txt")
	if err := os.WriteFile(fileC2, []byte("from-commit-c2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile c2.txt: %v", err)
	}
	mutateSandboxFS(t, dev2, []string{
		fmt.Sprintf("write %s /c2.txt", fileC2),
	})

	c2, err := env.mgr.Commit(ctx, sb2.ID, sandbox.CommitOptions{
		Message: "commit C2",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Commit C2: %v", err)
	}
	if len(c2.ParentIDs) != 1 || c2.ParentIDs[0] != c1.ID {
		t.Fatalf("expected C2 parent=%s, got %v", c1.ID, c2.ParentIDs)
	}

	if got, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c2.ID), "/c1.txt"); err != nil || string(got) != "from-commit-c1\n" {
		t.Fatalf("C2 /c1.txt mismatch: got=%q err=%v", string(got), err)
	}
	if got, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c2.ID), "/c2.txt"); err != nil || string(got) != "from-commit-c2\n" {
		t.Fatalf("C2 /c2.txt mismatch: got=%q err=%v", string(got), err)
	}
	if _, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c2.ID), "/c.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("expected discarded /c.txt absent in C2, got err=%v", err)
	}

	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2: %v", err)
	}
	env.assertNoVolumeDeltaEntries(t, sb1.VolumeID)
}

func TestROSandboxReadsCommittedHeadAndCannotMutate(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := context.Background()

	vol, _, err := env.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name: "ro-head-vol",
		Kind: volume.VolumeKindRootfs,
		Rootfs: &volume.RootfsSource{
			ImageRef:    "bowl/base:v8",
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	headCommit, err := env.volumes.WriteFile(ctx, vol.ID, vol.DefaultBranch, "/head.txt", []byte("committed-head\n"), volume.WritePathOptions{
		Mode:    0o644,
		Message: "commit head.txt",
	})
	if err != nil {
		t.Fatalf("WriteFile head.txt: %v", err)
	}

	volDeltaDir := filepath.Join(env.blockDataDir, "branch-deltas", string(vol.ID))

	sbRO, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: vol.ID,
			Branch:   vol.DefaultBranch,
			ReadOnly: true,
		},
	})
	if err != nil {
		t.Fatalf("Create sbRO: %v", err)
	}
	if sbRO.BaseCommitID != headCommit.ID {
		t.Fatalf("expected sbRO BaseCommitID=%s, got %s", headCommit.ID, sbRO.BaseCommitID)
	}

	if _, err := os.Stat(volDeltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected RO sandbox to create no local delta dir at %s, got err=%v", volDeltaDir, err)
	}

	devRO, err := env.mgr.BlockDevice(sbRO.ID)
	if err != nil {
		t.Fatalf("BlockDevice sbRO: %v", err)
	}
	parsedRO, err := ext4blk.ReadFS(devRO)
	if err != nil {
		t.Fatalf("ReadFS sbRO: %v", err)
	}
	gotHead, err := parsedRO.ReadFile(parsedRO.ByPath["/head.txt"])
	if err != nil || string(gotHead) != "committed-head\n" {
		t.Fatalf("RO sandbox missing /head.txt: got=%q err=%v", string(gotHead), err)
	}

	if _, err := env.mgr.Commit(ctx, sbRO.ID, sandbox.CommitOptions{Message: "ro cannot commit"}); !errors.Is(err, sandbox.ErrReadOnly) {
		t.Fatalf("expected Commit on RO sandbox to return ErrReadOnly, got %v", err)
	}

	if err := env.mgr.Destroy(ctx, sbRO.ID); err != nil {
		t.Fatalf("Destroy sbRO: %v", err)
	}
	vmRO, ok := env.mockVMM.VM(string(sbRO.ID))
	if !ok {
		t.Fatalf("expected mock VM record for %s", sbRO.ID)
	}
	if vmRO.FreezeCount() != 0 {
		t.Fatalf("expected RO teardown not to call Freeze, got freezeCount=%d", vmRO.FreezeCount())
	}
	if _, err := os.Stat(volDeltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no delta dir after RO destroy at %s, got err=%v", volDeltaDir, err)
	}

	br, err := env.volumes.GetBranch(ctx, vol.ID, vol.DefaultBranch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if br.CommitID != headCommit.ID {
		t.Fatalf("expected branch CommitID=%s after RO sandbox destroy, got %s", headCommit.ID, br.CommitID)
	}
}

func TestWriteFileAutoCommitVisibleToNextRWSandbox(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := context.Background()

	vol, _, err := env.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name: "writefile-autocommit-rw-vol",
		Kind: volume.VolumeKindRootfs,
		Rootfs: &volume.RootfsSource{
			ImageRef:    "bowl/base:v8",
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	if _, err := env.volumes.WriteFile(ctx, vol.ID, vol.DefaultBranch, "/base.txt", []byte("committed-base\n"), volume.WritePathOptions{
		Mode:    0o644,
		Message: "commit base",
	}); err != nil {
		t.Fatalf("WriteFile base.txt: %v", err)
	}

	c2, err := env.volumes.WriteFile(ctx, vol.ID, vol.DefaultBranch, "/written.txt", []byte("commit-me\n"), volume.WritePathOptions{
		Mode:    0o644,
		Message: "auto commit write",
	})
	if err != nil {
		t.Fatalf("WriteFile written.txt: %v", err)
	}

	sbAfterCommit, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: vol.ID,
			Branch:   vol.DefaultBranch,
		},
	})
	if err != nil {
		t.Fatalf("Create RW sandbox after WriteFile: %v", err)
	}
	if sbAfterCommit.BaseCommitID != c2.ID {
		t.Fatalf("expected sbAfterCommit BaseCommitID=%s, got %s", c2.ID, sbAfterCommit.BaseCommitID)
	}
	devAfterCommit, err := env.mgr.BlockDevice(sbAfterCommit.ID)
	if err != nil {
		t.Fatalf("BlockDevice sbAfterCommit: %v", err)
	}
	parsedAfterCommit, err := ext4blk.ReadFS(devAfterCommit)
	if err != nil {
		t.Fatalf("ReadFS sbAfterCommit: %v", err)
	}
	if got, err := parsedAfterCommit.ReadFile(parsedAfterCommit.ByPath["/base.txt"]); err != nil || string(got) != "committed-base\n" {
		t.Fatalf("sbAfterCommit missing /base.txt: got=%q err=%v", string(got), err)
	}
	if got, err := parsedAfterCommit.ReadFile(parsedAfterCommit.ByPath["/written.txt"]); err != nil || string(got) != "commit-me\n" {
		t.Fatalf("sbAfterCommit missing /written.txt: got=%q err=%v", string(got), err)
	}
	if err := env.mgr.Destroy(ctx, sbAfterCommit.ID); err != nil {
		t.Fatalf("Destroy sbAfterCommit: %v", err)
	}
	env.assertNoVolumeDeltaEntries(t, vol.ID)
}

func TestSandboxBootstrapEnvHardeningAndDialIngress(t *testing.T) {
	ctx := context.Background()
	masterKey := bytes.Repeat([]byte{0x33}, 32)
	env := setupSandboxEnv(t, &egress.ManagerOptions{
		MasterKey: masterKey,
		Isolator:  egress.NewLoopbackIsolator(),
	})

	if env.mgr.Egress() != env.egressMgr {
		t.Fatalf("Manager.Egress() mismatch")
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "bad-port-vol",
		},
		ExposedPorts: []uint16{5200},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for ExposedPorts=[5200], got %v", err)
	}

	var capturedExecEnv []string
	env.mockVMM = vmm.NewMockDriver(vmm.MockHooks{
		OnExec: func(ctx context.Context, vm *vmm.MockVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			capturedExecEnv = append([]string(nil), req.Env...)
			return agentproto.ExecResponse{ExitCode: 0}, nil
		},
		OnDialIngress: func(ctx context.Context, vm *vmm.MockVM, port uint32) (net.Conn, error) {
			if port != agentproto.IngressPort {
				return nil, fmt.Errorf("unexpected ingress port %d", port)
			}
			clientConn, serverConn := net.Pipe()
			go func() {
				defer serverConn.Close()
				var buf [64]byte
				n, err := serverConn.Read(buf[:])
				if err != nil {
					return
				}
				if string(buf[:n]) != "OPEN 8080\n" {
					_, _ = serverConn.Write([]byte("ERR denied\n"))
					return
				}
				_, _ = serverConn.Write([]byte("OK\n"))
				payload, _ := io.ReadAll(io.LimitReader(serverConn, 5))
				_, _ = serverConn.Write(append([]byte("pong:"), payload...))
			}()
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
	defer env.mgr.Destroy(ctx, sb.ID)

	mvm, ok := env.mockVMM.VM(string(sb.ID))
	if !ok {
		t.Fatalf("expected mock VM for %s", sb.ID)
	}
	if mvm.BootstrapCount() != 1 {
		t.Fatalf("expected Bootstrap called once, got %d", mvm.BootstrapCount())
	}
	bootReq, ok := mvm.LastBootstrap()
	if !ok || len(bootReq.ExposedPorts) != 1 || bootReq.ExposedPorts[0] != 8080 {
		t.Fatalf("unexpected BootstrapRequest: %+v", bootReq)
	}
	if len(bootReq.CACertPEM) == 0 {
		t.Fatalf("expected CACertPEM passed to Bootstrap")
	}
	if mvm.Config().GuestIP != sb.Egress.GuestIP || mvm.Config().HostIP != sb.Egress.HostIP {
		t.Fatalf("expected GuestIP/HostIP passed to VMM: got (%q,%q), want (%q,%q)",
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
	envMap := make(map[string]string)
	for _, kv := range capturedExecEnv {
		if k, v, ok := strings.Cut(kv, "="); ok {
			if strings.Contains(v, "evil") {
				t.Fatalf("evil override leaked into Exec env: %q", kv)
			}
			envMap[k] = v
		}
	}
	if envMap["USER_VAR"] != "keep" {
		t.Fatalf("expected USER_VAR=keep, got %+v", envMap)
	}
	if envMap["SSL_CERT_FILE"] != "/run/bowl-egress-ca.pem" ||
		envMap["NODE_EXTRA_CA_CERTS"] != "/run/bowl-egress-ca.pem" ||
		envMap["REQUESTS_CA_BUNDLE"] != "/run/bowl-egress-ca.pem" {
		t.Fatalf("missing CA env vars: %+v", envMap)
	}

	if _, err := env.mgr.DialIngress(ctx, sb.ID, 5200); !errors.Is(err, sandbox.ErrPortNotExposed) {
		t.Fatalf("DialIngress(5200) err = %v, want ErrPortNotExposed", err)
	}
	if _, err := env.mgr.DialIngress(ctx, sb.ID, 9090); !errors.Is(err, sandbox.ErrPortNotExposed) {
		t.Fatalf("DialIngress(9090) err = %v, want ErrPortNotExposed", err)
	}

	conn, err := env.mgr.DialIngress(ctx, sb.ID, 8080)
	if err != nil {
		t.Fatalf("DialIngress(8080): %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("write ingress: %v", err)
	}
	reply, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read ingress: %v", err)
	}
	if string(reply) != "pong:hello" {
		t.Fatalf("ingress reply = %q, want pong:hello", string(reply))
	}
}

func TestIngressManagerProxyLifecycleAndFork(t *testing.T) {
	ctx := context.Background()
	env := setupSandboxEnv(t, nil)

	guestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Has-Token", strconv.FormatBool(r.Header.Get(ingress.HeaderIngressToken) != ""))
		_, _ = io.WriteString(w, "hello-from-guest:"+r.URL.Path)
	}))
	defer guestSrv.Close()

	var failNextBootstrap atomic.Bool
	mockVMM := vmm.NewMockDriver(vmm.MockHooks{
		OnBootstrap: func(ctx context.Context, vm *vmm.MockVM, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
			if failNextBootstrap.Swap(false) {
				return agentproto.BootstrapResponse{}, errors.New("simulated bootstrap failure")
			}
			return agentproto.BootstrapResponse{ExposedPorts: req.ExposedPorts}, nil
		},
		OnDialIngress: func(ctx context.Context, vm *vmm.MockVM, port uint32) (net.Conn, error) {
			if port != agentproto.IngressPort {
				return nil, fmt.Errorf("unexpected ingress port %d", port)
			}
			clientConn, serverConn := net.Pipe()
			go func() {
				defer serverConn.Close()
				var (
					line []byte
					b    [1]byte
				)
				for len(line) < 64 {
					n, err := serverConn.Read(b[:])
					if n > 0 {
						line = append(line, b[0])
						if b[0] == '\n' {
							break
						}
					}
					if err != nil {
						return
					}
				}
				if string(line) != "OPEN 8080\n" {
					_, _ = io.WriteString(serverConn, "ERR denied\n")
					return
				}
				_, _ = io.WriteString(serverConn, "OK\n")
				upstream, err := net.Dial("tcp", guestSrv.Listener.Addr().String())
				if err != nil {
					return
				}
				defer upstream.Close()
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					_, _ = io.Copy(upstream, serverConn)
					if tc, ok := upstream.(*net.TCPConn); ok {
						_ = tc.CloseWrite()
					}
				}()
				go func() {
					defer wg.Done()
					_, _ = io.Copy(serverConn, upstream)
				}()
				wg.Wait()
			}()
			return clientConn, nil
		},
	})

	routeStore := ingress.NewMemoryRouteStore()
	workDir, err := os.MkdirTemp("/tmp", "bowl-sb-ing-*")
	if err != nil {
		t.Fatalf("MkdirTemp workDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	resolver := sandbox.ImageResolverFunc(func(ctx context.Context, imageRef string) (volume.RootfsSource, error) {
		return volume.RootfsSource{
			ImageRef:    imageRef,
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		}, nil
	})

	ingMgr, err := sandbox.NewManager(sandbox.Options{
		Volumes:     env.volumes,
		Ingress:     routeStore,
		VMM:         mockVMM,
		BlockServer: env.blkDriver,
		Images:      resolver,
		WorkDir:     workDir,
		LeaseTTL:    3 * time.Second,
	})
	if err != nil {
		t.Fatalf("sandbox.NewManager: %v", err)
	}
	t.Cleanup(func() { _ = ingMgr.Close() })

	proxy, err := ingress.NewProxy(ingress.ServerOptions{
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
		t.Fatalf("Ingress without RouteStore err = %v, want ErrInvalidInput", err)
	}

	validationCases := []struct {
		name string
		opts sandbox.CreateOptions
	}{
		{
			name: "ingress without exposed ports",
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
			name: "exposed ports without ingress fail-closed",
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
			name: "short private auth secret",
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
			name: "non-dns sandbox id",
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
		if _, err := ingMgr.Create(ctx, tc.opts); !errors.Is(err, sandbox.ErrInvalidInput) {
			t.Fatalf("%s: Create err = %v, want ErrInvalidInput", tc.name, err)
		}
		if _, ok := routeStore.Lookup(string(tc.opts.ID)); ok {
			t.Fatalf("%s: unexpected route leaked for %s", tc.name, tc.opts.ID)
		}
	}

	volsAfterValidation, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after validation: %v", err)
	}
	if len(volsAfterValidation) != len(volsBefore) {
		t.Fatalf("early validation leaked volumes: before=%d after=%d", len(volsBefore), len(volsAfterValidation))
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
		t.Fatalf("expected Create to fail on Bootstrap error")
	}
	if _, ok := routeStore.Lookup("sb-boot-fail"); ok {
		t.Fatalf("bootstrap failure leaked route for sb-boot-fail")
	}
	volsAfterBootFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after bootstrap failure: %v", err)
	}
	if len(volsAfterBootFail) != len(volsBefore) {
		t.Fatalf("bootstrap failure leaked volumes: before=%d after=%d", len(volsBefore), len(volsAfterBootFail))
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
		t.Fatalf("expected route registered for %s", sb.ID)
	}
	if route.Public || route.MaxConns != 8 {
		t.Fatalf("unexpected registered route: %+v", route)
	}
	if _, exposed := route.ExposedPorts[8080]; !exposed {
		t.Fatalf("expected port 8080 exposed in route: %+v", route.ExposedPorts)
	}

	parentURL := "http://8080-" + string(sb.ID) + ".sb.example.test/hello"
	unauthRec := httptest.NewRecorder()
	proxy.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, parentURL, nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated request status = %d, want 401", unauthRec.Code)
	}

	parentToken, err := ingress.SignToken(secret, string(sb.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken parent: %v", err)
	}
	authReq := httptest.NewRequest(http.MethodGet, parentURL, nil)
	authReq.Header.Set(ingress.HeaderIngressToken, parentToken)
	authRec := httptest.NewRecorder()
	proxy.ServeHTTP(authRec, authReq)
	if authRec.Code != http.StatusOK {
		t.Fatalf("authenticated request status = %d body=%q, want 200", authRec.Code, authRec.Body.String())
	}
	if authRec.Body.String() != "hello-from-guest:/hello" {
		t.Fatalf("authenticated response body = %q, want hello-from-guest:/hello", authRec.Body.String())
	}
	if authRec.Header().Get("X-Has-Token") != "false" {
		t.Fatalf("expected ingress token stripped before guest, got X-Has-Token=%q", authRec.Header().Get("X-Has-Token"))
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
		t.Fatalf("unexpected forked child route: ok=%v route=%+v", ok, childRoute)
	}

	childToken, err := ingress.SignToken(childSecret, string(child.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken child: %v", err)
	}
	childURL := "http://8080-" + string(child.ID) + ".sb.example.test/child"
	childReq := httptest.NewRequest(http.MethodGet, childURL, nil)
	childReq.Header.Set(ingress.HeaderIngressToken, childToken)
	childRec := httptest.NewRecorder()
	proxy.ServeHTTP(childRec, childReq)
	if childRec.Code != http.StatusOK || childRec.Body.String() != "hello-from-guest:/child" {
		t.Fatalf("forked child ingress status=%d body=%q, want 200 hello-from-guest:/child", childRec.Code, childRec.Body.String())
	}

	if err := ingMgr.Destroy(ctx, child.ID); err != nil {
		t.Fatalf("Destroy child: %v", err)
	}
	if _, ok := routeStore.Lookup(string(child.ID)); ok {
		t.Fatalf("expected child route unregistered after Destroy")
	}
	afterChildDestroyReq := httptest.NewRequest(http.MethodGet, childURL, nil)
	afterChildDestroyReq.Header.Set(ingress.HeaderIngressToken, childToken)
	afterChildDestroyRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterChildDestroyRec, afterChildDestroyReq)
	if afterChildDestroyRec.Code != http.StatusNotFound {
		t.Fatalf("request after child Destroy status = %d, want 404", afterChildDestroyRec.Code)
	}

	if err := ingMgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy parent: %v", err)
	}
	if _, ok := routeStore.Lookup(string(sb.ID)); ok {
		t.Fatalf("expected parent route unregistered after Destroy")
	}
	afterDestroyReq := httptest.NewRequest(http.MethodGet, parentURL, nil)
	afterDestroyReq.Header.Set(ingress.HeaderIngressToken, parentToken)
	afterDestroyRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterDestroyRec, afterDestroyReq)
	if afterDestroyRec.Code != http.StatusNotFound {
		t.Fatalf("request after parent Destroy status = %d, want 404", afterDestroyRec.Code)
	}
}
