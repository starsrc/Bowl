package vmm

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func TestFirecrackerDriverJailerLifecycle(t *testing.T) {
	baseDir := shortTempDir(t)
	chrootBase := filepath.Join(baseDir, "j")
	workDir := filepath.Join(baseDir, "w")
	tracePath := filepath.Join(baseDir, "trace.json")
	argsPath := filepath.Join(baseDir, "jargs.json")
	kernelPath := filepath.Join(baseDir, "vmlinux")
	if err := os.WriteFile(kernelPath, []byte("fake-kernel-image"), 0o644); err != nil {
		t.Fatalf("os.WriteFile(%q) err = %v", kernelPath, err)
	}

	fakeFCBin := filepath.Join(baseDir, "firecracker")
	jailerScript := writeFakeBinaryScript(t, baseDir, "jailer", map[string]string{
		"BOWL_FAKE_JAILER":      "1",
		"BOWL_FAKE_FC_TRACE":    tracePath,
		"BOWL_FAKE_JAILER_ARGS": argsPath,
	})

	rxLimit := &RateLimiterConfig{
		Bandwidth: &TokenBucket{Size: 10 << 20, RefillTimeMs: 1000},
		Ops:       &TokenBucket{Size: 1000, RefillTimeMs: 1000},
	}
	txLimit := &RateLimiterConfig{
		Bandwidth: &TokenBucket{Size: 5 << 20, RefillTimeMs: 1000},
	}

	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:        fakeFCBin,
		JailerPath:        jailerScript,
		ChrootBaseDir:     chrootBase,
		UID:               1001,
		GID:               1002,
		CgroupVersion:     "2",
		CgroupCPUQuota:    "100000 100000",
		CgroupMemoryMax:   "536870912",
		CgroupPidsMax:     64,
		RequireJailer:     true,
		DefaultNetRxRate:  rxLimit,
		DefaultNetTxRate:  txLimit,
		SocketWaitTimeout: 10 * time.Second,
		ShutdownTimeout:   2 * time.Second,
		APITimeout:        3 * time.Second,
	})

	paths := drv.SandboxRuntimePaths("sbj")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	vm, err := drv.Start(ctx, StartConfig{
		SandboxID:         "sbj",
		WorkDir:           workDir,
		VCPUCount:         1,
		MemSizeMiB:        256,
		KernelImagePath:   kernelPath,
		RootfsVhostSocket: paths.HostRootfsSock,
		TapDeviceName:     "btap0",
		GuestMAC:          "02:42:0a:00:00:01",
		GuestIP:           "10.200.0.2",
		HostIP:            "10.200.0.1",
		VsockCID:          3,
		AgentPort:         agentproto.DefaultPort,
	})
	if err != nil {
		t.Fatalf("Start() jailed VM err = %v", err)
	}
	t.Cleanup(func() { _ = vm.Stop(context.Background()) })

	fiWork, err := os.Stat(workDir)
	if err != nil {
		t.Fatalf("os.Stat(%q) err = %v", workDir, err)
	}
	if fiWork.Mode().Perm() != 0o700 {
		t.Errorf("workDir perm = %04o, want 0700", fiWork.Mode().Perm())
	}

	logPath := filepath.Join(workDir, "firecracker.log")
	fiLog, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("os.Stat(%q) err = %v", logPath, err)
	}
	if fiLog.Mode().Perm() != 0o600 {
		t.Errorf("firecracker.log perm = %04o, want 0600", fiLog.Mode().Perm())
	}

	if _, err := os.Stat(filepath.Join(paths.ChrootDir, "vmlinux")); err != nil {
		t.Errorf("os.Stat(staged vmlinux) err = %v, want nil", err)
	}

	rawArgs, err := os.ReadFile(argsPath)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) err = %v", argsPath, err)
	}
	var jArgs []string
	if err := json.Unmarshal(rawArgs, &jArgs); err != nil {
		t.Fatalf("json.Unmarshal(jailer args) err = %v", err)
	}
	wantArgs := []string{
		"--id", "sbj",
		"--exec-file", fakeFCBin,
		"--uid", "1001",
		"--gid", "1002",
		"--chroot-base-dir", chrootBase,
		"--cgroup-version", "2",
		"--cgroup", "cpu.max=100000 100000",
		"--cgroup", "memory.max=536870912",
		"--cgroup", "pids.max=64",
	}
	if !slices.Equal(jArgs, wantArgs) {
		t.Errorf("jailer argv = %q, want %q", jArgs, wantArgs)
	}

	calls := readAPITrace(t, tracePath)
	byPath := make(map[string]json.RawMessage, len(calls))
	for _, c := range calls {
		byPath[c.Path] = c.Body
	}

	var boot testFCBootSource
	if err := json.Unmarshal(byPath["/boot-source"], &boot); err != nil {
		t.Fatalf("json.Unmarshal(/boot-source) err = %v", err)
	}
	if boot.KernelImagePath != "/vmlinux" {
		t.Errorf("boot.KernelImagePath = %q, want %q", boot.KernelImagePath, "/vmlinux")
	}
	const wantIPArg = "ip=10.200.0.2::10.200.0.1:255.255.255.252::eth0:off"
	if !strings.Contains(boot.BootArgs, wantIPArg) {
		t.Errorf("boot.BootArgs = %q, want substring %q", boot.BootArgs, wantIPArg)
	}

	var drvCfg testFCDrive
	if err := json.Unmarshal(byPath["/drives/rootfs"], &drvCfg); err != nil {
		t.Fatalf("json.Unmarshal(/drives/rootfs) err = %v", err)
	}
	if drvCfg.Socket != "/blk.sock" {
		t.Errorf("drive.Socket = %q, want %q", drvCfg.Socket, "/blk.sock")
	}

	var nic testFCNetworkInterface
	if err := json.Unmarshal(byPath["/network-interfaces/eth0"], &nic); err != nil {
		t.Fatalf("json.Unmarshal(/network-interfaces/eth0) err = %v", err)
	}
	if nic.RxRateLimiter == nil || nic.RxRateLimiter.Bandwidth == nil || nic.RxRateLimiter.Bandwidth.Size != 10<<20 {
		t.Errorf("nic.RxRateLimiter = %+v, want Bandwidth.Size=%d", nic.RxRateLimiter, 10<<20)
	}
	if nic.TxRateLimiter == nil || nic.TxRateLimiter.Bandwidth == nil || nic.TxRateLimiter.Bandwidth.Size != 5<<20 {
		t.Errorf("nic.TxRateLimiter = %+v, want Bandwidth.Size=%d", nic.TxRateLimiter, 5<<20)
	}

	var vs testFCVsock
	if err := json.Unmarshal(byPath["/vsock"], &vs); err != nil {
		t.Fatalf("json.Unmarshal(/vsock) err = %v", err)
	}
	if vs.UDSPath != "/vsock.sock" {
		t.Errorf("vsock.UDSPath = %q, want %q", vs.UDSPath, "/vsock.sock")
	}

	cli := newTestAgentClient(t, vm)
	h, err := cli.WaitReady(ctx, 10*time.Millisecond)
	if err != nil {
		t.Errorf("WaitReady() jailed VM err = %v", err)
	} else if !h.Ready {
		t.Errorf("WaitReady().Ready = false, want true")
	}

	if err := vm.Stop(ctx); err != nil {
		t.Fatalf("Stop() jailed VM err = %v", err)
	}
	if _, err := os.Stat(filepath.Dir(paths.ChrootDir)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("os.Stat(chrootInstanceDir) after Stop err = %v, want %v", err, os.ErrNotExist)
	}
}

func TestSandboxRuntimePaths(t *testing.T) {
	t.Run("direct", func(t *testing.T) {
		drv := NewFirecrackerDriver(FirecrackerOptions{BinaryPath: "/usr/bin/firecracker"})
		got := drv.SandboxRuntimePaths("sb-1")
		if got != (RuntimePaths{UseJailer: false}) {
			t.Errorf("SandboxRuntimePaths(direct) = %+v, want zero RuntimePaths", got)
		}
	})

	t.Run("jailed", func(t *testing.T) {
		baseDir := t.TempDir()
		drv := NewFirecrackerDriver(FirecrackerOptions{
			BinaryPath:    "/usr/bin/firecracker",
			JailerPath:    "/usr/bin/jailer",
			ChrootBaseDir: baseDir,
			UID:           1001,
			GID:           1002,
		})
		got := drv.SandboxRuntimePaths("sb-perm")
		wantChroot := filepath.Join(baseDir, "firecracker", "sb-perm", "root")
		want := RuntimePaths{
			UseJailer:       true,
			GID:             1002,
			ChrootDir:       wantChroot,
			HostRootfsSock:  filepath.Join(wantChroot, "blk.sock"),
			HostVsockPath:   filepath.Join(wantChroot, "vsock.sock"),
			GuestVsockPath:  "/vsock.sock",
			HostAPISockPath: filepath.Join(wantChroot, "run", "firecracker.socket"),
		}
		if got != want {
			t.Errorf("SandboxRuntimePaths(jailed) = %+v, want %+v", got, want)
		}
	})
}

func TestStageReadOnlyFile(t *testing.T) {
	t.Run("private_0600_copied", func(t *testing.T) {
		dir := t.TempDir()
		src := filepath.Join(dir, "vmlinux-0600")
		dst := filepath.Join(dir, "staged-priv")
		if err := os.WriteFile(src, []byte("kernel-priv"), 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q) err = %v", src, err)
		}
		if err := stageReadOnlyFile(src, dst); err != nil {
			t.Fatalf("stageReadOnlyFile(0600) err = %v", err)
		}
		fiDst, err := os.Stat(dst)
		if err != nil {
			t.Fatalf("os.Stat(%q) err = %v", dst, err)
		}
		if fiDst.Mode().Perm()&0o004 == 0 {
			t.Errorf("staged perm = %04o, want world-readable", fiDst.Mode().Perm())
		}
		fiSrc, err := os.Stat(src)
		if err != nil {
			t.Fatalf("os.Stat(%q) err = %v", src, err)
		}
		if os.SameFile(fiSrc, fiDst) {
			t.Errorf("os.SameFile(src, dst) = true, want false (copied, not hardlinked)")
		}
		if fiSrc.Mode().Perm() != 0o600 {
			t.Errorf("source perm = %04o, want 0600", fiSrc.Mode().Perm())
		}
	})

	t.Run("world_readable_0644_hardlinked", func(t *testing.T) {
		dir := t.TempDir()
		src := filepath.Join(dir, "vmlinux-0644")
		dst := filepath.Join(dir, "staged-pub")
		if err := os.WriteFile(src, []byte("kernel-pub"), 0o644); err != nil {
			t.Fatalf("os.WriteFile(%q) err = %v", src, err)
		}
		if err := stageReadOnlyFile(src, dst); err != nil {
			t.Fatalf("stageReadOnlyFile(0644) err = %v", err)
		}
		fiDst, err := os.Stat(dst)
		if err != nil {
			t.Fatalf("os.Stat(%q) err = %v", dst, err)
		}
		fiSrc, err := os.Stat(src)
		if err != nil {
			t.Fatalf("os.Stat(%q) err = %v", src, err)
		}
		if !os.SameFile(fiSrc, fiDst) {
			t.Errorf("os.SameFile(src, dst) = false, want true (hardlinked)")
		}
	})
}

func TestPrepareJailerPermissions(t *testing.T) {
	type chownCall struct {
		path string
		uid  int
		gid  int
	}

	setup := func(t *testing.T) (chrootDir, runDir, sockFile string) {
		t.Helper()
		chrootDir = filepath.Join(t.TempDir(), "root")
		runDir = filepath.Join(chrootDir, "run")
		if err := os.MkdirAll(runDir, 0o750); err != nil {
			t.Fatalf("os.MkdirAll(%q) err = %v", runDir, err)
		}
		sockFile = filepath.Join(chrootDir, "blk.sock")
		if err := os.WriteFile(sockFile, nil, 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q) err = %v", sockFile, err)
		}
		return chrootDir, runDir, sockFile
	}

	t.Run("non_root", func(t *testing.T) {
		chrootDir, runDir, sockFile := setup(t)
		var calls []chownCall
		err := prepareJailerPermissions(jailerPermConfig{
			chrootDir:  chrootDir,
			runDir:     runDir,
			rootfsSock: sockFile,
			uid:        1001,
			gid:        1002,
			isRoot:     false,
			chownFn: func(path string, uid, gid int) error {
				calls = append(calls, chownCall{path: path, uid: uid, gid: gid})
				return nil
			},
		})
		if err != nil {
			t.Fatalf("prepareJailerPermissions(non-root) err = %v", err)
		}
		if len(calls) != 0 {
			t.Errorf("chown calls = %+v, want empty", calls)
		}
		fiSock, err := os.Stat(sockFile)
		if err != nil {
			t.Fatalf("os.Stat(%q) err = %v", sockFile, err)
		}
		if fiSock.Mode().Perm() != 0o660 {
			t.Errorf("blk.sock perm = %04o, want 0660", fiSock.Mode().Perm())
		}
	})

	t.Run("root", func(t *testing.T) {
		chrootDir, runDir, sockFile := setup(t)
		var calls []chownCall
		err := prepareJailerPermissions(jailerPermConfig{
			chrootDir:  chrootDir,
			runDir:     runDir,
			rootfsSock: sockFile,
			uid:        1001,
			gid:        1002,
			isRoot:     true,
			chownFn: func(path string, uid, gid int) error {
				calls = append(calls, chownCall{path: path, uid: uid, gid: gid})
				return nil
			},
		})
		if err != nil {
			t.Fatalf("prepareJailerPermissions(root) err = %v", err)
		}
		wantCalls := []chownCall{
			{path: chrootDir, uid: -1, gid: 1002},
			{path: runDir, uid: 1001, gid: 1002},
			{path: sockFile, uid: -1, gid: 1002},
		}
		if !slices.Equal(calls, wantCalls) {
			t.Errorf("chown calls = %+v, want %+v", calls, wantCalls)
		}
	})
}

func TestResolveChrootSocketPath(t *testing.T) {
	chrootDir := filepath.Join(t.TempDir(), "root")

	tests := []struct {
		name     string
		sockPath string
		want     string
		wantErr  error
	}{
		{
			name:     "jailed_sentinel",
			sockPath: "/blk.sock",
			want:     "/blk.sock",
		},
		{
			name:     "inside_chroot",
			sockPath: filepath.Join(chrootDir, "blk.sock"),
			want:     "/blk.sock",
		},
		{
			name:     "double_dot_filename_inside_chroot",
			sockPath: filepath.Join(chrootDir, "..sock"),
			want:     "/..sock",
		},
		{
			name:     "outside_chroot",
			sockPath: filepath.Join(filepath.Dir(chrootDir), "blk.sock"),
			wantErr:  ErrInvalidConfig,
		},
		{
			name:     "chroot_dir_itself",
			sockPath: chrootDir,
			wantErr:  ErrInvalidConfig,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveChrootSocketPath(chrootDir, tc.sockPath)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("resolveChrootSocketPath(%q, %q) err = %v, want %v", chrootDir, tc.sockPath, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveChrootSocketPath(%q, %q) err = %v", chrootDir, tc.sockPath, err)
			}
			if got != tc.want {
				t.Errorf("resolveChrootSocketPath(%q, %q) = %q, want %q", chrootDir, tc.sockPath, got, tc.want)
			}
		})
	}
}
