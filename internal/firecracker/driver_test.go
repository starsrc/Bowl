package firecracker_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/firecracker"
)

type fakeProcess struct {
	pid        int
	exitCh     chan struct{}
	exitOnce   sync.Once
	killCount  atomic.Int32
	onKill     func()
	waitErr    error
	waitCalled atomic.Int32
}

func newFakeProcess(pid int, onKill func()) *fakeProcess {
	return &fakeProcess{
		pid:    pid,
		exitCh: make(chan struct{}),
		onKill: onKill,
	}
}

func (p *fakeProcess) PID() int {
	return p.pid
}

func (p *fakeProcess) Wait() error {
	p.waitCalled.Add(1)
	<-p.exitCh
	return p.waitErr
}

func (p *fakeProcess) Kill() error {
	p.killCount.Add(1)
	if p.onKill != nil {
		p.onKill()
	}
	p.exitOnce.Do(func() {
		close(p.exitCh)
	})
	return nil
}

func (p *fakeProcess) finish(err error) {
	p.waitErr = err
	p.exitOnce.Do(func() {
		close(p.exitCh)
	})
}

func validVMSpec(chrootBase string) firecracker.VMSpec {
	return firecracker.VMSpec{
		VMID:              "sb-vm-01",
		FirecrackerBin:    "/usr/bin/firecracker",
		JailerBin:         "/usr/bin/jailer",
		UID:               100001,
		GID:               100001,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		KernelPath:        "/var/lib/bowl/vmlinux",
		BootArgs:          "console=ttyS0 reboot=k panic=1 pci=off",
		BaseEROFSPath:     "/var/lib/bowl/base.erofs",
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		RootFSDevicePath:  "/dev/ublkb0",
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		VCPUs:             2,
		MemSizeMiB:        512,
		GuestCID:          3,
	}
}

func TestC4Step26_JailerArgsAndChrootVsockLayoutHelpers(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")

	spec := validVMSpec(chrootBase)
	args, err := firecracker.BuildJailerArgs(spec)
	require.NoError(t, err)
	require.Equal(t, []string{
		"--id", "sb-vm-01",
		"--exec-file", "/usr/bin/firecracker",
		"--uid", "100001",
		"--gid", "100001",
		"--chroot-base-dir", chrootBase,
		"--cgroup-version", "2",
		"--parent-cgroup", "bowl",
		"--cgroup", "cpu.max=200000 100000",
		"--cgroup", "memory.max=603979776",
		"--cgroup", "pids.max=64",
		"--",
		"--api-sock", "/run/firecracker.socket",
	}, args)

	layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
	require.NoError(t, err)
	expectedChroot := filepath.Join(chrootBase, "firecracker", "sb-vm-01")
	require.Equal(t, expectedChroot, layout.ChrootDir)
	require.Equal(t, filepath.Join(expectedChroot, "root"), layout.RootDir)
	require.Equal(t, filepath.Join(expectedChroot, "root", "run", "firecracker.socket"), layout.HostAPISocketPath)
	require.Equal(t, filepath.Join(expectedChroot, "root", "v.sock"), layout.HostVsockUDSPath)
	require.Equal(t, "/v.sock", layout.ChrootVsockUDSPath)
	require.Equal(t, "bowl/sb-vm-01", layout.RelativeCgroupPath)
	require.Equal(t, filepath.Join(cgroupRoot, "bowl", "sb-vm-01"), layout.HostCgroupPath)
	require.Equal(t, filepath.Join(expectedChroot, "root", "v.sock_9001"), firecracker.VsockGuestControlPortPath(layout.HostVsockUDSPath))
	require.Equal(t, filepath.Join(expectedChroot, "root", "v.sock_5200"), firecracker.VsockHostPortPath(layout.HostVsockUDSPath, 5200))
}

func TestC4Step24_25_26_DriverStartAndIdempotentStop_VirtioPmemDefaultAndVsockPaths(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")
	spec := validVMSpec(chrootBase)
	spec.BaseMountMode = ""

	layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
	require.NoError(t, err)

	var (
		fakeSrv            *fakeFirecrackerServer
		proc               *fakeProcess
		isolatedPID        int
		capturedBin        string
		capturedArgs       []string
		cgroupKillContents string
	)

	probe := passingHostProbe()
	probe.IsolateCoreSched = func(pid int) error {
		isolatedPID = pid
		return nil
	}

	driver := firecracker.NewDriver(firecracker.DriverOptions{
		Probe:      probe,
		CgroupRoot: cgroupRoot,
		ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
			require.NoError(t, os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755))
			require.NoError(t, os.WriteFile(l.HostKernelPath, []byte("kernel"), 0o444))
			require.NoError(t, os.WriteFile(l.HostBaseEROFSPath, []byte("erofs"), 0o444))
			require.NoError(t, os.WriteFile(l.HostRootFSPath, []byte("ublk"), 0o600))
			return nil
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, bin string, args []string) (firecracker.ProcessHandle, error) {
			capturedBin = bin
			capturedArgs = append([]string(nil), args...)
			require.NoError(t, os.MkdirAll(layout.HostCgroupPath, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(layout.HostCgroupPath, "cgroup.procs"), []byte("4242\n"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(layout.HostCgroupPath, "cgroup.kill"), []byte("0"), 0o644))

			fakeSrv = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
			proc = newFakeProcess(4242, func() {
				raw, _ := os.ReadFile(filepath.Join(layout.HostCgroupPath, "cgroup.kill"))
				cgroupKillContents = string(raw)
				_ = os.WriteFile(filepath.Join(layout.HostCgroupPath, "cgroup.procs"), nil, 0o644)
			})
			return proc, nil
		}),
		APISocketTimeout:      2 * time.Second,
		APISocketPollInterval: 5 * time.Millisecond,
		StopTimeout:           2 * time.Second,
		StopPollInterval:      5 * time.Millisecond,
	})

	vm, err := driver.Start(context.Background(), spec)
	require.NoError(t, err)
	require.Equal(t, "/usr/bin/jailer", capturedBin)
	require.Contains(t, capturedArgs, "--cgroup-version")
	require.Equal(t, 4242, isolatedPID)
	require.Equal(t, 4242, vm.PID())
	require.Equal(t, firecracker.BaseMountModeVirtioPmem, vm.BaseMountMode())
	require.Equal(t, firecracker.CPUTemplateT2S, vm.ResolvedCPUTemplate())
	require.Equal(t, layout.HostVsockUDSPath, vm.VsockUDSPath())
	require.Equal(t, layout.HostVsockUDSPath+"_9001", vm.VsockControlPortPath())

	reqs := fakeSrv.recordedRequests()
	require.Len(t, reqs, 7)
	require.Equal(t, "/version", reqs[0].Path)
	require.Equal(t, "/machine-config", reqs[1].Path)
	require.Equal(t, "T2S", reqs[1].Body["cpu_template"])
	require.Equal(t, "/boot-source", reqs[2].Path)
	require.Equal(t, "/pmem/base", reqs[3].Path)
	require.Equal(t, "/base.erofs", reqs[3].Body["path_on_host"])
	require.Equal(t, false, reqs[3].Body["root_device"])
	require.Equal(t, true, reqs[3].Body["read_only"])
	require.Equal(t, "/drives/rootfs", reqs[4].Path)
	require.Equal(t, "/rootfs.blk", reqs[4].Body["path_on_host"])
	require.Equal(t, false, reqs[4].Body["is_read_only"])
	require.Equal(t, "/vsock", reqs[5].Path)
	require.Equal(t, json.Number("3"), reqs[5].Body["guest_cid"])
	require.Equal(t, "/v.sock", reqs[5].Body["uds_path"])
	require.Equal(t, "/actions", reqs[6].Path)
	require.Equal(t, "InstanceStart", reqs[6].Body["action_type"])

	for _, r := range reqs {
		require.NotEqual(t, "/drives/base", r.Path, "RO EROFS base must never attach via /drives in virtio-pmem mode")
	}

	require.NoError(t, vm.Stop(context.Background()))
	require.Equal(t, "1", cgroupKillContents)
	require.Equal(t, int32(1), proc.killCount.Load())
	_, err = os.Stat(layout.ChrootDir)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(layout.HostCgroupPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	require.NoError(t, vm.Stop(context.Background()))
	require.Equal(t, int32(1), proc.killCount.Load())
}

func TestC4Step24_DriverStart_VirtioBlkExplicitModeAndZeroSilentFallbackOnPmemError(t *testing.T) {
	t.Run("VirtioBlkExplicitAttachesBaseDriveOnly", func(t *testing.T) {
		dir := shortTempDir(t)
		chrootBase := filepath.Join(dir, "j")
		cgroupRoot := filepath.Join(dir, "cg")
		spec := validVMSpec(chrootBase)
		spec.BaseMountMode = firecracker.BaseMountModeVirtioBlk
		spec.CPUTemplatePolicy = firecracker.CPUTemplateNone

		layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		var fakeSrv *fakeFirecrackerServer
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				fakeSrv = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
				return newFakeProcess(5001, nil), nil
			}),
			APISocketTimeout:      2 * time.Second,
			APISocketPollInterval: 5 * time.Millisecond,
		})

		vm, err := driver.Start(context.Background(), spec)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, vm.Stop(context.Background())) })

		require.Equal(t, firecracker.BaseMountModeVirtioBlk, vm.BaseMountMode())
		require.Empty(t, vm.ResolvedCPUTemplate())

		reqs := fakeSrv.recordedRequests()
		_, hasCPUTemplate := reqs[1].Body["cpu_template"]
		require.False(t, hasCPUTemplate, "cpu_template must be omitted when policy is none")
		require.Equal(t, "/drives/base", reqs[3].Path)
		require.Equal(t, "/base.erofs", reqs[3].Body["path_on_host"])
		require.Equal(t, false, reqs[3].Body["is_root_device"])
		require.Equal(t, true, reqs[3].Body["is_read_only"])

		for _, r := range reqs {
			require.NotEqual(t, "/pmem/base", r.Path)
		}
	})

	t.Run("PmemFailureFailsClosedWithoutFallbackToVirtioBlkAndCleansUp", func(t *testing.T) {
		dir := shortTempDir(t)
		chrootBase := filepath.Join(dir, "j")
		cgroupRoot := filepath.Join(dir, "cg")
		spec := validVMSpec(chrootBase)
		spec.BaseMountMode = firecracker.BaseMountModeVirtioPmem

		layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		var (
			fakeSrv *fakeFirecrackerServer
			proc    *fakeProcess
		)
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
				require.NoError(t, os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755))
				return os.WriteFile(l.HostBaseEROFSPath, []byte("erofs"), 0o444)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				require.NoError(t, os.MkdirAll(layout.HostCgroupPath, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(layout.HostCgroupPath, "cgroup.procs"), []byte("5002\n"), 0o644))
				require.NoError(t, os.WriteFile(filepath.Join(layout.HostCgroupPath, "cgroup.kill"), []byte("0"), 0o644))

				fakeSrv = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
				fakeSrv.setRouteFailure(http.MethodPut, "/pmem/base", http.StatusBadRequest, "pmem unsupported on host")
				proc = newFakeProcess(5002, func() {
					_ = os.WriteFile(filepath.Join(layout.HostCgroupPath, "cgroup.procs"), nil, 0o644)
				})
				return proc, nil
			}),
			APISocketTimeout:      2 * time.Second,
			APISocketPollInterval: 5 * time.Millisecond,
			StopTimeout:           2 * time.Second,
			StopPollInterval:      5 * time.Millisecond,
		})

		_, err = driver.Start(context.Background(), spec)
		var apiErr *firecracker.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, "/pmem/base", apiErr.Path)

		for _, r := range fakeSrv.recordedRequests() {
			require.NotEqual(t, "/drives/base", r.Path, "must never silently fallback to virtio-blk on pmem failure")
		}
		require.Equal(t, int32(1), proc.killCount.Load(), "partial-boot failure must kill VM process")
		_, statErr := os.Stat(layout.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist, "partial-boot failure must remove chroot dir")
		_, statErr = os.Stat(layout.HostCgroupPath)
		require.ErrorIs(t, statErr, os.ErrNotExist, "partial-boot failure must remove cgroup dir")
	})

	t.Run("VirtioBlkFailureFailsClosedWithoutFallbackToPmemAndCleansUp", func(t *testing.T) {
		dir := shortTempDir(t)
		chrootBase := filepath.Join(dir, "j")
		cgroupRoot := filepath.Join(dir, "cg")
		spec := validVMSpec(chrootBase)
		spec.BaseMountMode = firecracker.BaseMountModeVirtioBlk

		layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		var (
			fakeSrv *fakeFirecrackerServer
			proc    *fakeProcess
		)
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				fakeSrv = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
				fakeSrv.setRouteFailure(http.MethodPut, "/drives/base", http.StatusBadRequest, "base drive rejected")
				proc = newFakeProcess(5003, nil)
				return proc, nil
			}),
			APISocketTimeout:      2 * time.Second,
			APISocketPollInterval: 5 * time.Millisecond,
		})

		_, err = driver.Start(context.Background(), spec)
		var apiErr *firecracker.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, "/drives/base", apiErr.Path)

		for _, r := range fakeSrv.recordedRequests() {
			require.NotEqual(t, "/pmem/base", r.Path, "must never silently fallback to virtio-pmem on virtio-blk failure")
		}
		require.Equal(t, int32(1), proc.killCount.Load())
		_, statErr := os.Stat(layout.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})
}

func TestC4Step26_DriverStart_HardGuardrailsAndPartialBootFailureCleanup(t *testing.T) {
	t.Run("RejectsVhostUserAndSharedMemoryAndSecretBootArgsBeforeSpawn", func(t *testing.T) {
		dir := shortTempDir(t)
		spawned := false
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe: passingHostProbe(),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				spawned = true
				return nil, errors.New("should not spawn")
			}),
		})

		specVhost := validVMSpec(filepath.Join(dir, "j1"))
		specVhost.VhostUserDevices = []string{"vhost-user-blk"}
		_, err := driver.Start(context.Background(), specVhost)
		require.ErrorIs(t, err, firecracker.ErrForbiddenVhostUser)

		specShared := validVMSpec(filepath.Join(dir, "j2"))
		specShared.SharedMemory = true
		_, err = driver.Start(context.Background(), specShared)
		require.ErrorIs(t, err, firecracker.ErrForbiddenSharedMemory)

		specExtraShared := validVMSpec(filepath.Join(dir, "j3"))
		specExtraShared.ExtraFirecrackerArgs = []string{"--mem-backend", "shared=on"}
		_, err = driver.Start(context.Background(), specExtraShared)
		require.ErrorIs(t, err, firecracker.ErrForbiddenSharedMemory)

		specSecret := validVMSpec(filepath.Join(dir, "j4"))
		specSecret.BootArgs = "console=ttyS0 grant_v2=sensitive-token"
		_, err = driver.Start(context.Background(), specSecret)
		require.ErrorIs(t, err, firecracker.ErrForbiddenBootArgs)

		require.False(t, spawned)
	})

	t.Run("CleansUpWhenSchedCoreIsolationFailsAfterSpawn", func(t *testing.T) {
		dir := shortTempDir(t)
		chrootBase := filepath.Join(dir, "j")
		cgroupRoot := filepath.Join(dir, "cg")
		spec := validVMSpec(chrootBase)
		layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		probe := passingHostProbe()
		probe.IsolateCoreSched = func(_ int) error {
			return errors.New("prctl PR_SCHED_CORE CREATE EPERM")
		}

		var proc *fakeProcess
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      probe,
			CgroupRoot: cgroupRoot,
			ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				proc = newFakeProcess(6001, nil)
				return proc, nil
			}),
		})

		_, err = driver.Start(context.Background(), spec)
		require.ErrorIs(t, err, firecracker.ErrSchedCoreUnavailable)
		require.Equal(t, int32(1), proc.killCount.Load())
		_, statErr := os.Stat(layout.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("CleansUpWhenProcessExitsBeforeSocketReady", func(t *testing.T) {
		dir := shortTempDir(t)
		chrootBase := filepath.Join(dir, "j")
		cgroupRoot := filepath.Join(dir, "cg")
		spec := validVMSpec(chrootBase)
		layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				p := newFakeProcess(6002, nil)
				p.finish(errors.New("exit status 1"))
				return p, nil
			}),
			APISocketTimeout:      2 * time.Second,
			APISocketPollInterval: 5 * time.Millisecond,
		})

		_, err = driver.Start(context.Background(), spec)
		require.ErrorIs(t, err, firecracker.ErrVMExitedEarly)
		_, statErr := os.Stat(layout.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("CleansUpWhenRuntimeAPIVersionBelowMinimum", func(t *testing.T) {
		dir := shortTempDir(t)
		chrootBase := filepath.Join(dir, "j")
		cgroupRoot := filepath.Join(dir, "cg")
		spec := validVMSpec(chrootBase)
		layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		var proc *fakeProcess
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				_ = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.16.0")
				proc = newFakeProcess(6003, nil)
				return proc, nil
			}),
			APISocketTimeout:      2 * time.Second,
			APISocketPollInterval: 5 * time.Millisecond,
		})

		_, err = driver.Start(context.Background(), spec)
		require.ErrorIs(t, err, firecracker.ErrFirecrackerVersionTooOld)
		require.Equal(t, int32(1), proc.killCount.Load())
		_, statErr := os.Stat(layout.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})
}

func TestC4Step25_DriverStart_AutoSelectsT2AOnAMDAndV1N1OnARM64AndRejectsIncompatibleOverride(t *testing.T) {
	cases := []struct {
		name         string
		hostCPU      firecracker.HostCPUInfo
		policy       string
		wantTemplate string
		wantErr      error
	}{
		{
			name:         "AutoAMD64_AMD_T2A",
			hostCPU:      firecracker.HostCPUInfo{Arch: "amd64", Vendor: "AuthenticAMD"},
			policy:       firecracker.CPUTemplateAuto,
			wantTemplate: firecracker.CPUTemplateT2A,
		},
		{
			name:         "AutoARM64_V1N1",
			hostCPU:      firecracker.HostCPUInfo{Arch: "arm64"},
			policy:       firecracker.CPUTemplateAuto,
			wantTemplate: firecracker.CPUTemplateV1N1,
		},
		{
			name:    "ExplicitV1N1OnAMD64Rejected",
			hostCPU: firecracker.HostCPUInfo{Arch: "amd64", Vendor: "GenuineIntel"},
			policy:  firecracker.CPUTemplateV1N1,
			wantErr: firecracker.ErrIncompatibleCPUTemplate,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := shortTempDir(t)
			chrootBase := filepath.Join(dir, "j")
			cgroupRoot := filepath.Join(dir, "cg")
			spec := validVMSpec(chrootBase)
			spec.CPUTemplatePolicy = tc.policy

			layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
			require.NoError(t, err)

			probe := passingHostProbe()
			probe.DetectHostCPU = func() (firecracker.HostCPUInfo, error) {
				return tc.hostCPU, nil
			}

			var fakeSrv *fakeFirecrackerServer
			driver := firecracker.NewDriver(firecracker.DriverOptions{
				Probe:      probe,
				CgroupRoot: cgroupRoot,
				ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
					return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
				}),
				ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
					fakeSrv = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
					return newFakeProcess(7001, nil), nil
				}),
				APISocketTimeout:      2 * time.Second,
				APISocketPollInterval: 5 * time.Millisecond,
			})

			vm, err := driver.Start(context.Background(), spec)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, fakeSrv)
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, vm.Stop(context.Background())) })

			require.Equal(t, tc.wantTemplate, vm.ResolvedCPUTemplate())
			reqs := fakeSrv.recordedRequests()
			require.Equal(t, tc.wantTemplate, reqs[1].Body["cpu_template"])
		})
	}
}

func TestC4Step26_DriverCleanup_CgroupProcsFallbackGracefulShutdownConcurrentStopAndSubprocessTimeout(t *testing.T) {
	t.Run("CgroupProcsFallbackAndGracefulShutdownAndConcurrentStop", func(t *testing.T) {
		dir := shortTempDir(t)
		chrootBase := filepath.Join(dir, "j")
		cgroupRoot := filepath.Join(dir, "cg")
		spec := validVMSpec(chrootBase)
		layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		var (
			fakeSrv    *fakeFirecrackerServer
			proc       *fakeProcess
			killedPIDs []int
			killMu     sync.Mutex
		)

		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			KillPID: func(pid int) error {
				killMu.Lock()
				killedPIDs = append(killedPIDs, pid)
				killMu.Unlock()
				_ = os.WriteFile(filepath.Join(layout.HostCgroupPath, "cgroup.procs"), nil, 0o644)
				return nil
			},
			ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				require.NoError(t, os.MkdirAll(layout.HostCgroupPath, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(layout.HostCgroupPath, "cgroup.procs"), []byte("8001\n8002\n"), 0o644))
				fakeSrv = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
				proc = newFakeProcess(8001, nil)
				return proc, nil
			}),
			APISocketTimeout:      2 * time.Second,
			APISocketPollInterval: 5 * time.Millisecond,
			StopTimeout:           2 * time.Second,
			StopPollInterval:      5 * time.Millisecond,
		})

		vm, err := driver.Start(context.Background(), spec)
		require.NoError(t, err)

		go func() {
			time.Sleep(15 * time.Millisecond)
			proc.finish(nil)
		}()
		require.NoError(t, vm.GracefulShutdown(context.Background()))

		reqs := fakeSrv.recordedRequests()
		lastReq := reqs[len(reqs)-1]
		require.Equal(t, "/actions", lastReq.Path)
		require.Equal(t, firecracker.ActionSendCtrlAltDel, lastReq.Body["action_type"])

		killMu.Lock()
		require.Equal(t, []int{8001, 8002}, killedPIDs)
		killMu.Unlock()

		stopErrs := make(chan error, 4)
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				stopErrs <- vm.Stop(context.Background())
			})
		}
		wg.Wait()
		close(stopErrs)
		for stopErr := range stopErrs {
			require.NoError(t, stopErr)
		}
	})

	t.Run("RealSubprocessTimeoutKillsAndReapsWithoutLeaking", func(t *testing.T) {
		dir := shortTempDir(t)
		chrootBase := filepath.Join(dir, "j")
		cgroupRoot := filepath.Join(dir, "cg")

		fakeJailer := filepath.Join(dir, "fake-jailer.sh")
		require.NoError(t, os.WriteFile(fakeJailer, []byte("#!/bin/sh\nsleep 30\n"), 0o755))

		spec := validVMSpec(chrootBase)
		spec.JailerBin = fakeJailer
		layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			APISocketTimeout:      80 * time.Millisecond,
			APISocketPollInterval: 10 * time.Millisecond,
			StopTimeout:           2 * time.Second,
			StopPollInterval:      10 * time.Millisecond,
		})

		_, err = driver.Start(context.Background(), spec)
		require.ErrorIs(t, err, firecracker.ErrAPISocketTimeout)
		_, statErr := os.Stat(layout.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})
}
