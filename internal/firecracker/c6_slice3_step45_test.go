package firecracker_test

import (
	"context"
	"errors"
	"fmt"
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

func TestC6Step45_Client_SnapshotCreateLoadPatchDriveAndEntropyEndpoints(t *testing.T) {
	dir := shortTempDir(t)
	sockPath := filepath.Join(dir, "fc.sock")
	srv := startFakeFirecrackerServer(t, sockPath, "1.17.0")

	client, err := firecracker.NewClient(sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	ctx := context.Background()

	require.NoError(t, client.PutEntropy(ctx))
	require.NoError(t, client.PutSnapshotCreate(ctx, firecracker.SnapshotCreateParams{
		SnapshotType: firecracker.SnapshotTypeFull,
		SnapshotPath: "/snapshot.vmstate",
		MemFilePath:  "/snapshot.mem",
	}))
	require.NoError(t, client.PutSnapshotCreate(ctx, firecracker.SnapshotCreateParams{
		SnapshotType: firecracker.SnapshotTypeDiff,
		SnapshotPath: "/snapshot.vmstate",
		MemFilePath:  "/snapshot.diff.mem",
	}))
	require.NoError(t, client.PutSnapshotLoad(ctx, firecracker.SnapshotLoadParams{
		SnapshotPath: "/snapshot.vmstate",
		MemBackend: firecracker.MemBackend{
			BackendType: firecracker.MemBackendUffd,
			BackendPath: "/run/uffd.sock",
		},
		TrackDirtyPages: true,
		ResumeVM:        true,
	}))
	require.NoError(t, client.PutSnapshotLoad(ctx, firecracker.SnapshotLoadParams{
		SnapshotPath: "/snapshot.vmstate",
		MemBackend: firecracker.MemBackend{
			BackendType: firecracker.MemBackendFile,
			BackendPath: "/snapshot.mem",
		},
		TrackDirtyPages: false,
		ResumeVM:        false,
	}))
	require.NoError(t, client.PatchDrive(ctx, firecracker.DrivePatch{
		DriveID:    "rootfs",
		PathOnHost: "/rootfs.blk",
	}))

	reqs := srv.recordedRequests()
	require.Len(t, reqs, 6)

	require.Equal(t, http.MethodPut, reqs[0].Method)
	require.Equal(t, "/entropy", reqs[0].Path)
	require.Empty(t, reqs[0].Body)

	require.Equal(t, http.MethodPut, reqs[1].Method)
	require.Equal(t, "/snapshot/create", reqs[1].Path)
	require.Equal(t, "Full", reqs[1].Body["snapshot_type"])
	require.Equal(t, "/snapshot.vmstate", reqs[1].Body["snapshot_path"])
	require.Equal(t, "/snapshot.mem", reqs[1].Body["mem_file_path"])

	require.Equal(t, http.MethodPut, reqs[2].Method)
	require.Equal(t, "/snapshot/create", reqs[2].Path)
	require.Equal(t, "Diff", reqs[2].Body["snapshot_type"])
	require.Equal(t, "/snapshot.diff.mem", reqs[2].Body["mem_file_path"])

	require.Equal(t, http.MethodPut, reqs[3].Method)
	require.Equal(t, "/snapshot/load", reqs[3].Path)
	require.Equal(t, "/snapshot.vmstate", reqs[3].Body["snapshot_path"])
	require.Equal(t, true, reqs[3].Body["track_dirty_pages"])
	require.Equal(t, true, reqs[3].Body["resume_vm"])
	uffdBackend, ok := reqs[3].Body["mem_backend"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "Uffd", uffdBackend["backend_type"])
	require.Equal(t, "/run/uffd.sock", uffdBackend["backend_path"])

	require.Equal(t, http.MethodPut, reqs[4].Method)
	require.Equal(t, "/snapshot/load", reqs[4].Path)
	require.Equal(t, false, reqs[4].Body["track_dirty_pages"])
	require.Equal(t, false, reqs[4].Body["resume_vm"])
	fileBackend, ok := reqs[4].Body["mem_backend"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "File", fileBackend["backend_type"])
	require.Equal(t, "/snapshot.mem", fileBackend["backend_path"])

	require.Equal(t, http.MethodPatch, reqs[5].Method)
	require.Equal(t, "/drives/rootfs", reqs[5].Path)
	require.Equal(t, "rootfs", reqs[5].Body["drive_id"])
	require.Equal(t, "/rootfs.blk", reqs[5].Body["path_on_host"])
}

func TestC6Step45_Client_SnapshotAndDrivePatchGuardrailsFailClosedBeforeSending(t *testing.T) {
	dir := shortTempDir(t)
	sockPath := filepath.Join(dir, "fc.sock")
	srv := startFakeFirecrackerServer(t, sockPath, "1.17.0")

	client, err := firecracker.NewClient(sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	ctx := context.Background()

	require.ErrorIs(t, client.PutSnapshotCreate(ctx, firecracker.SnapshotCreateParams{
		SnapshotType: "Incremental",
		SnapshotPath: "/snapshot.vmstate",
		MemFilePath:  "/snapshot.mem",
	}), firecracker.ErrInvalidSpec)

	require.ErrorIs(t, client.PutSnapshotCreate(ctx, firecracker.SnapshotCreateParams{
		SnapshotType: firecracker.SnapshotTypeFull,
		SnapshotPath: "",
		MemFilePath:  "/snapshot.mem",
	}), firecracker.ErrInvalidSpec)

	require.ErrorIs(t, client.PutSnapshotCreate(ctx, firecracker.SnapshotCreateParams{
		SnapshotType: firecracker.SnapshotTypeFull,
		SnapshotPath: "/snapshot.vmstate",
		MemFilePath:  "/snap\x00.mem",
	}), firecracker.ErrInvalidSpec)

	require.ErrorIs(t, client.PutSnapshotCreate(ctx, firecracker.SnapshotCreateParams{
		SnapshotType: firecracker.SnapshotTypeFull,
		SnapshotPath: "/vhost-user.vmstate",
		MemFilePath:  "/snapshot.mem",
	}), firecracker.ErrForbiddenVhostUser)

	require.ErrorIs(t, client.PutSnapshotCreate(ctx, firecracker.SnapshotCreateParams{
		SnapshotType: firecracker.SnapshotTypeFull,
		SnapshotPath: "/snapshot.vmstate",
		MemFilePath:  "/snap,shared=on",
	}), firecracker.ErrForbiddenSharedMemory)

	require.ErrorIs(t, client.PutSnapshotLoad(ctx, firecracker.SnapshotLoadParams{
		SnapshotPath: "/snapshot.vmstate",
		MemBackend: firecracker.MemBackend{
			BackendType: "SharedMem",
			BackendPath: "/snapshot.mem",
		},
	}), firecracker.ErrInvalidSpec)

	require.ErrorIs(t, client.PutSnapshotLoad(ctx, firecracker.SnapshotLoadParams{
		SnapshotPath: "/snapshot.vmstate",
		MemBackend: firecracker.MemBackend{
			BackendType: firecracker.MemBackendUffd,
			BackendPath: "/run/uffd.sock",
		},
		SharedMemory: true,
	}), firecracker.ErrForbiddenSharedMemory)

	require.ErrorIs(t, client.PutSnapshotLoad(ctx, firecracker.SnapshotLoadParams{
		SnapshotPath: "/snapshot.vmstate",
		MemBackend: firecracker.MemBackend{
			BackendType: firecracker.MemBackendUffd,
			BackendPath: "/run/uffd,shared=on",
		},
	}), firecracker.ErrForbiddenSharedMemory)

	require.ErrorIs(t, client.PutSnapshotLoad(ctx, firecracker.SnapshotLoadParams{
		SnapshotPath: "/snapshot.vmstate",
		MemBackend: firecracker.MemBackend{
			BackendType: firecracker.MemBackendUffd,
			BackendPath: "/run/vhost-user.sock",
		},
	}), firecracker.ErrForbiddenVhostUser)

	require.ErrorIs(t, client.PatchDrive(ctx, firecracker.DrivePatch{
		DriveID:    "vhost-user-blk",
		PathOnHost: "/rootfs.blk",
	}), firecracker.ErrForbiddenVhostUser)

	require.ErrorIs(t, client.PatchDrive(ctx, firecracker.DrivePatch{
		DriveID:    "rootfs",
		PathOnHost: "/rootfs\x00.blk",
	}), firecracker.ErrInvalidSpec)

	require.ErrorIs(t, client.PatchDrive(ctx, firecracker.DrivePatch{
		DriveID:    "rootfs",
		PathOnHost: "/vhost_user_blk",
	}), firecracker.ErrForbiddenVhostUser)

	require.Empty(t, srv.recordedRequests())
}

func TestC6Step45_DriverStart_TrackDirtyPagesAndEntropyWiredIntoBoot(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")
	spec := validVMSpec(chrootBase)
	spec.TrackDirtyPages = true
	spec.EnableEntropy = true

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
			return newFakeProcess(9101, nil), nil
		}),
		APISocketTimeout:      2 * time.Second,
		APISocketPollInterval: 5 * time.Millisecond,
	})

	vm, err := driver.Start(context.Background(), spec)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vm.Stop(context.Background())) })

	reqs := fakeSrv.recordedRequests()
	require.Len(t, reqs, 8)
	require.Equal(t, "/machine-config", reqs[1].Path)
	require.Equal(t, true, reqs[1].Body["track_dirty_pages"])
	require.Equal(t, "/entropy", reqs[6].Path)
	require.Equal(t, http.MethodPut, reqs[6].Method)
	require.Equal(t, "/actions", reqs[7].Path)
	require.Equal(t, firecracker.ActionInstanceStart, reqs[7].Body["action_type"])
}

func TestC6Step45_VMCreateSnapshot_FullAndDiff_ONoFollowExtract0600CleanChrootAndResume(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")
	spec := validVMSpec(chrootBase)
	spec.TrackDirtyPages = true
	spec.EnableEntropy = true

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
			fakeSrv.setOnRequest(func(method, path string, body map[string]any) {
				if method == http.MethodPut && path == "/snapshot/create" {
					snapRel, _ := body["snapshot_path"].(string)
					memRel, _ := body["mem_file_path"].(string)
					snapType, _ := body["snapshot_type"].(string)
					_ = os.WriteFile(filepath.Join(layout.RootDir, snapRel), []byte("vmstate-"+snapType), 0o644)
					_ = os.WriteFile(filepath.Join(layout.RootDir, memRel), []byte("mem-"+snapType), 0o644)
				}
			})
			return newFakeProcess(9201, nil), nil
		}),
		APISocketTimeout:      2 * time.Second,
		APISocketPollInterval: 5 * time.Millisecond,
	})

	vm, err := driver.Start(context.Background(), spec)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vm.Stop(context.Background())) })

	destDir := filepath.Join(dir, "snaps")
	fullVMState := filepath.Join(destDir, "full.vmstate")
	fullMem := filepath.Join(destDir, "full.mem")

	err = vm.CreateSnapshot(context.Background(), firecracker.SnapshotSpec{
		Type:            firecracker.SnapshotTypeFull,
		DestVMStatePath: fullVMState,
		DestMemFilePath: fullMem,
		ResumeAfter:     true,
	})
	require.NoError(t, err)

	vmStateData, err := os.ReadFile(fullVMState)
	require.NoError(t, err)
	require.Equal(t, "vmstate-Full", string(vmStateData))
	memData, err := os.ReadFile(fullMem)
	require.NoError(t, err)
	require.Equal(t, "mem-Full", string(memData))

	stVMState, err := os.Stat(fullVMState)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), stVMState.Mode().Perm())
	stMem, err := os.Stat(fullMem)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), stMem.Mode().Perm())

	_, err = os.Lstat(filepath.Join(layout.RootDir, "snapshot.vmstate"))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Lstat(filepath.Join(layout.RootDir, "snapshot.mem"))
	require.ErrorIs(t, err, os.ErrNotExist)

	reqs := fakeSrv.recordedRequests()
	tail := reqs[len(reqs)-3:]
	require.Equal(t, http.MethodPatch, tail[0].Method)
	require.Equal(t, "/vm", tail[0].Path)
	require.Equal(t, firecracker.VMStatePaused, tail[0].Body["state"])
	require.Equal(t, http.MethodPut, tail[1].Method)
	require.Equal(t, "/snapshot/create", tail[1].Path)
	require.Equal(t, firecracker.SnapshotTypeFull, tail[1].Body["snapshot_type"])
	require.Equal(t, http.MethodPatch, tail[2].Method)
	require.Equal(t, "/vm", tail[2].Path)
	require.Equal(t, firecracker.VMStateResumed, tail[2].Body["state"])

	diffVMState := filepath.Join(destDir, "diff.vmstate")
	diffMem := filepath.Join(destDir, "diff.mem")
	err = vm.CreateSnapshot(context.Background(), firecracker.SnapshotSpec{
		Type:            firecracker.SnapshotTypeDiff,
		DestVMStatePath: diffVMState,
		DestMemFilePath: diffMem,
		ResumeAfter:     false,
	})
	require.NoError(t, err)

	diffData, err := os.ReadFile(diffMem)
	require.NoError(t, err)
	require.Equal(t, "mem-Diff", string(diffData))
	stDiffMem, err := os.Stat(diffMem)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), stDiffMem.Mode().Perm())

	reqsAfterDiff := fakeSrv.recordedRequests()
	diffTail := reqsAfterDiff[len(reqsAfterDiff)-2:]
	require.Equal(t, firecracker.VMStatePaused, diffTail[0].Body["state"])
	require.Equal(t, "/snapshot/create", diffTail[1].Path)
	require.Equal(t, firecracker.SnapshotTypeDiff, diffTail[1].Body["snapshot_type"])
}

func TestC6Step45_VMCreateSnapshot_RejectsSymlinkViaONoFollowCleansTempAndResumesOnError(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")
	spec := validVMSpec(chrootBase)

	secretHostFile := filepath.Join(dir, "host-secret.txt")
	require.NoError(t, os.WriteFile(secretHostFile, []byte("top-secret-host-data"), 0o600))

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
			fakeSrv.setOnRequest(func(method, path string, body map[string]any) {
				if method == http.MethodPut && path == "/snapshot/create" {
					snapRel, _ := body["snapshot_path"].(string)
					memRel, _ := body["mem_file_path"].(string)
					_ = os.Symlink(secretHostFile, filepath.Join(layout.RootDir, snapRel))
					_ = os.WriteFile(filepath.Join(layout.RootDir, memRel), []byte("mem"), 0o600)
				}
			})
			return newFakeProcess(9202, nil), nil
		}),
		APISocketTimeout:      2 * time.Second,
		APISocketPollInterval: 5 * time.Millisecond,
	})

	vm, err := driver.Start(context.Background(), spec)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vm.Stop(context.Background())) })

	destVMState := filepath.Join(dir, "out", "stolen.vmstate")
	destMem := filepath.Join(dir, "out", "stolen.mem")
	err = vm.CreateSnapshot(context.Background(), firecracker.SnapshotSpec{
		Type:            firecracker.SnapshotTypeFull,
		DestVMStatePath: destVMState,
		DestMemFilePath: destMem,
		ResumeAfter:     true,
	})
	require.ErrorIs(t, err, firecracker.ErrUnsafeSnapshotArtifact)

	_, statErr := os.Lstat(destVMState)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(destMem)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(filepath.Join(layout.RootDir, "snapshot.vmstate"))
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(filepath.Join(layout.RootDir, "snapshot.mem"))
	require.ErrorIs(t, statErr, os.ErrNotExist)

	reqs := fakeSrv.recordedRequests()
	last := reqs[len(reqs)-1]
	require.Equal(t, http.MethodPatch, last.Method)
	require.Equal(t, "/vm", last.Path)
	require.Equal(t, firecracker.VMStateResumed, last.Body["state"])

	fakeSrv.setRouteFailure(http.MethodPut, "/snapshot/create", http.StatusBadRequest, "dirty tracking disabled")
	err = vm.CreateSnapshot(context.Background(), firecracker.SnapshotSpec{
		Type:            firecracker.SnapshotTypeDiff,
		DestVMStatePath: destVMState,
		DestMemFilePath: destMem,
		ResumeAfter:     true,
	})
	var apiErr *firecracker.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)

	reqs = fakeSrv.recordedRequests()
	last = reqs[len(reqs)-1]
	require.Equal(t, http.MethodPatch, last.Method)
	require.Equal(t, "/vm", last.Path)
	require.Equal(t, firecracker.VMStateResumed, last.Body["state"])
}

func validRestoreSpec(chrootBase, vmID, vmstatePath, memPath string) firecracker.RestoreSpec {
	return firecracker.RestoreSpec{
		VMID:              vmID,
		FirecrackerBin:    "/usr/bin/firecracker",
		JailerBin:         "/usr/bin/jailer",
		UID:               100051,
		GID:               100051,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		BaseEROFSPath:     "/var/lib/bowl/base.erofs",
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		RootFSDevicePath:  "/dev/ublkb9",
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		VCPUs:             2,
		MemSizeMiB:        512,
		VMStatePath:       vmstatePath,
		MemBackendType:    firecracker.MemBackendUffd,
		MemFilePath:       memPath,
		TrackDirtyPages:   true,
		ResumeVM:          true,
	}
}

func TestC6Step45_DriverRestore_FastPathUffdAndFileWithPreflightCacheDrivePatchAndLIFOStop(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")
	vmstateFile := filepath.Join(dir, "snap.vmstate")
	memFile := filepath.Join(dir, "snap.mem")
	require.NoError(t, os.WriteFile(vmstateFile, []byte("vmstate"), 0o600))
	require.NoError(t, os.WriteFile(memFile, []byte("mem"), 0o600))

	var (
		versionCalls atomic.Int32
		isolatedPIDs sync.Map
		mu           sync.Mutex
		servers      = make(map[string]*fakeFirecrackerServer)
		procs        = make(map[string]*fakeProcess)
		nextPID      atomic.Int32
	)
	nextPID.Store(9400)

	probe := passingHostProbe()
	probe.FirecrackerVersion = func(_ context.Context, _ string) (string, error) {
		versionCalls.Add(1)
		return "Firecracker v1.17.0\nSupported API version: 1.17.0\n", nil
	}
	probe.IsolateCoreSched = func(pid int) error {
		isolatedPIDs.Store(pid, true)
		return nil
	}

	driver := firecracker.NewDriver(firecracker.DriverOptions{
		Probe:      probe,
		CgroupRoot: cgroupRoot,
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
			pid := int(nextPID.Add(1))
			rootDir := filepath.Join(chrootBase, "firecracker", vmID, "root")
			apiSock := filepath.Join(rootDir, "run", "firecracker.socket")
			cgPath := filepath.Join(cgroupRoot, "bowl", vmID)
			require.NoError(t, os.MkdirAll(cgPath, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(cgPath, "cgroup.procs"), fmt.Appendf(nil, "%d\n", pid), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(cgPath, "cgroup.kill"), []byte("0"), 0o644))

			srv := startFakeFirecrackerServer(t, apiSock, "1.17.0")
			proc := newFakeProcess(pid, func() {
				_ = os.WriteFile(filepath.Join(cgPath, "cgroup.procs"), nil, 0o644)
			})
			mu.Lock()
			servers[vmID] = srv
			procs[vmID] = proc
			mu.Unlock()
			return proc, nil
		}),
		APISocketTimeout: 2 * time.Second,
		StopTimeout:      2 * time.Second,
		StopPollInterval: 5 * time.Millisecond,
	})

	spec1 := validRestoreSpec(chrootBase, "sb-res-uffd-1", vmstateFile, memFile)
	uffdHookCalled := false
	spec1.PrepareUFFD = func(_ context.Context, l firecracker.RestoreChrootLayout) error {
		uffdHookCalled = true
		require.Equal(t, "/run/uffd.sock", l.ChrootUFFDSocketPath)
		require.Empty(t, l.HostMemFilePath)
		return os.WriteFile(l.HostUFFDSocketPath, []byte("sock"), 0o600)
	}

	vm1, err := driver.Restore(context.Background(), spec1)
	require.NoError(t, err)
	require.True(t, uffdHookCalled)
	require.Equal(t, int32(1), versionCalls.Load())
	_, wasIsolated := isolatedPIDs.Load(vm1.PID())
	require.True(t, wasIsolated)
	require.Equal(t, "sb-res-uffd-1", vm1.ID())
	require.Equal(t, firecracker.CPUTemplateT2S, vm1.ResolvedCPUTemplate())
	require.Equal(t, vm1.VsockUDSPath()+"_9001", vm1.VsockControlPortPath())

	mu.Lock()
	reqs1 := servers["sb-res-uffd-1"].recordedRequests()
	proc1 := procs["sb-res-uffd-1"]
	mu.Unlock()
	require.Len(t, reqs1, 2)
	require.Equal(t, "/version", reqs1[0].Path)
	require.Equal(t, "/snapshot/load", reqs1[1].Path)
	require.Equal(t, "/snapshot.vmstate", reqs1[1].Body["snapshot_path"])
	require.Equal(t, true, reqs1[1].Body["track_dirty_pages"])
	require.Equal(t, true, reqs1[1].Body["resume_vm"])
	mb1, ok := reqs1[1].Body["mem_backend"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, firecracker.MemBackendUffd, mb1["backend_type"])
	require.Equal(t, "/run/uffd.sock", mb1["backend_path"])

	require.NoError(t, vm1.Stop(context.Background()))
	require.Equal(t, int32(1), proc1.killCount.Load())
	_, statErr := os.Stat(vm1.Layout().ChrootDir)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Stat(vm1.Layout().HostCgroupPath)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	require.NoError(t, vm1.Stop(context.Background()))

	spec2 := validRestoreSpec(chrootBase, "sb-res-file-2", vmstateFile, memFile)
	spec2.MemBackendType = firecracker.MemBackendFile
	spec2.DrivePatches = []firecracker.DrivePatch{
		{DriveID: firecracker.DefaultRootFSDeviceID, PathOnHost: firecracker.DefaultRootFSChrootPath},
	}

	vm2, err := driver.Restore(context.Background(), spec2)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vm2.Stop(context.Background())) })
	require.Equal(t, int32(1), versionCalls.Load(), "repeated Restore with same binary and policy must reuse cached preflight")

	mu.Lock()
	reqs2 := servers["sb-res-file-2"].recordedRequests()
	mu.Unlock()
	require.Len(t, reqs2, 4)
	require.Equal(t, "/version", reqs2[0].Path)
	require.Equal(t, "/snapshot/load", reqs2[1].Path)
	require.Equal(t, false, reqs2[1].Body["resume_vm"])
	mb2, ok := reqs2[1].Body["mem_backend"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, firecracker.MemBackendFile, mb2["backend_type"])
	require.Equal(t, "/snapshot.mem", mb2["backend_path"])
	require.Equal(t, http.MethodPatch, reqs2[2].Method)
	require.Equal(t, "/drives/rootfs", reqs2[2].Path)
	require.Equal(t, http.MethodPatch, reqs2[3].Method)
	require.Equal(t, "/vm", reqs2[3].Path)
	require.Equal(t, firecracker.VMStateResumed, reqs2[3].Body["state"])

	spec3 := validRestoreSpec(chrootBase, "sb-res-none-3", vmstateFile, memFile)
	spec3.CPUTemplatePolicy = firecracker.CPUTemplateNone
	vm3, err := driver.Restore(context.Background(), spec3)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vm3.Stop(context.Background())) })
	require.Equal(t, int32(2), versionCalls.Load(), "distinct CPUTemplatePolicy must miss preflight cache")
	require.Empty(t, vm3.ResolvedCPUTemplate())

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for i := range 4 {
		wg.Go(func() {
			s := validRestoreSpec(chrootBase, fmt.Sprintf("sb-res-conc-%d", i), vmstateFile, memFile)
			v, rErr := driver.Restore(context.Background(), s)
			if rErr != nil {
				errCh <- rErr
				return
			}
			errCh <- v.Stop(context.Background())
		})
	}
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		require.NoError(t, rErr)
	}
	require.Equal(t, int32(2), versionCalls.Load())

	t.Run("Default1msRestorePollAvoidsSlowColdBootPollInterval", func(t *testing.T) {
		fastSpec := validRestoreSpec(chrootBase, "sb-res-fastpoll", vmstateFile, memFile)
		fastLayout, lErr := firecracker.ComputeRestoreChrootLayout(fastSpec, cgroupRoot)
		require.NoError(t, lErr)

		readyCh := make(chan struct{})
		srvCh := make(chan *fakeFirecrackerServer, 1)
		fastDriver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(_ context.Context, _ firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				close(readyCh)
				return newFakeProcess(9499, nil), nil
			}),
			APISocketTimeout:      2 * time.Second,
			APISocketPollInterval: 500 * time.Millisecond,
		})

		restoreErrCh := make(chan error, 1)
		var (
			fastVM  *firecracker.VM
			elapsed time.Duration
		)
		go func() {
			start := time.Now()
			v, rErr := fastDriver.Restore(context.Background(), fastSpec)
			elapsed = time.Since(start)
			fastVM = v
			restoreErrCh <- rErr
		}()

		<-readyCh
		time.Sleep(5 * time.Millisecond)
		srvCh <- startFakeFirecrackerServer(t, fastLayout.HostAPISocketPath, "1.17.0")
		<-srvCh

		require.NoError(t, <-restoreErrCh)
		t.Cleanup(func() { require.NoError(t, fastVM.Stop(context.Background())) })
		require.Less(t, elapsed, 200*time.Millisecond, "Restore must use fast 1ms API socket poll instead of cold-boot poll interval")
	})
}

func TestC6Step45_DriverRestore_GuardrailsRejectForbiddenSpecsOldRuntimeAPISchedCoreAndHookErrors(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")
	vmstateFile := filepath.Join(dir, "snap.vmstate")
	memFile := filepath.Join(dir, "snap.mem")
	require.NoError(t, os.WriteFile(vmstateFile, []byte("vmstate"), 0o600))
	require.NoError(t, os.WriteFile(memFile, []byte("mem"), 0o600))

	t.Run("RejectsDiffOnFileVhostUserAndSharedMemoryBeforeSpawn", func(t *testing.T) {
		spawned := false
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe: passingHostProbe(),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				spawned = true
				return nil, errors.New("must not spawn")
			}),
		})

		sDiffFile := validRestoreSpec(chrootBase, "sb-bad-1", vmstateFile, memFile)
		sDiffFile.MemBackendType = firecracker.MemBackendFile
		sDiffFile.IsDiffSnapshot = true
		_, err := driver.Restore(context.Background(), sDiffFile)
		require.ErrorIs(t, err, firecracker.ErrInvalidSpec)

		sShared := validRestoreSpec(chrootBase, "sb-bad-2", vmstateFile, memFile)
		sShared.SharedMemory = true
		_, err = driver.Restore(context.Background(), sShared)
		require.ErrorIs(t, err, firecracker.ErrForbiddenSharedMemory)

		sVhost := validRestoreSpec(chrootBase, "sb-bad-3", vmstateFile, memFile)
		sVhost.VhostUserDevices = []string{"vhost-user-blk"}
		_, err = driver.Restore(context.Background(), sVhost)
		require.ErrorIs(t, err, firecracker.ErrForbiddenVhostUser)

		sExtra := validRestoreSpec(chrootBase, "sb-bad-4", vmstateFile, memFile)
		sExtra.ExtraFirecrackerArgs = []string{"--mem-backend=shared=on"}
		_, err = driver.Restore(context.Background(), sExtra)
		require.ErrorIs(t, err, firecracker.ErrForbiddenSharedMemory)

		require.False(t, spawned)
	})

	t.Run("RejectsOldRuntimeAPIVersionOnRestoreAndCleansUp", func(t *testing.T) {
		spec := validRestoreSpec(chrootBase, "sb-old-api", vmstateFile, memFile)
		layout, err := firecracker.ComputeRestoreChrootLayout(spec, cgroupRoot)
		require.NoError(t, err)

		var proc *fakeProcess
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(_ context.Context, _ firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				_ = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.16.5")
				proc = newFakeProcess(9501, nil)
				return proc, nil
			}),
			APISocketTimeout: 2 * time.Second,
		})

		_, err = driver.Restore(context.Background(), spec)
		require.ErrorIs(t, err, firecracker.ErrFirecrackerVersionTooOld)
		require.Equal(t, int32(1), proc.killCount.Load())
		_, statErr := os.Stat(layout.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("RejectsSchedCoreFailureAndPrepareUFFDFailureWithFullCleanup", func(t *testing.T) {
		specSched := validRestoreSpec(chrootBase, "sb-sched-fail", vmstateFile, memFile)
		layoutSched, err := firecracker.ComputeRestoreChrootLayout(specSched, cgroupRoot)
		require.NoError(t, err)

		probe := passingHostProbe()
		probe.IsolateCoreSched = func(_ int) error {
			return errors.New("EPERM")
		}
		var proc *fakeProcess
		driver := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      probe,
			CgroupRoot: cgroupRoot,
			RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(_ context.Context, _ firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
			ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
				proc = newFakeProcess(9502, nil)
				return proc, nil
			}),
		})

		_, err = driver.Restore(context.Background(), specSched)
		require.ErrorIs(t, err, firecracker.ErrSchedCoreUnavailable)
		require.Equal(t, int32(1), proc.killCount.Load())
		_, statErr := os.Stat(layoutSched.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist)

		specHook := validRestoreSpec(chrootBase, "sb-uffd-fail", vmstateFile, memFile)
		layoutHook, err := firecracker.ComputeRestoreChrootLayout(specHook, cgroupRoot)
		require.NoError(t, err)
		uffdErr := errors.New("bind uffd uds failed")
		specHook.PrepareUFFD = func(_ context.Context, _ firecracker.RestoreChrootLayout) error {
			return uffdErr
		}
		driverOK := firecracker.NewDriver(firecracker.DriverOptions{
			Probe:      passingHostProbe(),
			CgroupRoot: cgroupRoot,
			RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(_ context.Context, _ firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
				return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
			}),
		})
		_, err = driverOK.Restore(context.Background(), specHook)
		require.ErrorIs(t, err, uffdErr)
		_, statErr = os.Stat(layoutHook.ChrootDir)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})
}
