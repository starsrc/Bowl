package firecracker_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/firecracker"
)

func TestC8Step62_ClientPutNetworkInterfaceAndSnapshotLoadNetworkOverrides(t *testing.T) {
	dir := shortTempDir(t)
	sockPath := filepath.Join(dir, "fc.sock")
	srv := startFakeFirecrackerServer(t, sockPath, "1.17.0")

	cli, err := firecracker.NewClient(sockPath)
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	ctx := context.Background()
	err = cli.PutNetworkInterface(ctx, firecracker.NetworkInterface{
		IfaceID:     "eth0",
		HostDevName: "bwl-tap01",
		GuestMAC:    "02:b0:01:00:00:02",
		TxRateLimiter: &firecracker.RateLimiter{
			Bandwidth: &firecracker.TokenBucket{
				Size:       1048576,
				RefillTime: 100,
			},
		},
	})
	require.NoError(t, err)

	err = cli.PutSnapshotLoad(ctx, firecracker.SnapshotLoadParams{
		SnapshotPath: "/snapshot.vmstate",
		MemBackend: firecracker.MemBackend{
			BackendType: firecracker.MemBackendUffd,
			BackendPath: "/run/uffd.sock",
		},
		TrackDirtyPages: true,
		ResumeVM:        true,
		NetworkOverrides: []firecracker.NetworkOverride{
			{IfaceID: "eth0", HostDevName: "bwl-tap02"},
		},
	})
	require.NoError(t, err)

	reqs := srv.recordedRequests()
	require.Len(t, reqs, 2)
	require.Equal(t, "PUT", reqs[0].Method)
	require.Equal(t, "/network-interfaces/eth0", reqs[0].Path)
	require.Equal(t, "eth0", reqs[0].Body["iface_id"])
	require.Equal(t, "bwl-tap01", reqs[0].Body["host_dev_name"])
	require.Equal(t, "02:b0:01:00:00:02", reqs[0].Body["guest_mac"])
	require.NotNil(t, reqs[0].Body["tx_rate_limiter"])

	require.Equal(t, "PUT", reqs[1].Method)
	require.Equal(t, "/snapshot/load", reqs[1].Path)
	rawOverrides, ok := reqs[1].Body["network_overrides"].([]any)
	require.True(t, ok)
	require.Len(t, rawOverrides, 1)
	firstOverride, ok := rawOverrides[0].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "eth0", firstOverride["iface_id"])
	require.Equal(t, "bwl-tap02", firstOverride["host_dev_name"])
}

func TestC8Step62_ClientPutNetworkInterfaceValidationRejectsBadInputs(t *testing.T) {
	dir := shortTempDir(t)
	sockPath := filepath.Join(dir, "fc.sock")
	_ = startFakeFirecrackerServer(t, sockPath, "1.17.0")

	cli, err := firecracker.NewClient(sockPath)
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	ctx := context.Background()

	err = cli.PutNetworkInterface(ctx, firecracker.NetworkInterface{
		IfaceID:     "",
		HostDevName: "bwl-tap01",
	})
	require.ErrorIs(t, err, firecracker.ErrInvalidSpec)

	err = cli.PutNetworkInterface(ctx, firecracker.NetworkInterface{
		IfaceID:     "eth0",
		HostDevName: "this-tap-name-is-way-too-long",
	})
	require.ErrorIs(t, err, firecracker.ErrInvalidSpec)

	err = cli.PutNetworkInterface(ctx, firecracker.NetworkInterface{
		IfaceID:     "eth0",
		HostDevName: "bwl-tap01",
		GuestMAC:    "not-a-mac",
	})
	require.ErrorIs(t, err, firecracker.ErrInvalidSpec)

	err = cli.PutSnapshotLoad(ctx, firecracker.SnapshotLoadParams{
		SnapshotPath: "/snapshot.vmstate",
		MemBackend: firecracker.MemBackend{
			BackendType: firecracker.MemBackendUffd,
			BackendPath: "/run/uffd.sock",
		},
		NetworkOverrides: []firecracker.NetworkOverride{
			{IfaceID: "eth0", HostDevName: "bad/tap"},
		},
	})
	require.ErrorIs(t, err, firecracker.ErrInvalidSpec)
}

func TestC8Step62_JailerArgsIncludeNetNSAndRejectInvalidNetNS(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")

	spec := validVMSpec(chrootBase)
	spec.NetNSPath = "/var/run/netns/bowl-data"
	args, err := firecracker.BuildJailerArgs(spec)
	require.NoError(t, err)
	idx := -1
	sepIdx := -1
	for i, arg := range args {
		if arg == "--netns" {
			idx = i
		}
		if arg == "--" {
			sepIdx = i
		}
	}
	require.Greater(t, idx, -1)
	require.Greater(t, sepIdx, idx+1)
	require.Equal(t, "/var/run/netns/bowl-data", args[idx+1])

	badSpec := validVMSpec(chrootBase)
	badSpec.NetNSPath = "relative/netns"
	_, err = firecracker.BuildJailerArgs(badSpec)
	require.ErrorIs(t, err, firecracker.ErrInvalidSpec)

	nulSpec := validVMSpec(chrootBase)
	nulSpec.NetNSPath = "/var/run/netns/bad\x00ns"
	_, err = firecracker.BuildJailerArgs(nulSpec)
	require.ErrorIs(t, err, firecracker.ErrInvalidSpec)

	restoreSpec := firecracker.RestoreSpec{
		VMID:              "sb-restore-01",
		FirecrackerBin:    "/usr/bin/firecracker",
		JailerBin:         "/usr/bin/jailer",
		UID:               100001,
		GID:               100001,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		BaseEROFSPath:     "/var/lib/bowl/base.erofs",
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		RootFSDevicePath:  "/dev/ublkb0",
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		VCPUs:             2,
		MemSizeMiB:        512,
		VMStatePath:       filepath.Join(dir, "vmstate"),
		MemBackendType:    firecracker.MemBackendUffd,
		NetNSPath:         "/var/run/netns/bowl-data",
		NetworkOverrides: []firecracker.NetworkOverride{
			{IfaceID: "eth0", HostDevName: "bwl-r01"},
		},
	}
	restoreArgs, err := firecracker.BuildRestoreJailerArgs(restoreSpec)
	require.NoError(t, err)
	require.Contains(t, restoreArgs, "--netns")
	require.Contains(t, restoreArgs, "/var/run/netns/bowl-data")

	restoreSpec.NetNSPath = "bad-relative"
	_, err = firecracker.BuildRestoreJailerArgs(restoreSpec)
	require.ErrorIs(t, err, firecracker.ErrInvalidSpec)
}

func TestC8Step62_DriverStartConfiguresEth0BeforeInstanceStartAndPassesNetNS(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")

	spec := validVMSpec(chrootBase)
	spec.NetNSPath = "/var/run/netns/bowl-data"
	spec.NetworkInterface = &firecracker.NetworkInterface{
		IfaceID:     firecracker.DefaultNetworkIfaceID,
		HostDevName: "bwl-tap10",
		GuestMAC:    "02:b0:01:00:00:0a",
	}
	layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
	require.NoError(t, err)

	var (
		fakeSrv      *fakeFirecrackerServer
		capturedArgs []string
	)
	driver := firecracker.NewDriver(firecracker.DriverOptions{
		Probe:      passingHostProbe(),
		CgroupRoot: cgroupRoot,
		ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
			require.NoError(t, os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755))
			return nil
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, args []string) (firecracker.ProcessHandle, error) {
			capturedArgs = append([]string(nil), args...)
			fakeSrv = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
			return newFakeProcess(4242, nil), nil
		}),
		APISocketTimeout:      2 * time.Second,
		APISocketPollInterval: 5 * time.Millisecond,
		StopTimeout:           2 * time.Second,
		StopPollInterval:      5 * time.Millisecond,
	})

	vm, err := driver.Start(context.Background(), spec)
	require.NoError(t, err)
	defer func() { _ = vm.Stop(context.Background()) }()

	require.Contains(t, capturedArgs, "--netns")
	require.Contains(t, capturedArgs, "/var/run/netns/bowl-data")

	reqs := fakeSrv.recordedRequests()
	netIdx := -1
	startIdx := -1
	for i, r := range reqs {
		if r.Path == "/network-interfaces/eth0" {
			netIdx = i
		}
		if r.Path == "/actions" {
			startIdx = i
		}
	}
	require.Greater(t, netIdx, -1)
	require.Greater(t, startIdx, netIdx)
	require.Equal(t, "bwl-tap10", reqs[netIdx].Body["host_dev_name"])
	require.Equal(t, "02:b0:01:00:00:0a", reqs[netIdx].Body["guest_mac"])
}

func TestC8Step62_DriverRestoreForwardsNetworkOverridesAndNetNS(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")

	spec := firecracker.RestoreSpec{
		VMID:              "sb-restore-net",
		FirecrackerBin:    "/usr/bin/firecracker",
		JailerBin:         "/usr/bin/jailer",
		UID:               100002,
		GID:               100002,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		BaseEROFSPath:     "/var/lib/bowl/base.erofs",
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		RootFSDevicePath:  "/dev/ublkb0",
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		VCPUs:             2,
		MemSizeMiB:        512,
		VMStatePath:       filepath.Join(dir, "vmstate"),
		MemBackendType:    firecracker.MemBackendUffd,
		TrackDirtyPages:   true,
		ResumeVM:          true,
		NetNSPath:         "/var/run/netns/bowl-data",
		NetworkOverrides: []firecracker.NetworkOverride{
			{IfaceID: firecracker.DefaultNetworkIfaceID, HostDevName: "bwl-tap99"},
		},
	}
	layout, err := firecracker.ComputeRestoreChrootLayout(spec, cgroupRoot)
	require.NoError(t, err)

	var (
		fakeSrv      *fakeFirecrackerServer
		capturedArgs []string
	)
	driver := firecracker.NewDriver(firecracker.DriverOptions{
		Probe:      passingHostProbe(),
		CgroupRoot: cgroupRoot,
		RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(_ context.Context, _ firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
			require.NoError(t, os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755))
			return nil
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, args []string) (firecracker.ProcessHandle, error) {
			capturedArgs = append([]string(nil), args...)
			fakeSrv = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
			return newFakeProcess(4343, nil), nil
		}),
		APISocketTimeout:             2 * time.Second,
		APISocketPollInterval:        5 * time.Millisecond,
		RestoreAPISocketPollInterval: 2 * time.Millisecond,
		StopTimeout:                  2 * time.Second,
		StopPollInterval:             5 * time.Millisecond,
	})

	vm, err := driver.Restore(context.Background(), spec)
	require.NoError(t, err)
	defer func() { _ = vm.Stop(context.Background()) }()

	require.Contains(t, capturedArgs, "--netns")
	require.Contains(t, capturedArgs, "/var/run/netns/bowl-data")

	reqs := fakeSrv.recordedRequests()
	require.GreaterOrEqual(t, len(reqs), 2)
	loadReq := reqs[1]
	require.Equal(t, "/snapshot/load", loadReq.Path)
	rawOverrides, ok := loadReq.Body["network_overrides"].([]any)
	require.True(t, ok)
	require.Len(t, rawOverrides, 1)
	firstOverride, ok := rawOverrides[0].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "eth0", firstOverride["iface_id"])
	require.Equal(t, "bwl-tap99", firstOverride["host_dev_name"])
}
