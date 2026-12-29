package vmm

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func TestFirecrackerDriverLifecycle(t *testing.T) {
	baseDir := shortTempDir(t)
	workDir := filepath.Join(baseDir, "sb-1")
	tracePath := filepath.Join(baseDir, "trace.json")
	binPath := writeFakeBinaryScript(t, baseDir, "fake-firecracker.sh", map[string]string{
		"BOWL_FAKE_FIRECRACKER":  "1",
		"BOWL_FAKE_FC_TRACE":     tracePath,
		"BOWL_FAKE_FC_FAIL_PATH": "",
	})

	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:        binPath,
		SocketWaitTimeout: 10 * time.Second,
		ShutdownTimeout:   2 * time.Second,
		APITimeout:        3 * time.Second,
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cfg := StartConfig{
		SandboxID:         "sb-1",
		WorkDir:           workDir,
		VCPUCount:         2,
		MemSizeMiB:        512,
		KernelImagePath:   "/boot/vmlinux",
		KernelBootArgs:    "console=ttyS0 root=/dev/vda rw",
		RootfsVhostSocket: filepath.Join(workDir, "rootfs.vhost.sock"),
		TapDeviceName:     "tap0",
		GuestMAC:          "AA:FC:00:00:00:01",
		VsockCID:          42,
		VsockUDSPath:      filepath.Join(workDir, "vsock.sock"),
		AgentPort:         agentproto.DefaultPort,
	}

	vm, err := drv.Start(ctx, cfg)
	if err != nil {
		t.Fatalf("Start() err = %v", err)
	}
	t.Cleanup(func() { _ = vm.Stop(context.Background()) })

	calls := readAPITrace(t, tracePath)
	wantPaths := []string{
		"/machine-config",
		"/boot-source",
		"/drives/rootfs",
		"/network-interfaces/eth0",
		"/vsock",
		"/actions",
	}
	if len(calls) != len(wantPaths) {
		t.Fatalf("len(api calls) = %d (%+v), want %d", len(calls), calls, len(wantPaths))
	}
	for i, wp := range wantPaths {
		if calls[i].Method != http.MethodPut || calls[i].Path != wp {
			t.Errorf("call[%d] = %s %s, want PUT %s", i, calls[i].Method, calls[i].Path, wp)
		}
	}

	var drive testFCDrive
	if err := json.Unmarshal(calls[2].Body, &drive); err != nil {
		t.Fatalf("json.Unmarshal(drive) err = %v", err)
	}
	wantDrive := testFCDrive{DriveID: "rootfs", Socket: cfg.RootfsVhostSocket, IsRootDevice: true}
	if drive != wantDrive {
		t.Errorf("drive payload = %+v, want %+v", drive, wantDrive)
	}
	if strings.Contains(string(calls[2].Body), "is_read_only") {
		t.Errorf("drive payload %s contains is_read_only, want omitted", string(calls[2].Body))
	}

	var nic testFCNetworkInterface
	if err := json.Unmarshal(calls[3].Body, &nic); err != nil {
		t.Fatalf("json.Unmarshal(nic) err = %v", err)
	}
	wantNIC := testFCNetworkInterface{IfaceID: "eth0", HostDevName: "tap0", GuestMAC: "AA:FC:00:00:00:01"}
	if nic.IfaceID != wantNIC.IfaceID || nic.HostDevName != wantNIC.HostDevName || nic.GuestMAC != wantNIC.GuestMAC {
		t.Errorf("nic payload = %+v, want %+v", nic, wantNIC)
	}

	var vs testFCVsock
	if err := json.Unmarshal(calls[4].Body, &vs); err != nil {
		t.Fatalf("json.Unmarshal(vsock) err = %v", err)
	}
	wantVsock := testFCVsock{GuestCID: 42, UDSPath: cfg.VsockUDSPath}
	if vs != wantVsock {
		t.Errorf("vsock payload = %+v, want %+v", vs, wantVsock)
	}

	var act testFCAction
	if err := json.Unmarshal(calls[5].Body, &act); err != nil {
		t.Fatalf("json.Unmarshal(action) err = %v", err)
	}
	if act.ActionType != "InstanceStart" {
		t.Errorf("action.ActionType = %q, want %q", act.ActionType, "InstanceStart")
	}

	cli := newTestAgentClient(t, vm)

	h, err := cli.WaitReady(ctx, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("WaitReady() err = %v", err)
	}
	wantHealth := agentproto.HealthResponse{Ready: true, Version: "fake-fc-agent/1"}
	if h != wantHealth {
		t.Errorf("WaitReady() = %+v, want %+v", h, wantHealth)
	}

	ex, err := cli.Exec(ctx, agentproto.ExecRequest{Command: "uname"})
	if err != nil {
		t.Fatalf("Exec() err = %v", err)
	}
	if string(ex.Stdout) != "fc:uname" {
		t.Errorf("Exec().Stdout = %q, want %q", ex.Stdout, "fc:uname")
	}

	fr, err := cli.FreezeWithTimeout(ctx, "/", 0)
	if err != nil {
		t.Errorf("FreezeWithTimeout() err = %v", err)
	} else if !fr.Frozen {
		t.Errorf("FreezeWithTimeout().Frozen = false, want true")
	}

	th, err := cli.Thaw(ctx, "/")
	if err != nil {
		t.Errorf("Thaw() err = %v", err)
	} else if !th.Thawed {
		t.Errorf("Thaw().Thawed = false, want true")
	}

	if err := vm.Stop(ctx); err != nil {
		t.Fatalf("Stop() err = %v", err)
	}
	if err := vm.(*firecrackerVM).wait(ctx); err != nil {
		t.Errorf("wait() err = %v, want nil", err)
	}

	callsAfterStop := readAPITrace(t, tracePath)
	if len(callsAfterStop) != len(wantPaths) {
		t.Errorf("len(api calls after Stop) = %d (%+v), want %d", len(callsAfterStop), callsAfterStop, len(wantPaths))
	}
	for _, c := range callsAfterStop {
		if c.Path == "/actions" {
			var a testFCAction
			if err := json.Unmarshal(c.Body, &a); err == nil && a.ActionType == "SendCtrlAltDel" {
				t.Errorf("Stop issued SendCtrlAltDel API call: %+v", c)
			}
		}
	}

	if _, err := vm.DialGuest(ctx, agentproto.DefaultPort); !errors.Is(err, ErrVMStopped) {
		t.Errorf("DialGuest() after Stop err = %v, want %v", err, ErrVMStopped)
	}
}

func TestFirecrackerDriverAPIFailureCleanup(t *testing.T) {
	baseDir := shortTempDir(t)
	workDir := filepath.Join(baseDir, "sb-fail")
	tracePath := filepath.Join(baseDir, "trace.json")
	binPath := writeFakeBinaryScript(t, baseDir, "fake-firecracker.sh", map[string]string{
		"BOWL_FAKE_FIRECRACKER":  "1",
		"BOWL_FAKE_FC_TRACE":     tracePath,
		"BOWL_FAKE_FC_FAIL_PATH": "/drives/rootfs",
	})

	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:        binPath,
		SocketWaitTimeout: 10 * time.Second,
		APITimeout:        3 * time.Second,
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, err := drv.Start(ctx, StartConfig{
		SandboxID:         "sb-fail",
		WorkDir:           workDir,
		KernelImagePath:   "/boot/vmlinux",
		RootfsVhostSocket: filepath.Join(workDir, "rootfs.vhost.sock"),
	})
	if !errors.Is(err, ErrAPIFailed) {
		t.Fatalf("Start() err = %v, want %v", err, ErrAPIFailed)
	}

	if _, statErr := os.Stat(filepath.Join(workDir, "firecracker.sock")); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("os.Stat(firecracker.sock) err = %v, want %v", statErr, os.ErrNotExist)
	}
}

func TestFirecrackerDriverValidation(t *testing.T) {
	baseCfg := StartConfig{
		SandboxID:         "sb-req",
		WorkDir:           t.TempDir(),
		KernelImagePath:   "/boot/vmlinux",
		RootfsVhostSocket: "/blk.sock",
	}

	t.Run("nil_context", func(t *testing.T) {
		drv := NewFirecrackerDriver(FirecrackerOptions{})
		if _, err := drv.Start(nil, StartConfig{}); !errors.Is(err, ErrNilContext) {
			t.Errorf("Start(nil) err = %v, want %v", err, ErrNilContext)
		}
	})

	tests := []struct {
		name string
		opts FirecrackerOptions
		cfg  StartConfig
	}{
		{
			name: "empty_config",
			opts: FirecrackerOptions{},
			cfg:  StartConfig{},
		},
		{
			name: "require_jailer_without_path",
			opts: FirecrackerOptions{RequireJailer: true},
			cfg:  baseCfg,
		},
		{
			name: "require_jailer_zero_uid",
			opts: FirecrackerOptions{RequireJailer: true, JailerPath: "/usr/bin/jailer", UID: 0, GID: 1000},
			cfg:  baseCfg,
		},
		{
			name: "require_jailer_zero_gid",
			opts: FirecrackerOptions{RequireJailer: true, JailerPath: "/usr/bin/jailer", UID: 1000, GID: 0},
			cfg:  baseCfg,
		},
		{
			name: "jailer_zero_uid",
			opts: FirecrackerOptions{JailerPath: "/usr/bin/jailer", UID: 0, GID: 1000},
			cfg:  baseCfg,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			drv := NewFirecrackerDriver(tc.opts)
			if _, err := drv.Start(t.Context(), tc.cfg); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("Start() err = %v, want %v", err, ErrInvalidConfig)
			}
		})
	}
}

func TestFirecrackerPutJSONWrapsCause(t *testing.T) {
	vm := &firecrackerVM{
		httpClient: newUnixHTTPClient(filepath.Join(t.TempDir(), "missing.sock"), time.Second),
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := vm.putJSON(ctx, "/machine-config", fcMachineConfig{VCPUCount: 1, MemSizeMiB: 256})
	if !errors.Is(err, ErrAPIFailed) {
		t.Errorf("putJSON(canceled) err = %v, want %v", err, ErrAPIFailed)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("putJSON(canceled) err = %v, want wrapped %v", err, context.Canceled)
	}
}
