package cli

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/pkg/hostmount"
)

type fakeHostBlkDaemon struct {
	mu             sync.Mutex
	devices        []hostmount.BlkDeviceInfo
	lastAttachReq  hostmount.BlkAttachRequest
	lastDetachReq  hostmount.BlkDetachRequest
	attachCalls    int
	detachCalls    int
	listCalls      int
	attachErr      *hostmount.APIError
	detachErr      *hostmount.APIError
	listErr        *hostmount.APIError
	attachRespInfo hostmount.BlkDeviceInfo
	detachRespInfo hostmount.BlkDetachResponse
}

func startFakeHostBlkUDS(t *testing.T, daemon *fakeHostBlkDaemon) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-cli-blk-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sockPath := filepath.Join(dir, "host.sock")

	ln, err := net.Listen("unix", sockPath)
	require.NoError(t, err)

	mux := http.NewServeMux()
	mux.HandleFunc("POST "+hostmount.PathBlkAttach, func(w http.ResponseWriter, r *http.Request) {
		var req hostmount.BlkAttachRequest
		if decErr := json.NewDecoder(r.Body).Decode(&req); decErr != nil {
			http.Error(w, decErr.Error(), http.StatusBadRequest)
			return
		}
		daemon.mu.Lock()
		daemon.attachCalls++
		daemon.lastAttachReq = req
		errResp := daemon.attachErr
		respInfo := daemon.attachRespInfo
		daemon.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if errResp != nil {
			w.WriteHeader(errResp.StatusCode)
			_ = json.NewEncoder(w).Encode(errResp)
			return
		}
		if respInfo.MountID == "" {
			branch := req.Branch
			if branch == "" {
				branch = defaultBranch
			}
			respInfo = hostmount.BlkDeviceInfo{
				MountID:          "01950000-0000-7000-8000-000000000088",
				DiskID:           req.DiskID,
				Branch:           branch,
				DeviceID:         0,
				DevicePath:       "/dev/ublkb0",
				VirtualSizeBytes: 16 << 20,
				ReadOnly:         req.ReadOnly,
				Epoch:            2,
				AttachedAt:       time.Date(2026, 12, 3, 15, 0, 0, 0, time.UTC),
			}
		}
		_ = json.NewEncoder(w).Encode(hostmount.BlkAttachResponse{Device: respInfo})
	})
	mux.HandleFunc("GET "+hostmount.PathBlkDevices, func(w http.ResponseWriter, _ *http.Request) {
		daemon.mu.Lock()
		daemon.listCalls++
		errResp := daemon.listErr
		items := append([]hostmount.BlkDeviceInfo(nil), daemon.devices...)
		daemon.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if errResp != nil {
			w.WriteHeader(errResp.StatusCode)
			_ = json.NewEncoder(w).Encode(errResp)
			return
		}
		_ = json.NewEncoder(w).Encode(hostmount.BlkListDevicesResponse{Devices: items})
	})
	mux.HandleFunc("POST "+hostmount.PathBlkDetach, func(w http.ResponseWriter, r *http.Request) {
		var req hostmount.BlkDetachRequest
		if decErr := json.NewDecoder(r.Body).Decode(&req); decErr != nil {
			http.Error(w, decErr.Error(), http.StatusBadRequest)
			return
		}
		daemon.mu.Lock()
		daemon.detachCalls++
		daemon.lastDetachReq = req
		errResp := daemon.detachErr
		resp := daemon.detachRespInfo
		daemon.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if errResp != nil {
			w.WriteHeader(errResp.StatusCode)
			_ = json.NewEncoder(w).Encode(errResp)
			return
		}
		if !resp.Detached {
			devPath := req.DevicePath
			if devPath == "" {
				devPath = "/dev/ublkb0"
			}
			mountID := req.MountID
			if mountID == "" {
				mountID = "01950000-0000-7000-8000-000000000088"
			}
			resp = hostmount.BlkDetachResponse{
				Detached:   true,
				DevicePath: devPath,
				MountID:    mountID,
			}
		}
		_ = json.NewEncoder(w).Encode(resp)
	})

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = ln.Close()
	})
	return sockPath
}

func TestStep43_BlkCLI_GivenHostUDS_WhenAttachListDetach_ThenFormatsOutputAndSupportsJSON(t *testing.T) {
	daemon := &fakeHostBlkDaemon{
		devices: []hostmount.BlkDeviceInfo{
			{
				MountID:          "01950000-0000-7000-8000-000000000088",
				DiskID:           testDiskID1,
				Branch:           "main",
				DeviceID:         0,
				DevicePath:       "/dev/ublkb0",
				VirtualSizeBytes: 16 << 20,
				ReadOnly:         false,
				Epoch:            2,
				Fenced:           false,
			},
			{
				MountID:          "01950000-0000-7000-8000-000000000089",
				DiskID:           testDiskID1,
				Branch:           "snap",
				DeviceID:         1,
				DevicePath:       "/dev/ublkb1",
				VirtualSizeBytes: 32 << 20,
				ReadOnly:         true,
				Epoch:            0,
				Fenced:           true,
			},
		},
	}
	sockPath := startFakeHostBlkUDS(t, daemon)

	code, out, errOut := runCLI("blk", "attach", "--host-socket", sockPath, testDiskID1, "--branch", "main")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, errOut)
	require.Contains(t, out, "/dev/ublkb0")
	require.Contains(t, out, "01950000-0000-7000-8000-000000000088")
	require.Contains(t, out, testDiskID1)
	require.Contains(t, out, "16.00 MiB")
	require.Contains(t, out, "rw")
	require.Equal(t, 1, daemon.attachCalls)
	require.Equal(t, testDiskID1, daemon.lastAttachReq.DiskID)
	require.Equal(t, "main", daemon.lastAttachReq.Branch)
	require.False(t, daemon.lastAttachReq.ReadOnly)

	code, jsonOut, errOut := runCLI("--json", "blk", "attach", "--host-socket", sockPath, testDiskID1, "--branch", "ro-br", "--read-only")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, errOut)
	var attached hostmount.BlkDeviceInfo
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &attached))
	require.Equal(t, "ro-br", attached.Branch)
	require.True(t, attached.ReadOnly)
	require.True(t, daemon.lastAttachReq.ReadOnly)

	code, lsOut, errOut := runCLI("blk", "ls", "--host-socket", sockPath)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, errOut)
	require.Contains(t, lsOut, "DEVICE")
	require.Contains(t, lsOut, "MOUNT ID")
	require.Contains(t, lsOut, "DISK ID")
	require.Contains(t, lsOut, "BRANCH")
	require.Contains(t, lsOut, "VIRTUAL SIZE")
	require.Contains(t, lsOut, "MODE")
	require.Contains(t, lsOut, "FENCED")
	require.Contains(t, lsOut, "/dev/ublkb0")
	require.Contains(t, lsOut, "/dev/ublkb1")
	require.Contains(t, lsOut, "16.00 MiB")
	require.Contains(t, lsOut, "32.00 MiB")

	code, lsJSON, errOut := runCLI("--json", "blk", "ls", "--host-socket", sockPath)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	var listResp hostmount.BlkListDevicesResponse
	require.NoError(t, json.Unmarshal([]byte(lsJSON), &listResp))
	require.Len(t, listResp.Devices, 2)

	code, detachOut, errOut := runCLI("blk", "detach", "--host-socket", sockPath, "/dev/ublkb0", "--force")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, errOut)
	require.Contains(t, detachOut, "/dev/ublkb0")
	require.Equal(t, "/dev/ublkb0", daemon.lastDetachReq.DevicePath)
	require.Empty(t, daemon.lastDetachReq.MountID)
	require.True(t, daemon.lastDetachReq.Force)

	mountUUID := "01950000-0000-7000-8000-000000000088"
	code, detachIDJSON, errOut := runCLI("--json", "blk", "detach", "--host-socket", sockPath, mountUUID)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	var detachResp hostmount.BlkDetachResponse
	require.NoError(t, json.Unmarshal([]byte(detachIDJSON), &detachResp))
	require.True(t, detachResp.Detached)
	require.Equal(t, mountUUID, detachResp.MountID)
	require.Empty(t, daemon.lastDetachReq.DevicePath)
	require.Equal(t, mountUUID, daemon.lastDetachReq.MountID)
}

func TestStep43_BlkCLI_GivenActionableErrorsAndInvalidFlags_ThenEmitsRecoveryHints(t *testing.T) {
	t.Run("ReadOnlyWithForceIsUsageError", func(t *testing.T) {
		code, out, errOut := runCLI("blk", "attach", testDiskID1, "--read-only", "--force")
		require.Equal(t, 2, code)
		require.Empty(t, out)
		require.Contains(t, errOut, "--force")
	})

	t.Run("DetachRejectsNonPathNonUUIDTarget", func(t *testing.T) {
		code, out, errOut := runCLI("blk", "detach", "not-a-path-or-uuid")
		require.Equal(t, 2, code)
		require.Empty(t, out)
		require.Contains(t, errOut, "device path")
	})

	t.Run("ENODEVPrintsModprobeUblkDrvHint", func(t *testing.T) {
		daemon := &fakeHostBlkDaemon{
			attachErr: &hostmount.APIError{
				StatusCode: http.StatusServiceUnavailable,
				Code:       hostmount.CodeNoDevice,
				Message:    "blk: /dev/ublk-control unavailable; ensure ublk_drv kernel module is loaded",
			},
		}
		sockPath := startFakeHostBlkUDS(t, daemon)

		code, out, errOut := runCLI("blk", "attach", "--host-socket", sockPath, testDiskID1)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.Contains(t, errOut, "modprobe ublk_drv")
	})

	t.Run("EBUSYPrintsStopVMAndForceHint", func(t *testing.T) {
		daemon := &fakeHostBlkDaemon{
			attachErr: &hostmount.APIError{
				StatusCode: http.StatusConflict,
				Code:       hostmount.CodeBusy,
				Message:    "branch already has an active read-write mount",
			},
		}
		sockPath := startFakeHostBlkUDS(t, daemon)

		code, out, errOut := runCLI("blk", "attach", "--host-socket", sockPath, testDiskID1)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.Contains(t, strings.ToLower(errOut), "stop")
		require.Contains(t, errOut, "--force")
	})

	t.Run("WorkspaceKindMismatchPrintsBowlMountHint", func(t *testing.T) {
		daemon := &fakeHostBlkDaemon{
			attachErr: &hostmount.APIError{
				StatusCode: http.StatusBadRequest,
				Code:       hostmount.CodeInvalidArgument,
				Message:    "engine: operation not supported for disk kind: disk has kind workspace and cannot be attached as a block device",
			},
		}
		sockPath := startFakeHostBlkUDS(t, daemon)

		code, out, errOut := runCLI("blk", "attach", "--host-socket", sockPath, testDiskID1)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.Contains(t, strings.ToLower(errOut), "workspace")
		require.Contains(t, errOut, "bowl mount")
	})
}
