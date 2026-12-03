package cli

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/pkg/hostmount"
)

type fakeHostMountDaemon struct {
	mu              sync.Mutex
	mounts          []hostmount.MountInfo
	lastMountReq    hostmount.MountRequest
	lastUnmountReq  hostmount.UnmountRequest
	mountCalls      int
	unmountCalls    int
	listCalls       int
	mountErr        *hostmount.APIError
	unmountErr      *hostmount.APIError
	mountRespInfo   hostmount.MountInfo
	unmountRespInfo hostmount.UnmountResponse
}

func startFakeHostMountUDS(t *testing.T, daemon *fakeHostMountDaemon) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-cli-uds-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sockPath := filepath.Join(dir, "host.sock")

	ln, err := net.Listen("unix", sockPath)
	require.NoError(t, err)

	mux := http.NewServeMux()
	mux.HandleFunc("POST "+hostmount.PathMounts, func(w http.ResponseWriter, r *http.Request) {
		var req hostmount.MountRequest
		if decErr := json.NewDecoder(r.Body).Decode(&req); decErr != nil {
			http.Error(w, decErr.Error(), http.StatusBadRequest)
			return
		}
		daemon.mu.Lock()
		daemon.mountCalls++
		daemon.lastMountReq = req
		errResp := daemon.mountErr
		respInfo := daemon.mountRespInfo
		daemon.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if errResp != nil {
			w.WriteHeader(errResp.StatusCode)
			_ = json.NewEncoder(w).Encode(errResp)
			return
		}
		if respInfo.MountID == "" {
			respInfo = hostmount.MountInfo{
				MountID:    "01950000-0000-7000-8000-000000000099",
				DiskID:     req.DiskID,
				Branch:     req.Branch,
				MountPoint: req.MountPoint,
				ReadOnly:   req.ReadOnly,
				DirectIO:   req.DirectIO,
				Epoch:      4,
				MountedAt:  time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC),
			}
		}
		_ = json.NewEncoder(w).Encode(hostmount.MountResponse{Mount: respInfo})
	})
	mux.HandleFunc("GET "+hostmount.PathMounts, func(w http.ResponseWriter, _ *http.Request) {
		daemon.mu.Lock()
		daemon.listCalls++
		items := append([]hostmount.MountInfo(nil), daemon.mounts...)
		daemon.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hostmount.ListMountsResponse{Mounts: items})
	})
	mux.HandleFunc("POST "+hostmount.PathUnmount, func(w http.ResponseWriter, r *http.Request) {
		var req hostmount.UnmountRequest
		if decErr := json.NewDecoder(r.Body).Decode(&req); decErr != nil {
			http.Error(w, decErr.Error(), http.StatusBadRequest)
			return
		}
		daemon.mu.Lock()
		daemon.unmountCalls++
		daemon.lastUnmountReq = req
		errResp := daemon.unmountErr
		resp := daemon.unmountRespInfo
		daemon.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if errResp != nil {
			w.WriteHeader(errResp.StatusCode)
			_ = json.NewEncoder(w).Encode(errResp)
			return
		}
		if !resp.Unmounted {
			resp = hostmount.UnmountResponse{
				Unmounted:  true,
				MountPoint: req.MountPoint,
				MountID:    "01950000-0000-7000-8000-000000000099",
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

func TestMount_GivenHostUDS_WhenValidFlags_ThenSendsMountRequestWithDefaultsAndOptions(t *testing.T) {
	daemon := &fakeHostMountDaemon{}
	sockPath := startFakeHostMountUDS(t, daemon)
	mp := t.TempDir()

	code, out, errOut := runCLI("mount", "--host-socket", sockPath, testDiskID1, mp)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, errOut)
	require.Contains(t, out, testDiskID1)
	require.Contains(t, out, mp)

	require.Equal(t, 1, daemon.mountCalls)
	require.Equal(t, testDiskID1, daemon.lastMountReq.DiskID)
	require.Equal(t, defaultBranch, daemon.lastMountReq.Branch)
	require.Equal(t, mp, daemon.lastMountReq.MountPoint)
	require.False(t, daemon.lastMountReq.ReadOnly)
	require.True(t, daemon.lastMountReq.EnableStatsFile)

	t.Setenv(hostmount.EnvHostSocket, sockPath)
	code2, jsonOut, errOut2 := runCLI(
		"--json",
		"mount", testDiskID1, mp,
		"--branch", "dev",
		"--mode", "ro",
		"--direct-io",
		"--allow-other",
		"--stats-file=false",
		"--debug",
	)
	require.Equal(t, 0, code2, "stderr=%s", errOut2)
	require.Empty(t, errOut2)
	var info hostmount.MountInfo
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &info))
	require.Equal(t, "dev", info.Branch)
	require.True(t, info.ReadOnly)
	require.True(t, info.DirectIO)

	require.Equal(t, "dev", daemon.lastMountReq.Branch)
	require.True(t, daemon.lastMountReq.ReadOnly)
	require.True(t, daemon.lastMountReq.DirectIO)
	require.True(t, daemon.lastMountReq.AllowOther)
	require.False(t, daemon.lastMountReq.EnableStatsFile)
	require.True(t, daemon.lastMountReq.Debug)
}

func TestMount_GivenRemovedLegacyFlagsOrModes_ThenFailsExplicitlyWithMigrationHint(t *testing.T) {
	mp := t.TempDir()
	cases := []struct {
		name     string
		args     []string
		wantHint string
	}{
		{
			name:     "ModeStaged",
			args:     []string{"mount", testDiskID1, mp, "--mode", "staged"},
			wantHint: "--mode rw",
		},
		{
			name:     "ModeSync",
			args:     []string{"mount", testDiskID1, mp, "--mode", "sync"},
			wantHint: "--mode rw",
		},
		{
			name:     "StageSize",
			args:     []string{"mount", testDiskID1, mp, "--stage-size", "64MiB"},
			wantHint: "removed",
		},
		{
			name:     "StageDir",
			args:     []string{"mount", testDiskID1, mp, "--stage-dir", "/tmp/stage"},
			wantHint: "removed",
		},
		{
			name:     "UnmountTimeout",
			args:     []string{"mount", testDiskID1, mp, "--unmount-timeout", "30s"},
			wantHint: "removed",
		},
		{
			name:     "UnmountStageTimeout",
			args:     []string{"mount", testDiskID1, mp, "--unmount-stage-timeout", "30s"},
			wantHint: "removed",
		},
		{
			name:     "UnmountStageStallTimeout",
			args:     []string{"mount", testDiskID1, mp, "--unmount-stage-stall-timeout", "10s"},
			wantHint: "removed",
		},
		{
			name:     "UnmountFsyncTimeout",
			args:     []string{"mount", testDiskID1, mp, "--unmount-fsync-timeout", "10s"},
			wantHint: "removed",
		},
		{
			name:     "ForegroundShort",
			args:     []string{"mount", testDiskID1, mp, "-f"},
			wantHint: "removed",
		},
		{
			name:     "ForegroundLong",
			args:     []string{"mount", testDiskID1, mp, "--foreground"},
			wantHint: "removed",
		},
		{
			name:     "ForceWithRO",
			args:     []string{"mount", testDiskID1, mp, "--mode", "ro", "--force"},
			wantHint: "--force",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, out, errOut := runCLI(tc.args...)
			require.Equal(t, 2, code, "stdout=%s stderr=%s", out, errOut)
			require.Empty(t, out)
			require.Contains(t, errOut, tc.wantHint)
		})
	}
}

func TestMount_GivenDaemonConflictOrUnreachableSocket_ThenPrintsRecoveryHint(t *testing.T) {
	mp := t.TempDir()

	t.Run("EBUSYConflictPrintsForceHint", func(t *testing.T) {
		daemon := &fakeHostMountDaemon{
			mountErr: &hostmount.APIError{
				StatusCode: http.StatusConflict,
				Code:       hostmount.CodeBusy,
				Message:    "branch already mounted rw",
			},
		}
		sockPath := startFakeHostMountUDS(t, daemon)

		code, out, errOut := runCLI("mount", "--host-socket", sockPath, testDiskID1, mp)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.Contains(t, errOut, "--force")
		require.Contains(t, errOut, "unmount")
	})

	t.Run("MissingSocketPrintsHostSocketHint", func(t *testing.T) {
		missingSock := filepath.Join(t.TempDir(), "missing.sock")
		code, out, errOut := runCLI("mount", "--host-socket", missingSock, testDiskID1, mp)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.Contains(t, errOut, "STORAGE_HOST_SOCKET")
		require.Contains(t, errOut, "--host-socket")
	})
}
