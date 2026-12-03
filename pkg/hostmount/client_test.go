package hostmount_test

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

func startTestUDSServer(t *testing.T, handler http.Handler) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-hm-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sockPath := filepath.Join(dir, "h.sock")
	ln, err := net.Listen("unix", sockPath)
	require.NoError(t, err)
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = ln.Close()
	})
	return sockPath
}

func TestResolveSocketPath_GivenFlagEnvAndDefault_ThenRespectsPrecedence(t *testing.T) {
	t.Setenv(hostmount.EnvHostSocket, "")
	require.Equal(t, hostmount.DefaultSocketPath, hostmount.ResolveSocketPath(""))

	t.Setenv(hostmount.EnvHostSocket, "/tmp/env-host.sock")
	require.Equal(t, "/tmp/env-host.sock", hostmount.ResolveSocketPath(""))

	require.Equal(t, "/tmp/flag-host.sock", hostmount.ResolveSocketPath(" /tmp/flag-host.sock "))
}

func TestClient_GivenUDSServer_WhenMountListUnmount_ThenExchangesJSONOverUnixSocket(t *testing.T) {
	mountedAt := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	var (
		mu             sync.Mutex
		gotMountReq    hostmount.MountRequest
		gotUnmountReq  hostmount.UnmountRequest
		handlerDecodeE error
	)

	mux := http.NewServeMux()
	mux.HandleFunc("POST "+hostmount.PathMounts, func(w http.ResponseWriter, r *http.Request) {
		var req hostmount.MountRequest
		if decErr := json.NewDecoder(r.Body).Decode(&req); decErr != nil {
			mu.Lock()
			handlerDecodeE = decErr
			mu.Unlock()
			http.Error(w, decErr.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotMountReq = req
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hostmount.MountResponse{
			Mount: hostmount.MountInfo{
				MountID:    "01950000-0000-7000-8000-000000000099",
				DiskID:     req.DiskID,
				Branch:     req.Branch,
				MountPoint: req.MountPoint,
				Epoch:      7,
				MountedAt:  mountedAt,
			},
		})
	})
	mux.HandleFunc("GET "+hostmount.PathMounts, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hostmount.ListMountsResponse{
			Mounts: []hostmount.MountInfo{
				{
					MountID:    "01950000-0000-7000-8000-000000000099",
					DiskID:     "01950000-0000-7000-8000-000000000001",
					Branch:     "main",
					MountPoint: "/mnt/disk1",
					Epoch:      7,
					MountedAt:  mountedAt,
				},
			},
		})
	})
	mux.HandleFunc("POST "+hostmount.PathUnmount, func(w http.ResponseWriter, r *http.Request) {
		var req hostmount.UnmountRequest
		if decErr := json.NewDecoder(r.Body).Decode(&req); decErr != nil {
			mu.Lock()
			handlerDecodeE = decErr
			mu.Unlock()
			http.Error(w, decErr.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotUnmountReq = req
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hostmount.UnmountResponse{
			Unmounted:  true,
			MountPoint: req.MountPoint,
			MountID:    "01950000-0000-7000-8000-000000000099",
		})
	})

	sockPath := startTestUDSServer(t, mux)
	client := hostmount.NewClient(sockPath)
	defer client.CloseIdleConnections()

	info, err := client.Mount(context.Background(), hostmount.MountRequest{
		DiskID:          "01950000-0000-7000-8000-000000000001",
		Branch:          "main",
		MountPoint:      "/mnt/disk1",
		EnableStatsFile: true,
	})
	require.NoError(t, err)
	require.Equal(t, "01950000-0000-7000-8000-000000000099", info.MountID)
	require.Equal(t, uint64(7), info.Epoch)

	list, err := client.ListMounts(context.Background())
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, "/mnt/disk1", list[0].MountPoint)

	umountResp, err := client.Unmount(context.Background(), hostmount.UnmountRequest{
		MountPoint: "/mnt/disk1",
		Force:      true,
	})
	require.NoError(t, err)
	require.True(t, umountResp.Unmounted)
	require.Equal(t, "01950000-0000-7000-8000-000000000099", umountResp.MountID)

	mu.Lock()
	defer mu.Unlock()
	require.NoError(t, handlerDecodeE)
	require.Equal(t, "01950000-0000-7000-8000-000000000001", gotMountReq.DiskID)
	require.Equal(t, "main", gotMountReq.Branch)
	require.Equal(t, "/mnt/disk1", gotMountReq.MountPoint)
	require.True(t, gotMountReq.EnableStatsFile)
	require.Equal(t, "/mnt/disk1", gotUnmountReq.MountPoint)
	require.True(t, gotUnmountReq.Force)
}

func TestClient_GivenStructuredErrorResponse_WhenCallingEndpoint_ThenReturnsTypedAPIError(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+hostmount.PathMounts, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(hostmount.APIError{
			Code:    hostmount.CodeBusy,
			Message: "branch already has an active read-write mount",
		})
	})

	sockPath := startTestUDSServer(t, mux)
	client := hostmount.NewClient(sockPath)
	defer client.CloseIdleConnections()

	_, err := client.Mount(context.Background(), hostmount.MountRequest{
		DiskID:     "01950000-0000-7000-8000-000000000001",
		MountPoint: "/mnt/disk1",
	})
	require.Error(t, err)

	var apiErr *hostmount.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusConflict, apiErr.StatusCode)
	require.Equal(t, hostmount.CodeBusy, apiErr.Code)
	require.Equal(t, "branch already has an active read-write mount", apiErr.Message)
}
