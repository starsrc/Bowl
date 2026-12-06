package firecracker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/firecracker"
)

type recordedAPIRequest struct {
	Method string
	Path   string
	Body   map[string]any
}

type fakeFirecrackerServer struct {
	socketPath string
	server     *http.Server
	listener   net.Listener

	mu         sync.Mutex
	requests   []recordedAPIRequest
	version    string
	onRequest  func(method, path string, body map[string]any)
	failRoutes map[string]struct {
		status int
		fault  string
	}
}

func startFakeFirecrackerServer(t *testing.T, socketPath, version string) *fakeFirecrackerServer {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(socketPath), 0o755))
	ln, err := net.Listen("unix", socketPath)
	require.NoError(t, err)

	fs := &fakeFirecrackerServer{
		socketPath: socketPath,
		listener:   ln,
		version:    version,
		failRoutes: make(map[string]struct {
			status int
			fault  string
		}),
	}
	fs.server = &http.Server{Handler: http.HandlerFunc(fs.handle)}
	go func() {
		_ = fs.server.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = fs.server.Close()
		_ = ln.Close()
	})
	return fs
}

func (f *fakeFirecrackerServer) setOnRequest(fn func(method, path string, body map[string]any)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onRequest = fn
}

func (f *fakeFirecrackerServer) setRouteFailure(method, path string, status int, fault string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failRoutes[method+" "+path] = struct {
		status int
		fault  string
	}{status: status, fault: fault}
}

func (f *fakeFirecrackerServer) recordedRequests() []recordedAPIRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedAPIRequest, len(f.requests))
	copy(out, f.requests)
	return out
}

func (f *fakeFirecrackerServer) handle(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	_ = r.Body.Close()

	var decoded map[string]any
	if len(raw) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		_ = dec.Decode(&decoded)
	}

	f.mu.Lock()
	f.requests = append(f.requests, recordedAPIRequest{
		Method: r.Method,
		Path:   r.URL.Path,
		Body:   decoded,
	})
	failSpec, shouldFail := f.failRoutes[r.Method+" "+r.URL.Path]
	ver := f.version
	onReq := f.onRequest
	f.mu.Unlock()

	if shouldFail {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(failSpec.status)
		_ = json.NewEncoder(w).Encode(map[string]string{"fault_message": failSpec.fault})
		return
	}

	if onReq != nil {
		onReq(r.Method, r.URL.Path, decoded)
	}

	if r.Method == http.MethodGet && r.URL.Path == "/version" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": ver})
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "fc-*")
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	return dir
}

func TestC4Step26_Client_AllEndpointsOverUDSAndFaultParsing(t *testing.T) {
	dir := shortTempDir(t)
	sockPath := filepath.Join(dir, "fc.sock")
	srv := startFakeFirecrackerServer(t, sockPath, "1.17.0")

	client, err := firecracker.NewClient(sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	ctx := context.Background()

	ver, err := client.GetVersion(ctx)
	require.NoError(t, err)
	require.Equal(t, "1.17.0", ver.FirecrackerVersion)

	require.NoError(t, client.PutMachineConfig(ctx, firecracker.MachineConfig{
		VCPUCount:   2,
		MemSizeMiB:  512,
		SMT:         false,
		CPUTemplate: "",
	}))

	require.NoError(t, client.PutMachineConfig(ctx, firecracker.MachineConfig{
		VCPUCount:   4,
		MemSizeMiB:  1024,
		SMT:         false,
		CPUTemplate: firecracker.CPUTemplateT2S,
	}))

	require.NoError(t, client.PutBootSource(ctx, firecracker.BootSource{
		KernelImagePath: "/vmlinux",
		BootArgs:        "console=ttyS0 reboot=k panic=1",
	}))

	require.NoError(t, client.PutPmem(ctx, firecracker.Pmem{
		ID:         "base",
		PathOnHost: "/base.erofs",
		RootDevice: false,
		ReadOnly:   true,
	}))

	require.NoError(t, client.PutDrive(ctx, firecracker.Drive{
		DriveID:      "rootfs",
		PathOnHost:   "/rootfs.blk",
		IsRootDevice: false,
		IsReadOnly:   false,
	}))

	require.NoError(t, client.PutVsock(ctx, firecracker.Vsock{
		GuestCID: 3,
		UDSPath:  "/v.sock",
	}))

	require.NoError(t, client.PutAction(ctx, firecracker.ActionInstanceStart))
	require.NoError(t, client.PutAction(ctx, firecracker.ActionSendCtrlAltDel))
	require.NoError(t, client.PatchVM(ctx, firecracker.VMStatePaused))
	require.NoError(t, client.PatchVM(ctx, firecracker.VMStateResumed))

	reqs := srv.recordedRequests()
	require.Len(t, reqs, 11)

	require.Equal(t, http.MethodGet, reqs[0].Method)
	require.Equal(t, "/version", reqs[0].Path)

	require.Equal(t, http.MethodPut, reqs[1].Method)
	require.Equal(t, "/machine-config", reqs[1].Path)
	_, hasTemplateKey := reqs[1].Body["cpu_template"]
	require.False(t, hasTemplateKey, "cpu_template must be omitted when empty")

	require.Equal(t, "T2S", reqs[2].Body["cpu_template"])

	require.Equal(t, "/boot-source", reqs[3].Path)
	require.Equal(t, "/vmlinux", reqs[3].Body["kernel_image_path"])

	require.Equal(t, "/pmem/base", reqs[4].Path)
	require.Equal(t, false, reqs[4].Body["root_device"])
	require.Equal(t, true, reqs[4].Body["read_only"])

	require.Equal(t, "/drives/rootfs", reqs[5].Path)
	require.Equal(t, false, reqs[5].Body["is_root_device"])
	require.Equal(t, false, reqs[5].Body["is_read_only"])

	require.Equal(t, "/vsock", reqs[6].Path)
	require.Equal(t, json.Number("3"), reqs[6].Body["guest_cid"])
	require.Equal(t, "/v.sock", reqs[6].Body["uds_path"])

	require.Equal(t, "/actions", reqs[7].Path)
	require.Equal(t, "InstanceStart", reqs[7].Body["action_type"])

	require.Equal(t, "/actions", reqs[8].Path)
	require.Equal(t, "SendCtrlAltDel", reqs[8].Body["action_type"])

	require.Equal(t, http.MethodPatch, reqs[9].Method)
	require.Equal(t, "/vm", reqs[9].Path)
	require.Equal(t, "Paused", reqs[9].Body["state"])

	require.Equal(t, "Resumed", reqs[10].Body["state"])

	srv.setRouteFailure(http.MethodPut, "/pmem/base", http.StatusBadRequest, "pmem device unsupported")
	apiErr := client.PutPmem(ctx, firecracker.Pmem{
		ID:         "base",
		PathOnHost: "/base.erofs",
		RootDevice: false,
		ReadOnly:   true,
	})
	var fcErr *firecracker.APIError
	require.ErrorAs(t, apiErr, &fcErr)
	require.Equal(t, http.StatusBadRequest, fcErr.StatusCode)
	require.Equal(t, "pmem device unsupported", fcErr.FaultMessage)
}

func TestC4Step26_Client_GuardrailsRejectForbiddenPayloadsBeforeSending(t *testing.T) {
	dir := shortTempDir(t)
	sockPath := filepath.Join(dir, "fc.sock")
	srv := startFakeFirecrackerServer(t, sockPath, "1.17.0")

	client, err := firecracker.NewClient(sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	ctx := context.Background()

	err = client.PutMachineConfig(ctx, firecracker.MachineConfig{
		VCPUCount:    2,
		MemSizeMiB:   512,
		SharedMemory: true,
	})
	require.ErrorIs(t, err, firecracker.ErrForbiddenSharedMemory)

	err = client.PutBootSource(ctx, firecracker.BootSource{
		KernelImagePath: "/vmlinux",
		BootArgs:        "console=ttyS0 bowl_grant=secret-token",
	})
	require.ErrorIs(t, err, firecracker.ErrForbiddenBootArgs)

	err = client.PutDrive(ctx, firecracker.Drive{
		DriveID:    "vhost-user-blk",
		PathOnHost: "/rootfs.blk",
	})
	require.ErrorIs(t, err, firecracker.ErrForbiddenVhostUser)

	err = client.PutVsock(ctx, firecracker.Vsock{
		GuestCID: 2,
		UDSPath:  "/v.sock",
	})
	require.ErrorIs(t, err, firecracker.ErrInvalidSpec)

	require.Empty(t, srv.recordedRequests(), "rejected requests must not be sent over UDS")
}
