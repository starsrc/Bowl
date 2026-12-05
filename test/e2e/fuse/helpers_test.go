//go:build e2e && linux

package e2e_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/hostuds"
	"github.com/starsrc/bowl/test/e2e/testutil"
)

const (
	helperProcessTimeout = 60 * time.Second
	daemonReadyTimeout   = 15 * time.Second
)

type hostDaemonInstance struct {
	cmd       *exec.Cmd
	stderr    *bytes.Buffer
	baseDir   string
	dataDir   string
	mountRoot string
	sockPath  string
	endpoint  string
	adminURL  string
	stopOnce  sync.Once
}

var sharedDaemon *hostDaemonInstance

func TestMain(m *testing.M) {
	if os.Getenv("BOWL_E2E_LOCK_WORKER") == "1" {
		os.Exit(m.Run())
	}

	d, err := launchHostDaemon(true)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start co-located storage-service daemon: %v\n", err)
		os.Exit(1)
	}
	sharedDaemon = d
	code := m.Run()
	_ = d.stopGracefully()
	_ = os.RemoveAll(d.baseDir)
	os.Exit(code)
}

func getBowlBin() string {
	return cmp.Or(os.Getenv("BOWL_BIN"), "/tmp/bowl")
}

func getStorageBin() string {
	return cmp.Or(os.Getenv("BOWLD_BIN"), os.Getenv("STORAGE_BIN"), "/tmp/bowld")
}

func getStorageEndpoint() string {
	if sharedDaemon != nil {
		return sharedDaemon.endpoint
	}
	return cmp.Or(os.Getenv("BOWL_STORAGE_ENDPOINT"), "http://127.0.0.1:9000")
}

func getHostSocket() string {
	if sharedDaemon != nil {
		return sharedDaemon.sockPath
	}
	return hostuds.ResolveSocketPath("")
}

func reserveLoopbackPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = ln.Close() }()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		return 0, fmt.Errorf("unexpected listener addr type %T", ln.Addr())
	}
	return addr.Port, nil
}

func launchHostDaemon(allowOther bool) (*hostDaemonInstance, error) {
	baseDir, err := os.MkdirTemp("/tmp", "bowl-e2e-*")
	if err != nil {
		return nil, err
	}
	if chmodErr := os.Chmod(baseDir, 0o755); chmodErr != nil {
		_ = os.RemoveAll(baseDir)
		return nil, chmodErr
	}

	dataDir := filepath.Join(baseDir, "data")
	mountRoot := filepath.Join(baseDir, "mounts")
	sockDir := filepath.Join(baseDir, "run")
	for _, dir := range []string{dataDir, mountRoot, sockDir} {
		if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
			_ = os.RemoveAll(baseDir)
			return nil, mkErr
		}
		if chmodErr := os.Chmod(dir, 0o755); chmodErr != nil {
			_ = os.RemoveAll(baseDir)
			return nil, chmodErr
		}
	}

	pubPort, err := reserveLoopbackPort()
	if err != nil {
		_ = os.RemoveAll(baseDir)
		return nil, err
	}
	adminPort, err := reserveLoopbackPort()
	if err != nil {
		_ = os.RemoveAll(baseDir)
		return nil, err
	}

	sockPath := filepath.Join(sockDir, "host.sock")
	var stderr bytes.Buffer
	cmd := exec.Command(getStorageBin())
	cmd.Stderr = &stderr
	cmd.Stdout = &stderr
	cmd.Env = append(os.Environ(),
		"SERVER_HOST=127.0.0.1",
		"SERVER_PORT="+strconv.Itoa(pubPort),
		"INTERNAL_SERVER_HOST=127.0.0.1",
		"INTERNAL_SERVER_PORT="+strconv.Itoa(adminPort),
		"SERVER_STOP_TIMEOUT=10s",
		"STORAGE_DATA_DIR="+dataDir,
		"STORAGE_GC_IDLE_TTL=0s",
		"STORAGE_HOST_SOCKET="+sockPath,
		"STORAGE_HOST_MOUNT_ROOT="+mountRoot,
		"BOWL_AUTH_TOKEN="+testutil.GetStorageAuthToken(),
		"METRICS_ENABLED=false",
		"OTEL_ENABLED=false",
		"OBS_ADMIN_ADDR=off",
	)
	if allowOther {
		cmd.Env = append(cmd.Env, "STORAGE_HOST_MOUNT_ALLOW_OTHER=true")
	}
	if startErr := cmd.Start(); startErr != nil {
		_ = os.RemoveAll(baseDir)
		return nil, fmt.Errorf("start %s: %w", getStorageBin(), startErr)
	}

	d := &hostDaemonInstance{
		cmd:       cmd,
		stderr:    &stderr,
		baseDir:   baseDir,
		dataDir:   dataDir,
		mountRoot: mountRoot,
		sockPath:  sockPath,
		endpoint:  fmt.Sprintf("http://127.0.0.1:%d", pubPort),
		adminURL:  fmt.Sprintf("http://127.0.0.1:%d", adminPort),
	}

	deadline := time.Now().Add(daemonReadyTimeout)
	httpClient := &http.Client{Timeout: time.Second}
	udsClient := hostuds.NewClient(sockPath)
	defer udsClient.CloseIdleConnections()

	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, d.adminURL+"/readyz", http.NoBody)
		resp, reqErr := httpClient.Do(req)
		readyOK := false
		if reqErr == nil {
			readyOK = resp.StatusCode == http.StatusOK
			_ = resp.Body.Close()
		}
		_, udsErr := udsClient.ListMounts(ctx)
		cancel()
		if readyOK && udsErr == nil {
			return d, nil
		}
		time.Sleep(25 * time.Millisecond)
	}

	_ = d.stopGracefully()
	_ = os.RemoveAll(baseDir)
	return nil, fmt.Errorf("storage-service did not become ready within %s: %s", daemonReadyTimeout, stderr.String())
}

func (d *hostDaemonInstance) stopGracefully() error {
	var waitErr error
	d.stopOnce.Do(func() {
		if d.cmd == nil || d.cmd.Process == nil {
			return
		}
		_ = d.cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan error, 1)
		go func() {
			done <- d.cmd.Wait()
		}()
		select {
		case waitErr = <-done:
		case <-time.After(12 * time.Second):
			_ = d.cmd.Process.Signal(syscall.SIGKILL)
			waitErr = <-done
		}
	})
	return waitErr
}

func startIsolatedHostDaemon(t *testing.T) *hostDaemonInstance {
	t.Helper()
	d, err := launchHostDaemon(false)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = d.stopGracefully()
		_ = os.RemoveAll(d.baseDir)
	})
	return d
}

func newTestStorageClientFor(t *testing.T, endpoint string) storagev1connect.StorageServiceClient {
	t.Helper()
	return testutil.NewH2CStorageClient(endpoint)
}

func newTestStorageClient(t *testing.T) storagev1connect.StorageServiceClient {
	t.Helper()
	return newTestStorageClientFor(t, getStorageEndpoint())
}

func createTestDisk(t *testing.T, client storagev1connect.StorageServiceClient) *storagev1.Disk {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     fmt.Sprintf("e2e-disk-%d", time.Now().UnixNano()),
		MaxBytes: 10 * 1024 * 1024 * 1024,
	}))
	require.NoError(t, err)
	disk := resp.Msg.GetDisk()
	require.NotNil(t, disk)
	registerDiskCleanup(t, client, disk.GetDiskId())
	return disk
}

func registerDiskCleanup(t *testing.T, client storagev1connect.StorageServiceClient, diskID string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = client.EvictMounts(ctx, connect.NewRequest(&storagev1.EvictMountsRequest{DiskId: diskID}))
		_, err := client.DeleteDisk(ctx, connect.NewRequest(&storagev1.DeleteDiskRequest{DiskId: diskID}))
		if err != nil && connect.CodeOf(err) != connect.CodeNotFound {
			require.NoError(t, err, "cleanup disk %s", diskID)
		}
	})
}

func newMountPointInRoot(t *testing.T, mountRoot string) string {
	t.Helper()
	mp, err := os.MkdirTemp(mountRoot, "mp-*")
	require.NoError(t, err)
	require.NoError(t, os.Chmod(mp, 0o755))
	t.Cleanup(func() { _ = os.RemoveAll(mp) })
	return mp
}

func newTestMountPoint(t *testing.T) string {
	t.Helper()
	require.NotNil(t, sharedDaemon)
	return newMountPointInRoot(t, sharedDaemon.mountRoot)
}

func isMounted(mountpoint string) bool {
	data, err := os.ReadFile("/proc/self/mountinfo")
	target := filepath.Clean(mountpoint)
	return err == nil && strings.Contains(string(data), " "+target+" ")
}

func waitForMount(t *testing.T, mountpoint string, msgAndArgs ...any) {
	t.Helper()
	require.Eventually(t, func() bool { return isMounted(mountpoint) }, 10*time.Second, 10*time.Millisecond, msgAndArgs...)
}

func waitForUnmount(t *testing.T, mountpoint string, msgAndArgs ...any) {
	t.Helper()
	require.Eventually(t, func() bool { return !isMounted(mountpoint) }, 10*time.Second, 10*time.Millisecond, msgAndArgs...)
}

func runAs(t *testing.T, uid, gid uint32, name string, args ...string) (exitCode int, stdoutStr, stderrStr string) {
	t.Helper()
	return runAsWithStdin(t, uid, gid, "", name, args...)
}

func runAsWithStdin(t *testing.T, uid, gid uint32, stdin, name string, args ...string) (exitCode int, stdoutStr, stderrStr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), helperProcessTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: gid}}
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	require.NoError(t, ctx.Err(), "uid=%d cmd=%s err=%v", uid, name, err)
	require.NotNil(t, cmd.ProcessState, "uid=%d cmd=%s err=%v", uid, name, err)
	return cmd.ProcessState.ExitCode(), stdout.String(), stderr.String()
}

func mountOnDaemonWithCleanup(t *testing.T, d *hostDaemonInstance, diskID string, extraFlags ...string) (mountpoint string, stop func()) {
	t.Helper()
	mountpoint = newMountPointInRoot(t, d.mountRoot)
	args := []string{"mount", "--host-socket", d.sockPath, diskID, mountpoint}
	args = append(args, extraFlags...)
	runBowlSuccess(t, args...)
	waitForMount(t, mountpoint, "mountpoint %s did not appear in mountinfo", mountpoint)

	var once sync.Once
	stop = func() {
		once.Do(func() {
			if !isMounted(mountpoint) {
				return
			}
			runBowlSuccess(t, "umount", "--host-socket", d.sockPath, mountpoint)
			waitForUnmount(t, mountpoint, "mountpoint %s still present after bowl umount", mountpoint)
		})
	}
	t.Cleanup(func() {
		once.Do(func() {
			if !isMounted(mountpoint) {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), helperProcessTimeout)
			defer cancel()
			if err := exec.CommandContext(ctx, getBowlBin(), "umount", "--host-socket", d.sockPath, mountpoint).Run(); err != nil {
				_ = exec.CommandContext(ctx, getBowlBin(), "umount", "-f", "--host-socket", d.sockPath, mountpoint).Run()
			}
		})
	})
	return mountpoint, stop
}

func mountWithCleanup(t *testing.T, _, diskID string, extraFlags ...string) (mountpoint string, stop func()) {
	t.Helper()
	require.NotNil(t, sharedDaemon)
	return mountOnDaemonWithCleanup(t, sharedDaemon, diskID, extraFlags...)
}

func runBowlSuccess(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), helperProcessTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, getBowlBin(), args...)
	cmd.Env = append(os.Environ(), "BOWL_TOKEN="+testutil.GetStorageAuthToken())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "bowl %v failed: %s", args, string(out))
	return string(out)
}

func runBowlExpectExit(t *testing.T, wantCode int, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), helperProcessTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, getBowlBin(), args...)
	cmd.Env = append(os.Environ(), "BOWL_TOKEN="+testutil.GetStorageAuthToken())
	out, err := cmd.CombinedOutput()
	require.Error(t, err, "expected bowl %v to exit %d, got 0: %s", args, wantCode, string(out))
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, wantCode, exitErr.ExitCode(), "output: %s", string(out))
	return string(out)
}

func httpStatus(t *testing.T, method, targetURL string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, targetURL, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func deterministicPayload(tag string, size int) []byte {
	out := make([]byte, size)
	var blockIdx uint64
	seedPrefix := []byte(tag + ":")
	for off := 0; off < size; off += sha256.Size {
		var buf [128]byte
		n := copy(buf[:], seedPrefix)
		binary.BigEndian.PutUint64(buf[n:n+8], blockIdx)
		sum := sha256.Sum256(buf[:n+8])
		copy(out[off:], sum[:min(sha256.Size, size-off)])
		blockIdx++
	}
	return out
}
