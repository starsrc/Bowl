//go:build e2e

package e2e_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/rpc"
	"github.com/starsrc/bowl/test/e2e/testutil"
)

const (
	storageBuildTimeout     = 5 * time.Minute
	storageLifecycleTimeout = 90 * time.Second
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func buildStorageBinary(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "bowld")
	ctx, cancel := context.WithTimeout(context.Background(), storageBuildTimeout)
	defer cancel()
	build := exec.CommandContext(ctx, "go", "-C", "../..", "build", "-o", binary, "./cmd/bowld")
	build.Env = append(os.Environ(), "GOWORK=off")
	output, err := build.CombinedOutput()
	require.NoError(t, ctx.Err(), "building bowld timed out: %s", output)
	require.NoError(t, err, "building bowld failed: %s", output)
	return binary
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	tcpAddr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	port := tcpAddr.Port
	require.NoError(t, listener.Close())
	return port
}

func freeTCPPortPair(t *testing.T) (pubPort, adminPort int) {
	t.Helper()
	pubListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	adminListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	pubAddr, pubOK := pubListener.Addr().(*net.TCPAddr)
	require.True(t, pubOK)
	adminAddr, adminOK := adminListener.Addr().(*net.TCPAddr)
	require.True(t, adminOK)
	pubPort, adminPort = pubAddr.Port, adminAddr.Port
	require.NoError(t, pubListener.Close())
	require.NoError(t, adminListener.Close())
	return pubPort, adminPort
}

func cleanStorageBaseEnv() []string {
	strippedPrefixes := []string{
		"BOWL_AUTH_TOKEN=",
		"STORAGE_AUTH_TOKEN=",
		"BOWL_TLS_",
		"BOWL_ALLOW_INSECURE_LOOPBACK_DEV=",
		"ADMIN_METRICS_TOKEN=",
		"STORAGE_ADMIN_METRICS_TOKEN=",
		"ADMIN_ENABLE_PPROF=",
		"STORAGE_ADMIN_ENABLE_PPROF=",
		"PPROF_ENABLED=",
	}
	raw := os.Environ()
	filtered := make([]string, 0, len(raw)+1)
	for _, entry := range raw {
		skip := false
		for _, prefix := range strippedPrefixes {
			if strings.HasPrefix(entry, prefix) {
				skip = true
				break
			}
		}
		if !skip {
			filtered = append(filtered, entry)
		}
	}
	return append(filtered, "OTEL_ENABLED=false")
}

func storageProcessEnv(publicPort, internalPort int, dataDir string, extra ...string) []string {
	base := []string{
		"SERVER_HOST=127.0.0.1",
		"SERVER_PORT=" + strconv.Itoa(publicPort),
		"INTERNAL_SERVER_HOST=127.0.0.1",
		"INTERNAL_SERVER_PORT=" + strconv.Itoa(internalPort),
		"STORAGE_DATA_DIR=" + dataDir,
		"BOWL_AUTH_TOKEN=" + testutil.GetStorageAuthToken(),
	}
	return append(base, extra...)
}

func runStorageProcessExpectFailure(t *testing.T, binary string, env []string, args ...string) (exitCode int, out string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = append(cleanStorageBaseEnv(), env...)
	output, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err(), "storage-service did not exit within timeout: %s", output)
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "storage-service must exit with non-zero status: %s", output)
	return exitErr.ExitCode(), string(output)
}

func startStorageDaemon(t *testing.T, binary, dataDir string) (pubURL, adminURL, wsAddr string, logs *syncBuffer, stopAndWait func() int) {
	t.Helper()
	pubPort, adminPort := freeTCPPortPair(t)
	wsPort := freeTCPPort(t)
	wsAddr = "tcp://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(wsPort))
	ctx, cancel := context.WithTimeout(context.Background(), storageLifecycleTimeout)
	t.Cleanup(cancel)

	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = append(
		cleanStorageBaseEnv(),
		storageProcessEnv(
			pubPort,
			adminPort,
			dataDir,
			"STORAGE_WSCHAN_ADDR="+wsAddr,
			"STORAGE_WSCHAN_TOKEN_SECRET="+testutil.DefaultWSChanTokenSecret,
			"METRICS_ENABLED=true",
			"LOG_FORMAT=json",
			"LOG_LEVEL=info",
			"LOG_CONNECT_MESSAGE=handled rpc",
		)...,
	)
	logs = &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	pubURL = "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminURL = "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))
	readyBody := waitHTTPStatus(t, adminURL+"/readyz", http.StatusOK)
	require.Contains(t, readyBody, `"storage":"ok"`, "admin /readyz must report storage ready")

	stopAndWait = func() int {
		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		require.NoError(t, cmd.Wait(), "SIGTERM must trigger graceful zero-exit shutdown: %s", logs.String())
		return cmd.ProcessState.ExitCode()
	}
	return pubURL, adminURL, wsAddr, logs, stopAndWait
}

func waitHTTPStatus(t *testing.T, rawURL string, wantStatus int) string {
	t.Helper()
	httpClient := &http.Client{Timeout: time.Second}
	var bodyText string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, http.NoBody)
		require.NoError(c, reqErr)
		resp, doErr := httpClient.Do(req)
		require.NoError(c, doErr)
		defer func() { _ = resp.Body.Close() }()
		raw, readErr := io.ReadAll(resp.Body)
		require.NoError(c, readErr)
		require.Equal(c, wantStatus, resp.StatusCode)
		bodyText = string(raw)
	}, 30*time.Second, 25*time.Millisecond, "waiting for %s status %d timed out", rawURL, wantStatus)
	return bodyText
}

func getHTTPStatusAndBodyWithHeaders(t *testing.T, rawURL string, headers http.Header, wantStatus int) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, http.NoBody)
	require.NoError(t, reqErr)
	for k, vals := range headers {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	resp, doErr := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	require.NoError(t, doErr)
	defer func() { _ = resp.Body.Close() }()
	raw, readErr := io.ReadAll(resp.Body)
	require.NoError(t, readErr)
	require.Equal(t, wantStatus, resp.StatusCode, "GET %s status mismatch: want=%d got=%d body=%s", rawURL, wantStatus, resp.StatusCode, string(raw))
	return string(raw)
}

func getHTTPStatusAndBody(t *testing.T, rawURL string, wantStatus int) string {
	t.Helper()
	return getHTTPStatusAndBodyWithHeaders(t, rawURL, nil, wantStatus)
}

func TestStorageProcess_RejectsInvalidStartupConfig(t *testing.T) {
	binary := buildStorageBinary(t)

	t.Run("port already in use", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close() })
		tcpAddr, ok := listener.Addr().(*net.TCPAddr)
		require.True(t, ok)
		adminPort := freeTCPPort(t)
		exitCode, output := runStorageProcessExpectFailure(t, binary, storageProcessEnv(tcpAddr.Port, adminPort, t.TempDir()))
		require.NotZero(t, exitCode, "port conflict must exit non-zero: %s", output)
		require.Contains(t, output, "address already in use")
	})

	t.Run("unwritable data dir", func(t *testing.T) {
		pubPort, adminPort := freeTCPPortPair(t)
		filePath := filepath.Join(t.TempDir(), "not-a-dir")
		require.NoError(t, os.WriteFile(filePath, []byte("block"), 0o600))
		exitCode, output := runStorageProcessExpectFailure(t, binary, storageProcessEnv(pubPort, adminPort, filePath))
		require.NotZero(t, exitCode, "unwritable STORAGE_DATA_DIR must exit non-zero: %s", output)
	})
}

func TestStorageProcess_DualPortAdminAndRestartRecovery(t *testing.T) {
	binary := buildStorageBinary(t)
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), storageLifecycleTimeout)
	defer cancel()

	pubURL1, adminURL1, wsAddr1, logs1, stop1 := startStorageDaemon(t, binary, dataDir)

	healthBody := getHTTPStatusAndBody(t, adminURL1+"/healthz", http.StatusOK)
	require.Contains(t, healthBody, `"status":"ok"`)
	readyBody := getHTTPStatusAndBody(t, adminURL1+"/readyz", http.StatusOK)
	require.Contains(t, readyBody, `"storage":"ok"`)
	_ = getHTTPStatusAndBody(t, adminURL1+"/debug/pprof/cmdline", http.StatusNotFound)

	_ = getHTTPStatusAndBody(t, pubURL1+"/healthz", http.StatusNotFound)
	_ = getHTTPStatusAndBody(t, pubURL1+"/readyz", http.StatusNotFound)
	_ = getHTTPStatusAndBody(t, pubURL1+"/metrics", http.StatusNotFound)
	_ = getHTTPStatusAndBody(t, pubURL1+"/debug/pprof/cmdline", http.StatusNotFound)

	client1 := testutil.NewStorageClientAt(pubURL1)
	created, err := client1.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "process-recovery-disk",
		MaxBytes: 4 * 1024 * 1024,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()
	require.Equal(t, testutil.DefaultBranch, created.Msg.GetDisk().GetDefaultBranch())
	t.Cleanup(func() {
		cleanupCtx, stopCleanup := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCleanup()
		cleanupClient := testutil.NewStorageClient()
		_, _ = cleanupClient.EvictMounts(cleanupCtx, connect.NewRequest(&storagev1.EvictMountsRequest{DiskId: diskID}))
		_, _ = cleanupClient.DeleteDisk(cleanupCtx, connect.NewRequest(&storagev1.DeleteDiskRequest{DiskId: diskID}))
	})

	diskDir := filepath.Join(dataDir, "disks", diskID)
	dirInfo, statErr := os.Stat(diskDir)
	require.NoError(t, statErr)
	require.True(t, dirInfo.IsDir())

	const tracedReqID = "e2e-req-trace-42"
	tracedMount := connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
	})
	tracedMount.Header().Set("X-Request-Id", tracedReqID)
	mount1, err := client1.MountBranch(ctx, tracedMount)
	require.NoError(t, err)
	epoch1 := mount1.Msg.GetEpoch()
	require.Positive(t, epoch1)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Contains(c, logs1.String(), `"request_id":"`+tracedReqID+`"`)
	}, 5*time.Second, 15*time.Millisecond, "structured stdout logs must carry inbound X-Request-Id")

	_, err = client1.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mount1.Msg.GetMountId(),
	}))
	require.NoError(t, err)

	ws1 := testutil.OpenWSChanAt(ctx, t, wsAddr1, testutil.DefaultWSChanTokenSecret, diskID, testutil.DefaultBranch, false, false)
	wsEpoch := ws1.Mount.Mount.WriterEpoch
	require.Equal(t, epoch1+1, wsEpoch)

	fileInode, err := ws1.Client.Create(ctx, disk.RootIno, "persisted.bin", 0o100644, 0, 0)
	require.NoError(t, err)
	fileIno := fileInode.Ino

	persistedPayload := []byte("persisted-across-sigterm")
	_, _, err = ws1.Client.WriteWithOptions(ctx, fileIno, 0, persistedPayload, disk.WriteOptions{})
	require.NoError(t, err)

	require.NoError(t, ws1.Close(ctx))

	commitResp, err := client1.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  testutil.DefaultBranch,
		Message: "pre-restart-commit",
	}))
	require.NoError(t, err)
	preRestartCommitID := commitResp.Msg.GetCommit().GetCommitId()

	forkResp, err := client1.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "feat",
	}))
	require.NoError(t, err)
	require.Equal(t, preRestartCommitID, forkResp.Msg.GetBranch().GetHeadCommitId())

	mount2, err := client1.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
		Force:  true,
	}))
	require.NoError(t, err)
	epoch2 := mount2.Msg.GetEpoch()
	require.Equal(t, wsEpoch+1, epoch2)

	_, err = client1.RenewMount(ctx, connect.NewRequest(&storagev1.RenewMountRequest{
		DiskId:   diskID,
		Branch:   testutil.DefaultBranch,
		MountId:  mount1.Msg.GetMountId(),
		ReadOnly: false,
		Epoch:    epoch1,
	}))
	testutil.RequireConnectError(t, err, connect.CodeFailedPrecondition, "EBUSY")

	metricsBody := getHTTPStatusAndBody(t, adminURL1+"/metrics", http.StatusOK)
	require.Contains(t, metricsBody, "bowl_storage_disks_loaded")
	require.Contains(t, metricsBody, "bowl_storage_logical_bytes")
	require.Contains(t, metricsBody, "rpc_server_call_duration")
	require.Regexp(t, `(?m)^rpc_server_call_duration[^\n]*rpc_error_reason="EBUSY"`, metricsBody)
	require.NotContains(t, metricsBody, diskID, "high-cardinality disk_id must not leak into Prometheus metrics")
	require.NotContains(t, metricsBody, "disk_id=")
	require.NotContains(t, metricsBody, "bowl_disk_id=")
	require.NotContains(t, metricsBody, "bowl_ino=")

	require.Zero(t, stop1())

	pubURL2, _, _, _, stop2 := startStorageDaemon(t, binary, dataDir)
	client2 := testutil.NewStorageClientAt(pubURL2)

	gotAfterRestart, err := client2.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, testutil.DefaultBranch, gotAfterRestart.Msg.GetDisk().GetDefaultBranch())
	require.GreaterOrEqual(t, gotAfterRestart.Msg.GetDisk().GetUsedBytes(), uint64(len(persistedPayload)))

	readMainAfterRestart, err := client2.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
		Ino:    fileIno,
		Size:   uint32(len(persistedPayload)),
	}))
	require.NoError(t, err)
	require.Equal(t, persistedPayload, readMainAfterRestart.Msg.GetData())
	require.True(t, readMainAfterRestart.Msg.GetEof())

	readFeatAfterRestart, err := client2.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
		DiskId: diskID,
		Branch: "feat",
		Ino:    fileIno,
		Size:   uint32(len(persistedPayload)),
	}))
	require.NoError(t, err)
	require.Equal(t, persistedPayload, readFeatAfterRestart.Msg.GetData())
	require.True(t, readFeatAfterRestart.Msg.GetEof())

	branchesAfterRestart, err := client2.ListBranches(ctx, connect.NewRequest(&storagev1.ListBranchesRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Len(t, branchesAfterRestart.Msg.GetBranches(), 2)
	require.True(t, slices.ContainsFunc(branchesAfterRestart.Msg.GetBranches(), func(b *storagev1.Branch) bool {
		return b.GetName() == "feat" && b.GetHeadCommitId() == preRestartCommitID
	}))

	commitsAfterRestart, err := client2.ListCommits(ctx, connect.NewRequest(&storagev1.ListCommitsRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(commitsAfterRestart.Msg.GetCommits(), func(c *storagev1.Commit) bool {
		return c.GetCommitId() == preRestartCommitID && c.GetMessage() == "pre-restart-commit"
	}))

	_, err = client2.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
	}))
	testutil.RequireConnectError(t, err, connect.CodeAborted, "EBUSY")

	mount3, err := client2.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
		Force:  true,
	}))
	require.NoError(t, err)
	require.Equal(t, epoch2+1, mount3.Msg.GetEpoch(), "writer epoch must increment from persisted epoch after restart")

	_, err = client2.DeleteDisk(ctx, connect.NewRequest(&storagev1.DeleteDiskRequest{DiskId: diskID}))
	testutil.RequireConnectError(t, err, connect.CodeAborted, "EBUSY")

	_, err = client2.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mount3.Msg.GetMountId(),
	}))
	require.NoError(t, err)

	_, err = client2.DeleteDisk(ctx, connect.NewRequest(&storagev1.DeleteDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	_, deletedStatErr := os.Stat(diskDir)
	require.ErrorIs(t, deletedStatErr, os.ErrNotExist, "DeleteDisk must remove physical disk directory")

	_, err = client2.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	testutil.RequireConnectError(t, err, connect.CodeNotFound, "ENOENT")
	require.Zero(t, stop2())
}

func TestC2Step13And14_StorageProcess_AuthFailClosedBearerAndTieredAdmin(t *testing.T) {
	binary := buildStorageBinary(t)

	t.Run("fails_closed_without_auth_or_dev_opt_out", func(t *testing.T) {
		pubPort, adminPort := freeTCPPortPair(t)
		exitCode, out := runStorageProcessExpectFailure(t, binary, []string{
			"SERVER_HOST=0.0.0.0",
			"SERVER_PORT=" + strconv.Itoa(pubPort),
			"INTERNAL_SERVER_HOST=127.0.0.1",
			"INTERNAL_SERVER_PORT=" + strconv.Itoa(adminPort),
			"STORAGE_DATA_DIR=" + t.TempDir(),
		})
		require.NotZero(t, exitCode)
		require.Contains(t, out, "control-plane auth required")
	})

	t.Run("rejects_allow_insecure_loopback_dev_flag_on_non_loopback_host", func(t *testing.T) {
		pubPort, adminPort := freeTCPPortPair(t)
		exitCode, out := runStorageProcessExpectFailure(t, binary, []string{
			"SERVER_HOST=0.0.0.0",
			"SERVER_PORT=" + strconv.Itoa(pubPort),
			"INTERNAL_SERVER_HOST=127.0.0.1",
			"INTERNAL_SERVER_PORT=" + strconv.Itoa(adminPort),
			"STORAGE_DATA_DIR=" + t.TempDir(),
		}, "serve", "--allow-insecure-loopback-dev")
		require.NotZero(t, exitCode)
		require.Contains(t, out, "loopback")
	})

	t.Run("allows_insecure_loopback_dev_flag_on_loopback_host", func(t *testing.T) {
		pubPort, adminPort := freeTCPPortPair(t)
		ctx, cancel := context.WithTimeout(context.Background(), storageLifecycleTimeout)
		t.Cleanup(cancel)

		cmd := exec.CommandContext(ctx, binary, "serve", "--allow-insecure-loopback-dev")
		cmd.Env = append(cleanStorageBaseEnv(),
			"SERVER_HOST=127.0.0.1",
			"SERVER_PORT="+strconv.Itoa(pubPort),
			"INTERNAL_SERVER_HOST=127.0.0.1",
			"INTERNAL_SERVER_PORT="+strconv.Itoa(adminPort),
			"STORAGE_DATA_DIR="+t.TempDir(),
		)
		logs := &syncBuffer{}
		cmd.Stdout = logs
		cmd.Stderr = logs
		require.NoError(t, cmd.Start())
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})

		pubURL := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
		adminURL := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))
		_ = waitHTTPStatus(t, adminURL+"/readyz", http.StatusOK)

		unauthClient := testutil.NewUnauthenticatedStorageClientAt(pubURL)
		_, err := unauthClient.ListDisks(ctx, connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 5}))
		require.NoError(t, err)

		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		require.NoError(t, cmd.Wait(), "logs=%s", logs.String())
	})

	t.Run("enforces_bearer_token_on_control_plane_and_tiered_admin_routes", func(t *testing.T) {
		pubPort, adminPort := freeTCPPortPair(t)
		ctx, cancel := context.WithTimeout(context.Background(), storageLifecycleTimeout)
		t.Cleanup(cancel)

		const (
			controlToken = "e2e-control-secret-token"
			adminToken   = "e2e-admin-metrics-secret"
		)

		cmd := exec.CommandContext(ctx, binary, "serve", "--storage-only")
		cmd.Env = append(cleanStorageBaseEnv(),
			"SERVER_HOST=127.0.0.1",
			"SERVER_PORT="+strconv.Itoa(pubPort),
			"INTERNAL_SERVER_HOST=127.0.0.1",
			"INTERNAL_SERVER_PORT="+strconv.Itoa(adminPort),
			"STORAGE_DATA_DIR="+t.TempDir(),
			"BOWL_AUTH_TOKEN="+controlToken,
			"ADMIN_METRICS_TOKEN="+adminToken,
			"ADMIN_ENABLE_PPROF=true",
			"METRICS_ENABLED=true",
		)
		logs := &syncBuffer{}
		cmd.Stdout = logs
		cmd.Stderr = logs
		require.NoError(t, cmd.Start())
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})

		pubURL := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
		adminURL := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))
		_ = waitHTTPStatus(t, adminURL+"/readyz", http.StatusOK)

		unauthClient := testutil.NewUnauthenticatedStorageClientAt(pubURL)
		_, err := unauthClient.ListDisks(ctx, connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 5}))
		require.Error(t, err)
		require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(err))

		wrongClient := testutil.NewStorageClientWithToken(pubURL, "wrong-secret")
		_, err = wrongClient.ListDisks(ctx, connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 5}))
		require.Error(t, err)
		require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(err))

		rpcClient, err := rpc.NewClientFromConfig(rpc.ClientConfig{
			Endpoint: pubURL,
			Token:    controlToken,
		})
		require.NoError(t, err)
		_, err = rpcClient.ListDisks(ctx, connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 5}))
		require.NoError(t, err)

		_ = getHTTPStatusAndBody(t, adminURL+"/healthz", http.StatusOK)
		_ = getHTTPStatusAndBody(t, adminURL+"/readyz", http.StatusOK)
		_ = getHTTPStatusAndBody(t, adminURL+"/metrics", http.StatusUnauthorized)
		_ = getHTTPStatusAndBody(t, adminURL+"/debug/pprof/cmdline", http.StatusUnauthorized)

		wrongAdminHeader := http.Header{"Authorization": []string{"Bearer wrong-admin"}}
		_ = getHTTPStatusAndBodyWithHeaders(t, adminURL+"/metrics", wrongAdminHeader, http.StatusUnauthorized)
		_ = getHTTPStatusAndBodyWithHeaders(t, adminURL+"/debug/pprof/cmdline", wrongAdminHeader, http.StatusUnauthorized)

		validAdminHeader := http.Header{"Authorization": []string{"Bearer " + adminToken}}
		metricsBody := getHTTPStatusAndBodyWithHeaders(t, adminURL+"/metrics", validAdminHeader, http.StatusOK)
		require.Contains(t, metricsBody, "bowl_storage_disks_loaded")
		_ = getHTTPStatusAndBodyWithHeaders(t, adminURL+"/debug/pprof/cmdline", validAdminHeader, http.StatusOK)

		require.NotContains(t, logs.String(), controlToken)
		require.NotContains(t, logs.String(), adminToken)

		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		require.NoError(t, cmd.Wait(), "logs=%s", logs.String())
	})
}
