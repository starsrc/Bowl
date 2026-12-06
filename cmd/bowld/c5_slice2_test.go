package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/api/storage"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
)

func TestC5Step34_35_Bowld_GivenStorageOnly_WhenCallingComputeAndVolumeContent_ThenServesVolumeContentAndRejectsCompute(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	const token = "bowld-storage-only-step34-token"
	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: token,
	})
	cfg.Compute.EnabledVal = false

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(5 * time.Second):
			t.Fatal("bowld did not stop cleanly")
		}
	})

	waitAdminReadyz(t, adminAddr)

	storageClient := storagev1connect.NewStorageServiceClient(&http.Client{Timeout: 2 * time.Second}, "http://"+pubAddr)
	createReq := connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "vc-storage-only-disk",
		MaxBytes: 16 << 20,
	})
	createReq.Header().Set("Authorization", "Bearer "+token)
	created, err := storageClient.CreateDisk(context.Background(), createReq)
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()

	httpCli := &http.Client{Timeout: 2 * time.Second}

	unauthVCReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/volumecontent/disks/"+diskID+"/branches/main", http.NoBody)
	require.NoError(t, err)
	unauthVCResp, err := httpCli.Do(unauthVCReq)
	require.NoError(t, err)
	require.NoError(t, unauthVCResp.Body.Close())
	require.Equal(t, http.StatusUnauthorized, unauthVCResp.StatusCode)

	authVCReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/volumecontent/disks/"+diskID+"/branches/main", http.NoBody)
	require.NoError(t, err)
	authVCReq.Header.Set("Authorization", "Bearer "+token)
	authVCResp, err := httpCli.Do(authVCReq)
	require.NoError(t, err)
	vcBody, err := io.ReadAll(authVCResp.Body)
	require.NoError(t, err)
	require.NoError(t, authVCResp.Body.Close())
	require.Equal(t, http.StatusOK, authVCResp.StatusCode)
	require.Contains(t, string(vcBody), `"entries":[]`)
	require.Equal(t, "nosniff", authVCResp.Header.Get("X-Content-Type-Options"))
	require.Equal(t, "sandbox", authVCResp.Header.Get("Content-Security-Policy"))

	sbVCReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/volumecontent/sandboxes/sb-1", http.NoBody)
	require.NoError(t, err)
	sbVCReq.Header.Set("Authorization", "Bearer "+token)
	sbVCResp, err := httpCli.Do(sbVCReq)
	require.NoError(t, err)
	sbVCBody, err := io.ReadAll(sbVCResp.Body)
	require.NoError(t, err)
	require.NoError(t, sbVCResp.Body.Close())
	require.Equal(t, http.StatusServiceUnavailable, sbVCResp.StatusCode)
	require.Contains(t, string(sbVCBody), "BOWL_COMPUTE_ENABLED")

	computeClient := computev1connect.NewComputeServiceClient(&http.Client{Timeout: 2 * time.Second}, "http://"+pubAddr)
	_, unauthCompErr := computeClient.ListSandboxes(context.Background(), connect.NewRequest(&computev1.ListSandboxesRequest{}))
	require.Error(t, unauthCompErr)
	require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(unauthCompErr))

	listReq := connect.NewRequest(&computev1.ListSandboxesRequest{})
	listReq.Header().Set("Authorization", "Bearer "+token)
	_, disabledErr := computeClient.ListSandboxes(context.Background(), listReq)
	require.Error(t, disabledErr)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(disabledErr))
	require.Contains(t, disabledErr.Error(), "BOWL_COMPUTE_ENABLED")
}

func TestC5Step34_35_Bowld_GivenComputeEnabled_WhenServing9000_ThenServesComputeRPCsAndZeroVMVolumeContentSandbox(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	const token = "bowld-compute-enabled-step35-token"
	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: token,
	})
	cfg.Compute = validBowldComputeConfig(t, "")
	stateDir := filepath.Join(cfg.Meta.DataDir(), config.DefaultComputeStateDirName)

	seedNode, err := disk.OpenNode(disk.NodeOptions{DataDir: cfg.Meta.DataDir()})
	require.NoError(t, err)
	wsDisk, err := seedNode.CreateDiskWithOptions(context.Background(), disk.CreateDiskOptions{
		Name:     "sb-zero-vm-ws",
		MaxBytes: 16 << 20,
		Kind:     disk.KindWorkspace,
	})
	require.NoError(t, err)
	wsDiskID := uuid.MustParse(wsDisk.DiskID)
	require.NoError(t, seedNode.WithDisk(context.Background(), wsDiskID, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(context.Background(), "main", disk.RootIno, "note.txt", disk.ModeRegular|0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(context.Background(), "main", f.Ino, 0, []byte("zero-vm-payload"))
		return wErr
	}))
	require.NoError(t, seedNode.Close(context.Background()))

	seedStore, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: cfg.Compute.UIDPoolStart(),
		UIDPoolEnd:   cfg.Compute.UIDPoolEnd(),
	})
	require.NoError(t, err)
	rec1, err := seedStore.ReserveSpawnIntent(context.Background(), computestore.SpawnIntentRequest{
		SandboxID:       "sb-zero-vm",
		WorkspaceDiskID: wsDiskID,
		WorkspaceBranch: "main",
	})
	require.NoError(t, err)
	_, err = seedStore.MarkStopped(context.Background(), rec1.SandboxInstanceUID)
	require.NoError(t, err)
	rec2, err := seedStore.ReserveSpawnIntent(context.Background(), computestore.SpawnIntentRequest{
		SandboxID:       "sb-zero-vm",
		WorkspaceDiskID: wsDiskID,
		WorkspaceBranch: "main",
	})
	require.NoError(t, err)
	_, err = seedStore.MarkStopped(context.Background(), rec2.SandboxInstanceUID)
	require.NoError(t, err)
	require.NoError(t, seedStore.Close())

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(5 * time.Second):
			t.Fatal("bowld did not stop cleanly")
		}
	})

	waitAdminReadyz(t, adminAddr)

	computeClient := computev1connect.NewComputeServiceClient(&http.Client{Timeout: 2 * time.Second}, "http://"+pubAddr)

	listDefaultReq := connect.NewRequest(&computev1.ListSandboxesRequest{})
	listDefaultReq.Header().Set("Authorization", "Bearer "+token)
	listDefaultResp, err := computeClient.ListSandboxes(context.Background(), listDefaultReq)
	require.NoError(t, err)
	require.Len(t, listDefaultResp.Msg.GetSandboxes(), 1)
	require.Equal(t, rec2.SandboxInstanceUID.String(), listDefaultResp.Msg.GetSandboxes()[0].GetSandboxInstanceUid())

	listAllReq := connect.NewRequest(&computev1.ListSandboxesRequest{IncludeAll: true})
	listAllReq.Header().Set("Authorization", "Bearer "+token)
	listAllResp, err := computeClient.ListSandboxes(context.Background(), listAllReq)
	require.NoError(t, err)
	require.Len(t, listAllResp.Msg.GetSandboxes(), 2)

	vcReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/volumecontent/sandboxes/sb-zero-vm/note.txt", http.NoBody)
	require.NoError(t, err)
	vcReq.Header.Set("Authorization", "Bearer "+token)
	vcResp, err := (&http.Client{Timeout: 2 * time.Second}).Do(vcReq)
	require.NoError(t, err)
	vcBody, err := io.ReadAll(vcResp.Body)
	require.NoError(t, err)
	require.NoError(t, vcResp.Body.Close())
	require.Equal(t, http.StatusOK, vcResp.StatusCode)
	require.Equal(t, "zero-vm-payload", string(vcBody))
	require.Equal(t, "nosniff", vcResp.Header.Get("X-Content-Type-Options"))
	require.Equal(t, "sandbox", vcResp.Header.Get("Content-Security-Policy"))
	require.Contains(t, vcResp.Header.Get("Content-Disposition"), "attachment")
}

func TestC5Step35_Bowld_GivenSlowHTTPShutdownConsuming70PercentBudget_WhenStopping_ThenVMTeardownGetsDedicatedUnstarvedBudget(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		AllowInsecureLoopbackDevVal: true,
	})
	cfg.ServerStopTimeout = 400 * time.Millisecond
	cfg.Compute = validBowldComputeConfig(t, "")

	reqEntered := make(chan struct{})
	releaseReq := make(chan struct{})
	t.Cleanup(func() { close(releaseReq) })

	var (
		mu             sync.Mutex
		vmStopRemain   time.Duration
		vmStopHasDeadl bool
	)

	hooks := shutdownObserverHooks{
		extraRoutes: []storage.ExtraRoute{
			{
				Pattern: "/test-slow-shutdown",
				Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					close(reqEntered)
					<-releaseReq
					w.WriteHeader(http.StatusOK)
				}),
			},
		},
		vmStopper: func(stopCtx context.Context) error {
			dl, ok := stopCtx.Deadline()
			mu.Lock()
			vmStopHasDeadl = ok
			if ok {
				vmStopRemain = time.Until(dl)
			}
			mu.Unlock()
			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	waitAdminReadyz(t, adminAddr)

	slowDone := make(chan struct{})
	go func() {
		defer close(slowDone)
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/test-slow-shutdown", http.NoBody)
		if reqErr != nil {
			return
		}
		resp, doErr := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if doErr == nil {
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-reqEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("slow HTTP handler was not entered")
	}

	cancel()

	select {
	case runErr := <-errCh:
		_ = runErr
	case <-time.After(5 * time.Second):
		t.Fatal("bowld did not finish shutdown")
	}

	mu.Lock()
	gotDeadl := vmStopHasDeadl
	gotRemain := vmStopRemain
	mu.Unlock()

	require.True(t, gotDeadl, "VM teardown must have a bounded deadline")
	require.Greater(t, gotRemain, 300*time.Millisecond,
		"VM teardown must receive a dedicated unstarved budget (>75%% of stopTimeout), not <=30%% leftover after 70%% HTTP shutdown; got %v",
		gotRemain,
	)
}
