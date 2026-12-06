//go:build linux

package compute_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	computeapi "github.com/starsrc/bowl/internal/api/compute"
	"github.com/starsrc/bowl/internal/api/storage"
	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/cli"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/sandbox"
)

func TestStep38_ComputeKVME2E_GivenRealFirecrackerHost_WhenBootingSandbox_ThenSupportsSudoDockerOverlay2AndLIFOShutdown(t *testing.T) {
	if _, err := os.Stat("/dev/kvm"); err != nil {
		t.Skipf("skipping Linux KVM Firecracker E2E: /dev/kvm unavailable (%v)", err)
	}
	if _, err := os.Stat("/dev/ublk-control"); err != nil {
		t.Skipf("skipping Linux KVM Firecracker E2E: /dev/ublk-control unavailable (%v)", err)
	}

	fcBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_FIRECRACKER_BIN"))
	jailerBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_JAILER_BIN"))
	kernelPath := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_KERNEL_PATH"))
	baseEROFS := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_BASE_EROFS_PATH"))
	if fcBin == "" || jailerBin == "" || kernelPath == "" || baseEROFS == "" {
		t.Skip("skipping Linux KVM Firecracker E2E: set BOWL_COMPUTE_FIRECRACKER_BIN, BOWL_COMPUTE_JAILER_BIN, BOWL_COMPUTE_KERNEL_PATH, and BOWL_COMPUTE_BASE_EROFS_PATH")
	}

	if _, statErr := os.Stat(jailerBin); statErr != nil {
		t.Skipf("skipping Linux KVM Firecracker E2E: jailer unavailable (%v)", statErr)
	}
	if _, statErr := os.Stat(kernelPath); statErr != nil {
		t.Skipf("skipping Linux KVM Firecracker E2E: kernel unavailable (%v)", statErr)
	}
	if _, statErr := os.Stat(baseEROFS); statErr != nil {
		t.Skipf("skipping Linux KVM Firecracker E2E: base EROFS unavailable (%v)", statErr)
	}

	_, preflightErr := firecracker.RunPreflight(context.Background(), firecracker.PreflightRequest{
		FirecrackerBin:    fcBin,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
	}, firecracker.DefaultHostProbe())
	if preflightErr != nil {
		t.Skipf("skipping Linux KVM Firecracker E2E: host preflight failed (%v)", preflightErr)
	}

	const bearerToken = "kvm-e2e-token"
	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(tmpDir, "node"),
		Logger:  logger,
	})
	require.NoError(t, err)

	blkMgr := blk.NewManager(node, logger)

	computeStore, err := computestore.Open(computestore.Options{
		Dir:          filepath.Join(tmpDir, "compute"),
		UIDPoolStart: 110000,
		UIDPoolEnd:   110010,
	})
	require.NoError(t, err)

	chrootBase := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_CHROOT_BASE_DIR"))
	if chrootBase == "" {
		chrootBase = filepath.Join(tmpDir, "jailer")
	}

	mgr, err := sandbox.NewManager(sandbox.ManagerOptions{
		Node:              node,
		BlkManager:        blkMgr,
		ComputeStore:      computeStore,
		FirecrackerBin:    fcBin,
		JailerBin:         jailerBin,
		KernelPath:        kernelPath,
		BaseEROFSPath:     baseEROFS,
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		DefaultVCPUs:      2,
		DefaultMemMiB:     512,
		Logger:            logger,
	})
	require.NoError(t, err)

	authCfg := config.AuthConfig{TokenVal: bearerToken}
	computeSrv, err := computeapi.New(computeapi.Params{
		Backend:      mgr,
		Auth:         authCfg,
		ReadMaxBytes: 128 << 10,
		Logger:       logger,
	})
	require.NoError(t, err)
	computePattern, computeHandler := computeSrv.HTTPHandler()

	storageSrv, err := storage.New(storage.Params{
		Config: config.ServerConfig{ServerHost: "127.0.0.1", ServerPort: 0},
		Auth:   authCfg,
		Node:   node,
		Logger: logger,
		SandboxResolver: storage.SandboxWorkspaceResolverFunc(func(ctx context.Context, sandboxID string) (storage.SandboxWorkspace, error) {
			info, gErr := mgr.GetSandbox(ctx, sandboxID)
			if gErr != nil {
				if errors.Is(gErr, sandbox.ErrNotFound) {
					return storage.SandboxWorkspace{}, storage.ErrSandboxNotFound
				}
				return storage.SandboxWorkspace{}, gErr
			}
			return storage.SandboxWorkspace{
				DiskID: info.WorkspaceDiskID,
				Branch: info.WorkspaceBranch,
			}, nil
		}),
		ExtraRoutes: []storage.ExtraRoute{
			{
				Pattern:        computePattern,
				Handler:        computeHandler,
				ExemptMaxBytes: true,
			},
		},
	})
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	endpoint := "http://" + ln.Addr().String()
	httpSrv := storageSrv.HTTPServer()
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = httpSrv.Serve(ln)
	}()

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(stopCtx)
		<-serveDone
		_ = mgr.StopAll(stopCtx)
		_ = blkMgr.DetachAll(stopCtx)
		_ = computeStore.Close()
		_ = node.Close(stopCtx)
	})

	var stdout, stderr bytes.Buffer
	code := cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "create", "sb-kvm-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "create failed: stderr=%s", stderr.String())

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "exec", "sb-kvm-1", "--", "sudo", "id", "-u"}, &stdout, &stderr)
	require.Equal(t, 0, code, "sudo failed: stderr=%s", stderr.String())
	require.Equal(t, "0", strings.TrimSpace(stdout.String()))

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "exec", "sb-kvm-1", "--", "sh", "-c", "docker info --format '{{.Driver}}'"}, &stdout, &stderr)
	require.Equal(t, 0, code, "docker overlay2 check failed: stderr=%s", stderr.String())
	require.Equal(t, "overlay2", strings.TrimSpace(stdout.String()))

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "stop", "sb-kvm-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stop failed: stderr=%s", stderr.String())

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "rm", "sb-kvm-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "rm failed: stderr=%s", stderr.String())
}
