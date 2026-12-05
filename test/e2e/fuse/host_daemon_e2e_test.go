//go:build e2e && linux

package e2e_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/hostuds"
)

func TestHostDaemonE2E_UDSContractSecurityFlagsAndTCPIsolation(t *testing.T) {
	d := startIsolatedHostDaemon(t)
	client := newTestStorageClientFor(t, d.endpoint)
	diskID := createTestDisk(t, client).GetDiskId()

	fi, err := os.Lstat(d.sockPath)
	require.NoError(t, err)
	require.NotZero(t, fi.Mode()&os.ModeSocket)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())

	for _, method := range []string{http.MethodGet, http.MethodPost} {
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.endpoint+hostuds.PathMounts))
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.endpoint+hostuds.PathUnmount))
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.adminURL+hostuds.PathMounts))
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.adminURL+hostuds.PathUnmount))
	}

	outsideDir := t.TempDir()
	outsideOut := runBowlExpectExit(t, 1, "mount", "--host-socket", d.sockPath, diskID, outsideDir)
	require.Contains(t, outsideOut, "permission denied")

	symlinkMP := filepath.Join(d.mountRoot, "symlink-escape")
	require.NoError(t, os.Symlink(outsideDir, symlinkMP))
	symlinkOut := runBowlExpectExit(t, 1, "mount", "--host-socket", d.sockPath, diskID, symlinkMP)
	require.Contains(t, symlinkOut, "symlink")

	untrackedMP := newMountPointInRoot(t, d.mountRoot)
	untrackedOut := runBowlExpectExit(t, 1, "umount", "--host-socket", d.sockPath, untrackedMP)
	require.Contains(t, untrackedOut, "not an active bowl mount")

	for _, badArgs := range [][]string{
		{"mount", "--host-socket", d.sockPath, diskID, untrackedMP, "--mode", "staged"},
		{"mount", "--host-socket", d.sockPath, diskID, untrackedMP, "--mode", "sync"},
		{"mount", "--host-socket", d.sockPath, diskID, untrackedMP, "--stage-size", "16MiB"},
		{"mount", "--host-socket", d.sockPath, diskID, untrackedMP, "--stage-dir", "/tmp"},
		{"mount", "--host-socket", d.sockPath, diskID, untrackedMP, "--unmount-timeout", "10s"},
		{"mount", "--host-socket", d.sockPath, diskID, untrackedMP, "-f"},
	} {
		out := runBowlExpectExit(t, 2, badArgs...)
		require.Contains(t, out, "removed")
	}

	allowOtherMP := newMountPointInRoot(t, d.mountRoot)
	allowOtherOut := runBowlExpectExit(t, 1, "mount", "--host-socket", d.sockPath, diskID, allowOtherMP, "--allow-other")
	require.Contains(t, allowOtherOut, "allow_other")

	mpRW, stopRW := mountOnDaemonWithCleanup(t, d, diskID, "--mode", "rw")
	hostMountInfo := mountInfoLineFor(t, mpRW)
	require.NotEmpty(t, hostMountInfo)
	require.Contains(t, hostMountInfo, "nosuid")
	require.Contains(t, hostMountInfo, "nodev")
	require.Contains(t, hostMountInfo, "noexec")
	binBytes, err := os.ReadFile(getBowlBin())
	require.NoError(t, err)
	noexecBin := filepath.Join(mpRW, "host-noexec-bin")
	require.NoError(t, os.WriteFile(noexecBin, binBytes, 0o755))
	_, noexecErr := exec.Command(noexecBin, "version").CombinedOutput()
	require.ErrorIs(t, noexecErr, syscall.EACCES, "host FUSE mount must reject direct binary execution with EACCES")
	require.NoError(t, os.WriteFile(filepath.Join(mpRW, "hello.txt"), []byte("via-uds-rw"), 0o644))
	statsOut := runBowlSuccess(t, "stats", mpRW)
	require.Contains(t, statsOut, "vfs.write_bytes:")
	require.Contains(t, statsOut, "op.lookup:")
	umountOut := runBowlSuccess(t, "umount", "--host-socket", d.sockPath, mpRW)
	require.Contains(t, umountOut, "Flushing local writes")
	require.NotContains(t, umountOut, "Syncing to cloud")
	stopRW()

	mpDIO, stopDIO := mountOnDaemonWithCleanup(t, d, diskID, "--mode", "rw", "--direct-io")
	got, err := os.ReadFile(filepath.Join(mpDIO, "hello.txt"))
	require.NoError(t, err)
	require.Equal(t, "via-uds-rw", string(got))
	stopDIO()

	mpRO, stopRO := mountOnDaemonWithCleanup(t, d, diskID, "--mode", "ro")
	gotRO, err := os.ReadFile(filepath.Join(mpRO, "hello.txt"))
	require.NoError(t, err)
	require.Equal(t, "via-uds-rw", string(gotRO))
	require.ErrorIs(t, os.WriteFile(filepath.Join(mpRO, "deny.txt"), []byte("no"), 0o644), syscall.EROFS)
	stopRO()

	t.Run("SO_PEERCRED_RejectsNonDaemonUIDEvenWhenSocketModeRelaxed", func(t *testing.T) {
		require.NoError(t, os.Chmod(d.sockPath, 0o666))
		code, _, errStr := runAs(t, 65534, 65534, getBowlBin(), "mount", "--host-socket", d.sockPath, diskID, untrackedMP)
		require.Equal(t, 1, code)
		require.Contains(t, errStr, "not authorized")
	})
}

func TestHostDaemonE2E_MultiMountForcePreemptionCommitAndSIGTERMDrain(t *testing.T) {
	d := startIsolatedHostDaemon(t)
	client := newTestStorageClientFor(t, d.endpoint)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	created, err := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     fmt.Sprintf("e2e-sigterm-%d", time.Now().UnixNano()),
		MaxBytes: 10 * 1024 * 1024 * 1024,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()

	mpRW1, stopRW1 := mountOnDaemonWithCleanup(t, d, diskID, "--mode", "rw", "--direct-io")
	require.NoError(t, os.WriteFile(filepath.Join(mpRW1, "seed.txt"), []byte("from-rw1"), 0o644))

	mpRO1, stopRO1 := mountOnDaemonWithCleanup(t, d, diskID, "--mode", "ro")
	mpRO2, stopRO2 := mountOnDaemonWithCleanup(t, d, diskID, "--mode", "ro")
	for _, roMP := range []string{mpRO1, mpRO2} {
		got, readErr := os.ReadFile(filepath.Join(roMP, "seed.txt"))
		require.NoError(t, readErr)
		require.Equal(t, "from-rw1", string(got))
	}

	conflictMP := newMountPointInRoot(t, d.mountRoot)
	conflictOut := runBowlExpectExit(t, 1, "mount", "--host-socket", d.sockPath, diskID, conflictMP)
	require.Contains(t, conflictOut, "--force")

	fOld, err := os.OpenFile(filepath.Join(mpRW1, "fenced.txt"), os.O_CREATE|os.O_RDWR, 0o644)
	require.NoError(t, err)
	_, err = fOld.WriteString("before-preempt")
	require.NoError(t, err)

	mpRW2, stopRW2 := mountOnDaemonWithCleanup(t, d, diskID, "--mode", "rw", "--force")
	_, writeErr := fOld.WriteString("after-preempt")
	require.ErrorIs(t, writeErr, syscall.EBUSY)
	_ = fOld.Close()

	stopRW1()
	stopRO1()
	stopRO2()

	wantPayload := deterministicPayload("commit-after-umount", 256*1024)
	require.NoError(t, os.WriteFile(filepath.Join(mpRW2, "durable.bin"), wantPayload, 0o644))
	stopRW2()

	runBowlSuccess(t, "commit", "create", "-d", diskID, "--branch", "main", "--endpoint", d.endpoint, "-m", "after-umount", "-q")

	mpVerify, stopVerify := mountOnDaemonWithCleanup(t, d, diskID, "--mode", "ro")
	gotPayload, err := os.ReadFile(filepath.Join(mpVerify, "durable.bin"))
	require.NoError(t, err)
	require.Equal(t, wantPayload, gotPayload)
	stopVerify()

	mpShutdown := newMountPointInRoot(t, d.mountRoot)
	runBowlSuccess(t, "mount", "--host-socket", d.sockPath, diskID, mpShutdown)
	waitForMount(t, mpShutdown)
	require.NoError(t, os.WriteFile(filepath.Join(mpShutdown, "sigterm-drain.txt"), []byte("survived-sigterm"), 0o644))

	require.NoError(t, d.stopGracefully(), "storage-service SIGTERM LIFO shutdown failed: %s", d.stderr.String())
	waitForUnmount(t, mpShutdown, "storage-service SIGTERM must cleanly unmount active VFS mounts")
}

func TestHostDaemonE2E_Issue194_WriteRead1200AndReadDirPlus2000MultiLayer(t *testing.T) {
	client := newTestStorageClient(t)
	endpoint := getStorageEndpoint()

	t.Run("Issue194_1200xWriteRead540BZeroFailures", func(t *testing.T) {
		diskID := createTestDisk(t, client).GetDiskId()
		mp, stop := mountWithCleanup(t, endpoint, diskID)
		defer stop()

		const (
			totalIters  = 1200
			payloadSize = 540
		)
		samePath := filepath.Join(mp, "overwrite.bin")
		for i := range totalIters {
			payload := bytes.Repeat([]byte{byte('a' + (i % 26))}, payloadSize)
			copy(payload[:8], fmt.Sprintf("%08d", i))
			target := samePath
			if i%2 == 1 {
				target = filepath.Join(mp, fmt.Sprintf("fresh-%04d.bin", i))
			}
			require.NoError(t, os.WriteFile(target, payload, 0o644), "iter=%d write", i)
			got, err := os.ReadFile(target)
			require.NoError(t, err, "iter=%d read", i)
			require.Len(t, got, payloadSize, "iter=%d len", i)
			require.Equal(t, payload, got, "iter=%d content", i)
		}
	})

	t.Run("ReadDirPlus_2000EntriesMultiLayerUnder10ms", func(t *testing.T) {
		diskID := createTestDisk(t, client).GetDiskId()
		const (
			commitLayers = 8
			perLayer     = 250
		)
		for layer := range commitLayers {
			mp, stop := mountWithCleanup(t, endpoint, diskID)
			bigDir := filepath.Join(mp, "bigdir")
			if layer == 0 {
				require.NoError(t, os.Mkdir(bigDir, 0o755))
			}
			for j := range perLayer {
				p := filepath.Join(bigDir, fmt.Sprintf("f-%04d", layer*perLayer+j))
				require.NoError(t, os.WriteFile(p, nil, 0o644))
			}
			stop()
			_, err := client.CreateCommit(context.Background(), connect.NewRequest(&storagev1.CreateCommitRequest{
				DiskId:  diskID,
				Branch:  "main",
				Message: fmt.Sprintf("layer-%d", layer),
			}))
			require.NoError(t, err)
		}

		mpRead, stopRead := mountWithCleanup(t, endpoint, diskID)
		defer stopRead()
		bigDir := filepath.Join(mpRead, "bigdir")

		start := time.Now()
		entries, err := os.ReadDir(bigDir)
		elapsed := time.Since(start)
		require.NoError(t, err)
		t.Logf("E2E host-UDS os.ReadDir 2000 entries across %d commit layers took %v", commitLayers, elapsed)
		require.Len(t, entries, commitLayers*perLayer)
		require.LessOrEqual(t, elapsed, 10*time.Millisecond)
	})
}

func TestHostDaemonE2E_GoBuildAndTestOffline_ThreeConsecutiveRuns(t *testing.T) {
	client := newTestStorageClient(t)
	endpoint := getStorageEndpoint()
	diskID := createTestDisk(t, client).GetDiskId()

	mp, stop := mountWithCleanup(t, endpoint, diskID)
	defer stop()

	modDir := filepath.Join(mp, "offline-mod")
	require.NoError(t, os.MkdirAll(filepath.Join(modDir, "calc"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(modDir, "go.mod"), []byte("module example.com/offlinemod\n\ngo 1.26\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(modDir, "calc", "calc.go"), []byte("package calc\n\nfunc Add(a, b int) int {\n\treturn a + b\n}\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(modDir, "calc", "calc_test.go"), []byte("package calc\n\nimport \"testing\"\n\nfunc TestAdd(t *testing.T) {\n\tif got := Add(2, 3); got != 5 {\n\t\tt.Fatalf(\"want 5, got %d\", got)\n\t}\n}\n"), 0o644))

	for runIdx := range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		cmd := exec.CommandContext(ctx, "go", "test", "-count=1", "./...")
		cmd.Dir = modDir
		cmd.Env = append(os.Environ(), "GOWORK=off", "CGO_ENABLED=0", "GOPROXY=off")
		out, err := cmd.CombinedOutput()
		cancel()
		require.NoError(t, err, "go-build-and-test-offline run %d/3 failed: %s", runIdx+1, string(out))
		require.Contains(t, string(out), "ok  \texample.com/offlinemod/calc")
	}
}
