//go:build e2e && linux

package e2e_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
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
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/hostuds"
	"github.com/starsrc/bowl/internal/wschan"
	"github.com/starsrc/bowl/test/e2e/testutil"
)

func getGuestFSBin() string {
	return cmp.Or(os.Getenv("BOWL_GUEST_BIN"), os.Getenv("GUEST_FS_BIN"), "/tmp/bowl-guest")
}

type wschanDaemonConfig struct {
	wschanAddr  string
	tokenSecret string
	tlsCertPath string
	tlsKeyPath  string
}

type wschanDaemonInstance struct {
	*hostDaemonInstance
	wschanAddr  string
	tokenSecret string
}

func startWschanDaemon(t *testing.T, cfg wschanDaemonConfig) *wschanDaemonInstance {
	t.Helper()

	baseDir, err := os.MkdirTemp("/tmp", "bowl-ws-e2e-*")
	require.NoError(t, err)
	require.NoError(t, os.Chmod(baseDir, 0o755))

	dataDir := filepath.Join(baseDir, "data")
	mountRoot := filepath.Join(baseDir, "mounts")
	sockDir := filepath.Join(baseDir, "run")
	for _, dir := range []string{dataDir, mountRoot, sockDir} {
		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.NoError(t, os.Chmod(dir, 0o755))
	}

	pubPort, err := reserveLoopbackPort()
	require.NoError(t, err)
	adminPort, err := reserveLoopbackPort()
	require.NoError(t, err)

	wsAddr := cfg.wschanAddr
	if wsAddr == "" {
		wsAddr = "unix://" + filepath.Join(sockDir, "wschan.sock")
	}
	secret := cfg.tokenSecret
	if secret == "" {
		secret = "e2e-wschan-secret-0123456789abcdef"
	}

	sockPath := filepath.Join(sockDir, "host.sock")
	var stderr bytes.Buffer
	cmd := exec.Command(getStorageBin())
	cmd.Stderr = &stderr
	cmd.Stdout = &stderr
	env := append(os.Environ(),
		"SERVER_HOST=127.0.0.1",
		"SERVER_PORT="+strconv.Itoa(pubPort),
		"INTERNAL_SERVER_HOST=127.0.0.1",
		"INTERNAL_SERVER_PORT="+strconv.Itoa(adminPort),
		"SERVER_STOP_TIMEOUT=10s",
		"STORAGE_DATA_DIR="+dataDir,
		"STORAGE_GC_IDLE_TTL=0s",
		"STORAGE_HOST_SOCKET="+sockPath,
		"STORAGE_HOST_MOUNT_ROOT="+mountRoot,
		"STORAGE_WSCHAN_ADDR="+wsAddr,
		"STORAGE_WSCHAN_TOKEN_SECRET="+secret,
		"BOWL_AUTH_TOKEN="+testutil.GetStorageAuthToken(),
		"METRICS_ENABLED=false",
		"OTEL_ENABLED=false",
		"OBS_ADMIN_ADDR=off",
	)
	if cfg.tlsCertPath != "" {
		env = append(env, "STORAGE_WSCHAN_TLS_CERT="+cfg.tlsCertPath)
	}
	if cfg.tlsKeyPath != "" {
		env = append(env, "STORAGE_WSCHAN_TLS_KEY="+cfg.tlsKeyPath)
	}
	cmd.Env = env
	require.NoError(t, cmd.Start())

	hd := &hostDaemonInstance{
		cmd:       cmd,
		stderr:    &stderr,
		baseDir:   baseDir,
		dataDir:   dataDir,
		mountRoot: mountRoot,
		sockPath:  sockPath,
		endpoint:  fmt.Sprintf("http://127.0.0.1:%d", pubPort),
		adminURL:  fmt.Sprintf("http://127.0.0.1:%d", adminPort),
	}
	inst := &wschanDaemonInstance{
		hostDaemonInstance: hd,
		wschanAddr:         wsAddr,
		tokenSecret:        secret,
	}

	t.Cleanup(func() {
		_ = hd.stopGracefully()
		_ = os.RemoveAll(baseDir)
	})

	deadline := time.Now().Add(daemonReadyTimeout)
	httpClient := &http.Client{Timeout: time.Second}
	udsClient := hostuds.NewClient(sockPath)
	defer udsClient.CloseIdleConnections()

	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, hd.adminURL+"/readyz", http.NoBody)
		resp, reqErr := httpClient.Do(req)
		readyOK := false
		if reqErr == nil {
			readyOK = resp.StatusCode == http.StatusOK
			_ = resp.Body.Close()
		}
		_, udsErr := udsClient.ListMounts(ctx)
		cancel()
		if readyOK && udsErr == nil {
			return inst
		}
		time.Sleep(25 * time.Millisecond)
	}
	require.Failf(t, "wschan storage-service not ready", "stderr=%s", stderr.String())
	return nil
}

type guestMountProcess struct {
	cmd        *exec.Cmd
	mountPoint string
	stderr     *bytes.Buffer
	stderrMu   *sync.Mutex
	waitDone   chan struct{}
	waitErr    error
	stopOnce   sync.Once
}

type syncedBuffer struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *syncedBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (g *guestMountProcess) stderrString() string {
	g.stderrMu.Lock()
	defer g.stderrMu.Unlock()
	return g.stderr.String()
}

func (g *guestMountProcess) stop() {
	g.stopOnce.Do(func() {
		if isMounted(g.mountPoint) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := exec.CommandContext(ctx, "fusermount3", "-u", g.mountPoint).Run(); err != nil {
				_ = exec.CommandContext(ctx, "fusermount3", "-uz", g.mountPoint).Run()
			}
			cancel()
		}
		select {
		case <-g.waitDone:
			return
		case <-time.After(3 * time.Second):
		}
		if g.cmd.Process != nil {
			_ = g.cmd.Process.Signal(syscall.SIGTERM)
		}
		select {
		case <-g.waitDone:
		case <-time.After(3 * time.Second):
			if g.cmd.Process != nil {
				_ = g.cmd.Process.Signal(syscall.SIGKILL)
			}
			<-g.waitDone
		}
	})
}

func startGuestMountWithArgs(t *testing.T, args []string) *guestMountProcess {
	t.Helper()

	mp, err := os.MkdirTemp("/tmp", "bowl-guest-mp-*")
	require.NoError(t, err)
	require.NoError(t, os.Chmod(mp, 0o755))
	t.Cleanup(func() { _ = os.RemoveAll(mp) })

	rPipe, wPipe, err := os.Pipe()
	require.NoError(t, err)
	defer func() { _ = rPipe.Close() }()

	fullArgs := append(append([]string(nil), args...), "--ready-fd", "3", mp)

	var stderr bytes.Buffer
	var stderrMu sync.Mutex
	sw := &syncedBuffer{mu: &stderrMu, buf: &stderr}

	cmd := exec.Command(getGuestFSBin(), fullArgs...)
	cmd.Stdout = sw
	cmd.Stderr = sw
	cmd.ExtraFiles = []*os.File{wPipe}
	require.NoError(t, cmd.Start())
	require.NoError(t, wPipe.Close())

	waitDone := make(chan struct{})
	proc := &guestMountProcess{
		cmd:        cmd,
		mountPoint: mp,
		stderr:     &stderr,
		stderrMu:   &stderrMu,
		waitDone:   waitDone,
	}
	go func() {
		proc.waitErr = cmd.Wait()
		close(waitDone)
	}()
	t.Cleanup(proc.stop)

	readyCh := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(rPipe)
		readyCh <- string(data)
	}()

	select {
	case readyMsg := <-readyCh:
		require.Equal(t, "READY\n", readyMsg, "bowl-guest failed before ready; stderr=%s", proc.stderrString())
	case <-waitDone:
		require.Failf(t, "bowl-guest exited before ready", "err=%v stderr=%s", proc.waitErr, proc.stderrString())
	case <-time.After(15 * time.Second):
		require.Failf(t, "timed out waiting for ready-fd", "stderr=%s", proc.stderrString())
	}

	require.True(t, isMounted(mp), "mountpoint %s not active after ready-fd", mp)
	return proc
}

func startGuestMount(t *testing.T, wsAddr, diskID, token, mode string, extraFlags ...string) *guestMountProcess {
	t.Helper()

	args := []string{
		"mount-fs",
		"--endpoint", wsAddr,
		"--disk", diskID,
		"--branch", "main",
		"--mode", mode,
		"--token", token,
	}
	args = append(args, extraFlags...)
	return startGuestMountWithArgs(t, args)
}

func runBowlWithEnv(t *testing.T, extraEnv []string, args ...string) (exitCode int, output string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), helperProcessTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, getBowlBin(), args...)
	cmd.Env = append(os.Environ(), extraEnv...)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return 0, string(out)
	}
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	return exitErr.ExitCode(), string(out)
}

func mountInfoLineFor(t *testing.T, mountpoint string) string {
	t.Helper()
	data, err := os.ReadFile("/proc/self/mountinfo")
	require.NoError(t, err)
	target := filepath.Clean(mountpoint)
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 5 && filepath.Clean(fields[4]) == target {
			return line
		}
	}
	return ""
}

func generateTestTLSCerts(t *testing.T, dir string) (caPath, certPath, keyPath string) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "bowl-e2e-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caTmpl, &srvKey.PublicKey, caKey)
	require.NoError(t, err)

	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	require.NoError(t, err)

	caPath = filepath.Join(dir, "ca.pem")
	certPath = filepath.Join(dir, "server.pem")
	keyPath = filepath.Join(dir, "server.key")

	require.NoError(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600))
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}), 0o600))
	return caPath, certPath, keyPath
}

func TestStep35_GuestFS_MultiGuestCoherenceAndROOrphanSurvival(t *testing.T) {
	d := startWschanDaemon(t, wschanDaemonConfig{})
	client := newTestStorageClientFor(t, d.endpoint)
	diskID := createTestDisk(t, client).GetDiskId()
	diskUUID, err := uuid.Parse(diskID)
	require.NoError(t, err)

	uid := uint32(os.Getuid())
	issueGrant := func(readOnly, allowForce bool) string {
		tok, tErr := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
			DiskID:     diskUUID,
			Branch:     "main",
			ReadOnly:   readOnly,
			AllowForce: allowForce,
			PeerUID:    &uid,
			ExpiresAt:  time.Now().Add(10 * time.Minute),
		})
		require.NoError(t, tErr)
		return tok
	}

	rw := startGuestMount(t, d.wschanAddr, diskID, issueGrant(false, false), "rw")
	ro1 := startGuestMount(t, d.wschanAddr, diskID, issueGrant(true, false), "ro")
	ro2 := startGuestMount(t, d.wschanAddr, diskID, issueGrant(true, false), "ro")

	for _, mp := range []string{rw.mountPoint, ro1.mountPoint, ro2.mountPoint} {
		line := mountInfoLineFor(t, mp)
		require.NotEmpty(t, line)
		require.Contains(t, line, "nosuid")
		require.Contains(t, line, "nodev")
		require.NotContains(t, line, "noexec")
	}

	guestBinBytes, err := os.ReadFile(getBowlBin())
	require.NoError(t, err)
	guestExecPath := filepath.Join(rw.mountPoint, "guest-exec-bin")
	require.NoError(t, os.WriteFile(guestExecPath, guestBinBytes, 0o755))
	guestExecOut, err := exec.Command(guestExecPath, "version").CombinedOutput()
	require.NoError(t, err, "guest FUSE mount must retain binary execution; output=%s", string(guestExecOut))
	require.Contains(t, string(guestExecOut), "bowl version")

	sharedPath := filepath.Join(rw.mountPoint, "shared.txt")
	f, err := os.OpenFile(sharedPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	require.NoError(t, err)
	_, err = f.WriteString("version-1")
	require.NoError(t, err)
	require.NoError(t, f.Sync())

	for _, ro := range []*guestMountProcess{ro1, ro2} {
		got, rErr := os.ReadFile(filepath.Join(ro.mountPoint, "shared.txt"))
		require.NoError(t, rErr)
		require.Equal(t, "version-1", string(got))
	}

	_, err = f.Seek(0, io.SeekStart)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(0))
	_, err = f.WriteString("version-2-after-fsync")
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())

	for _, ro := range []*guestMountProcess{ro1, ro2} {
		got, rErr := os.ReadFile(filepath.Join(ro.mountPoint, "shared.txt"))
		require.NoError(t, rErr)
		require.Equal(t, "version-2-after-fsync", string(got))
	}

	unlinkPayload := deterministicPayload("ro-orphan-unlink", 64*1024)
	overwritePayload := deterministicPayload("ro-orphan-overwrite", 64*1024)
	require.NoError(t, os.WriteFile(filepath.Join(rw.mountPoint, "unlink-me.bin"), unlinkPayload, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(rw.mountPoint, "replace-me.bin"), overwritePayload, 0o644))

	unlinkFD, err := os.Open(filepath.Join(ro1.mountPoint, "unlink-me.bin"))
	require.NoError(t, err)
	defer func() { _ = unlinkFD.Close() }()

	overwriteFD, err := os.Open(filepath.Join(ro1.mountPoint, "replace-me.bin"))
	require.NoError(t, err)
	defer func() { _ = overwriteFD.Close() }()

	require.NoError(t, os.Remove(filepath.Join(rw.mountPoint, "unlink-me.bin")))
	require.NoError(t, os.WriteFile(filepath.Join(rw.mountPoint, "replacement.bin"), []byte("new-replaced-content"), 0o644))
	require.NoError(t, os.Rename(filepath.Join(rw.mountPoint, "replacement.bin"), filepath.Join(rw.mountPoint, "replace-me.bin")))

	gotUnlink, err := io.ReadAll(unlinkFD)
	require.NoError(t, err)
	require.Equal(t, unlinkPayload, gotUnlink)

	gotOverwrite, err := io.ReadAll(overwriteFD)
	require.NoError(t, err)
	require.Equal(t, overwritePayload, gotOverwrite)

	_, err = os.Stat(filepath.Join(ro2.mountPoint, "unlink-me.bin"))
	require.ErrorIs(t, err, os.ErrNotExist)
	gotNew, err := os.ReadFile(filepath.Join(ro2.mountPoint, "replace-me.bin"))
	require.NoError(t, err)
	require.Equal(t, "new-replaced-content", string(gotNew))

	require.NoError(t, unlinkFD.Close())
	require.NoError(t, overwriteFD.Close())

	absentEnv := []string{hostuds.EnvHostSocket + "=" + filepath.Join(t.TempDir(), "absent.sock")}
	for _, proc := range []*guestMountProcess{ro1, ro2, rw} {
		code, out := runBowlWithEnv(t, absentEnv, "umount", proc.mountPoint)
		require.Equal(t, 0, code, "umount %s output=%s", proc.mountPoint, out)
		waitForUnmount(t, proc.mountPoint)
	}

	require.Eventually(t, func() bool {
		resp, lErr := client.ListMounts(context.Background(), connect.NewRequest(&storagev1.ListMountsRequest{
			DiskId: diskID,
			Branch: "main",
		}))
		return lErr == nil && len(resp.Msg.GetMounts()) == 0
	}, 5*time.Second, 50*time.Millisecond)
}

func TestStep35_GuestFS_ForcePreemptionFencingAndUnauthorizedRejection(t *testing.T) {
	d := startWschanDaemon(t, wschanDaemonConfig{})
	client := newTestStorageClientFor(t, d.endpoint)
	diskID := createTestDisk(t, client).GetDiskId()
	diskUUID, err := uuid.Parse(diskID)
	require.NoError(t, err)

	noForceTok1, err := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
		DiskID:     diskUUID,
		Branch:     "main",
		AllowForce: false,
		ExpiresAt:  time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)
	noForceTok2, err := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
		DiskID:     diskUUID,
		Branch:     "main",
		AllowForce: false,
		ExpiresAt:  time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)
	forceTok, err := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
		DiskID:     diskUUID,
		Branch:     "main",
		AllowForce: true,
		ExpiresAt:  time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	rw1 := startGuestMount(t, d.wschanAddr, diskID, noForceTok1, "rw", "--direct-io")

	fOld, err := os.OpenFile(filepath.Join(rw1.mountPoint, "preempt.txt"), os.O_CREATE|os.O_RDWR, 0o644)
	require.NoError(t, err)
	defer func() { _ = fOld.Close() }()
	_, err = fOld.WriteString("before-preempt")
	require.NoError(t, err)

	deniedMP := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	deniedOut, deniedErr := exec.CommandContext(ctx, getGuestFSBin(),
		"mount-fs",
		"--endpoint", d.wschanAddr,
		"--disk", diskID,
		"--branch", "main",
		"--mode", "rw",
		"--token", noForceTok2,
		"--force",
		"--dial-retry", "0",
		deniedMP,
	).CombinedOutput()
	cancel()
	require.Error(t, deniedErr, "unauthorized --force must be rejected; output=%s", string(deniedOut))
	require.Contains(t, string(deniedOut), "force")

	replayMP := t.TempDir()
	ctxReplay, cancelReplay := context.WithTimeout(context.Background(), 10*time.Second)
	replayOut, replayErr := exec.CommandContext(ctxReplay, getGuestFSBin(),
		"mount-fs",
		"--endpoint", d.wschanAddr,
		"--disk", diskID,
		"--branch", "main",
		"--mode", "rw",
		"--token", noForceTok1,
		"--dial-retry", "3",
		replayMP,
	).CombinedOutput()
	cancelReplay()
	require.Error(t, replayErr, "replayed single-use token must be rejected; output=%s", string(replayOut))
	require.Contains(t, string(replayOut), "single-use")

	rw2 := startGuestMount(t, d.wschanAddr, diskID, forceTok, "rw", "--force", "--direct-io")

	_, writeErr := fOld.WriteString("-after-preempt")
	require.ErrorIs(t, writeErr, syscall.EBUSY)
	_ = fOld.Close()

	statsBytes, err := os.ReadFile(filepath.Join(rw1.mountPoint, ".stats"))
	require.NoError(t, err)
	statsText := string(statsBytes)
	require.Contains(t, statsText, "fenced: true\n")
	require.Contains(t, statsText, "fence_reason:")
	require.Contains(t, statsText, "epoch:")

	require.NoError(t, os.WriteFile(filepath.Join(rw2.mountPoint, "winner.txt"), []byte("new-rw-owner"), 0o644))
	gotWinner, err := os.ReadFile(filepath.Join(rw2.mountPoint, "winner.txt"))
	require.NoError(t, err)
	require.Equal(t, "new-rw-owner", string(gotWinner))

	rw1.stop()
	rw2.stop()
}

func TestStep35_GuestFS_LazyUnmountUDSAbsentFallbackAndDisconnectFailClosed(t *testing.T) {
	d := startWschanDaemon(t, wschanDaemonConfig{})
	client := newTestStorageClientFor(t, d.endpoint)
	ctxCreate, cancelCreate := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCreate()
	created, err := client.CreateDisk(ctxCreate, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     fmt.Sprintf("e2e-guest-lazy-%d", time.Now().UnixNano()),
		MaxBytes: 10 * 1024 * 1024 * 1024,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()
	diskUUID, err := uuid.Parse(diskID)
	require.NoError(t, err)

	rwTok1, err := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
		DiskID:    diskUUID,
		Branch:    "main",
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)
	rwTok2, err := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
		DiskID:    diskUUID,
		Branch:    "main",
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	absentEnv := []string{hostuds.EnvHostSocket + "=" + filepath.Join(t.TempDir(), "nonexistent-host.sock")}

	rw1 := startGuestMount(t, d.wschanAddr, diskID, rwTok1, "rw", "--direct-io")
	require.NoError(t, os.WriteFile(filepath.Join(rw1.mountPoint, "held.txt"), []byte("keep-open"), 0o644))
	heldFD, err := os.Open(filepath.Join(rw1.mountPoint, "held.txt"))
	require.NoError(t, err)
	defer func() { _ = heldFD.Close() }()

	statsCode, statsOut := runBowlWithEnv(t, absentEnv, "stats")
	require.Equal(t, 0, statsCode, "bowl stats auto-discovery failed: %s", statsOut)
	require.Contains(t, statsOut, "fenced: false")
	require.Contains(t, statsOut, "vfs.write_bytes:")

	umountCode, umountOut := runBowlWithEnv(t, absentEnv, "umount", "--force", rw1.mountPoint)
	require.Equal(t, 0, umountCode, "bowl umount --force failed: %s", umountOut)
	require.Contains(t, umountOut, "local FUSE")
	waitForUnmount(t, rw1.mountPoint)

	select {
	case <-rw1.waitDone:
		require.NoError(t, rw1.waitErr, "guest-fs exited with error after lazy unmount; stderr=%s", rw1.stderrString())
	case <-time.After(5 * time.Second):
		require.Failf(t, "guest-fs hung after lazy unmount while open fd held", "stderr=%s", rw1.stderrString())
	}

	require.Eventually(t, func() bool {
		resp, lErr := client.ListMounts(context.Background(), connect.NewRequest(&storagev1.ListMountsRequest{
			DiskId: diskID,
			Branch: "main",
		}))
		return lErr == nil && len(resp.Msg.GetMounts()) == 0
	}, 5*time.Second, 50*time.Millisecond)
	_ = heldFD.Close()

	rw2 := startGuestMount(t, d.wschanAddr, diskID, rwTok2, "rw", "--direct-io")
	openWriteFD, err := os.OpenFile(filepath.Join(rw2.mountPoint, "before-stop.txt"), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	require.NoError(t, err)
	defer func() { _ = openWriteFD.Close() }()
	_, err = openWriteFD.WriteString("ok")
	require.NoError(t, err)

	require.NoError(t, d.stopGracefully())

	require.Eventually(t, func() bool {
		b, rErr := os.ReadFile(filepath.Join(rw2.mountPoint, ".stats"))
		return rErr == nil && strings.Contains(string(b), "fenced: true\n")
	}, 5*time.Second, 50*time.Millisecond)

	statsAfterStop, err := os.ReadFile(filepath.Join(rw2.mountPoint, ".stats"))
	require.NoError(t, err)
	require.Contains(t, string(statsAfterStop), "fenced: true\n")
	require.Contains(t, string(statsAfterStop), "fence_reason:")

	_, writeOpenErr := openWriteFD.WriteString("-blocked")
	require.ErrorIs(t, writeOpenErr, syscall.EBUSY)
	_ = openWriteFD.Close()

	writeNewErr := os.WriteFile(filepath.Join(rw2.mountPoint, "blocked.txt"), []byte("nope"), 0o644)
	require.Error(t, writeNewErr)

	_, readAfterStopErr := os.ReadFile(filepath.Join(rw2.mountPoint, "before-stop.txt"))
	require.Error(t, readAfterStopErr)

	codeCleanup, outCleanup := runBowlWithEnv(t, absentEnv, "umount", "--force", rw2.mountPoint)
	require.Equal(t, 0, codeCleanup, "cleanup umount failed: %s", outCleanup)
	waitForUnmount(t, rw2.mountPoint)
}

func TestStep35_GuestFS_TLSAndTokenWriteThroughSmoke(t *testing.T) {
	tlsDir := t.TempDir()
	caPath, certPath, keyPath := generateTestTLSCerts(t, tlsDir)

	tlsPort, err := reserveLoopbackPort()
	require.NoError(t, err)
	tlsAddr := fmt.Sprintf("tls://127.0.0.1:%d", tlsPort)

	d := startWschanDaemon(t, wschanDaemonConfig{
		wschanAddr:  tlsAddr,
		tlsCertPath: certPath,
		tlsKeyPath:  keyPath,
	})
	client := newTestStorageClientFor(t, d.endpoint)
	diskID := createTestDisk(t, client).GetDiskId()
	diskUUID, err := uuid.Parse(diskID)
	require.NoError(t, err)

	rwTok, err := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
		DiskID:    diskUUID,
		Branch:    "main",
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)
	roTok, err := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
		DiskID:    diskUUID,
		Branch:    "main",
		ReadOnly:  true,
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	rw := startGuestMount(t, tlsAddr, diskID, rwTok, "rw", "--tls-ca", caPath, "--tls-server-name", "localhost")
	ro := startGuestMount(t, tlsAddr, diskID, roTok, "ro", "--tls-ca", caPath, "--tls-server-name", "localhost")

	payload := deterministicPayload("tls-write-through", 128*1024)
	require.NoError(t, os.WriteFile(filepath.Join(rw.mountPoint, "tls.bin"), payload, 0o644))

	got, err := os.ReadFile(filepath.Join(ro.mountPoint, "tls.bin"))
	require.NoError(t, err)
	require.Equal(t, payload, got)

	ro.stop()
	rw.stop()
}

func TestC1Step4_GuestBinary_RawFlagsCompatHelpAndUnknownSubcommand(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for _, helpFlag := range []string{"-h", "--help"} {
		out, err := exec.CommandContext(ctx, getGuestFSBin(), helpFlag).CombinedOutput()
		require.NoError(t, err, "flag=%s out=%s", helpFlag, string(out))
		require.Contains(t, string(out), "Usage: bowl-guest")
	}

	for _, badArgs := range [][]string{nil, {"unknown"}} {
		cmd := exec.CommandContext(ctx, getGuestFSBin(), badArgs...)
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		require.ErrorAs(t, err, &exitErr, "args=%v out=%s", badArgs, string(out))
		require.Equal(t, 2, exitErr.ExitCode(), "args=%v out=%s", badArgs, string(out))
		require.Contains(t, string(out), "Usage: bowl-guest")
	}

	d := startWschanDaemon(t, wschanDaemonConfig{})
	client := newTestStorageClientFor(t, d.endpoint)
	diskID := createTestDisk(t, client).GetDiskId()
	diskUUID, err := uuid.Parse(diskID)
	require.NoError(t, err)

	rwTok, err := wschan.IssueToken([]byte(d.tokenSecret), wschan.Grant{
		DiskID:    diskUUID,
		Branch:    "main",
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	proc := startGuestMountWithArgs(t, []string{
		"--endpoint", d.wschanAddr,
		"--disk", diskID,
		"--branch", "main",
		"--mode", "rw",
		"--token", rwTok,
	})
	require.NoError(t, os.WriteFile(filepath.Join(proc.mountPoint, "rawflag.txt"), []byte("compat-ok"), 0o644))
	got, err := os.ReadFile(filepath.Join(proc.mountPoint, "rawflag.txt"))
	require.NoError(t, err)
	require.Equal(t, "compat-ok", string(got))
	proc.stop()
}
