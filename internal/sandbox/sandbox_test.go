package sandbox

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/blk"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
	"github.com/starsrc/bowl/pkg/obs"
	"golang.org/x/crypto/ssh"
)

func TestMetricsRingAndExport(t *testing.T) {
	ring1 := newMetricRing(2)
	t0 := time.Unix(1000, 0).UTC()
	t1 := time.Unix(1005, 0).UTC()
	t2 := time.Unix(1010, 0).UTC()

	ring1.push(MetricPoint{TimestampUnix: t0.Unix(), Timestamp: t0.Format(time.RFC3339), CPUUsedPct: 10, MemUsed: 100})
	ring1.push(MetricPoint{TimestampUnix: t1.Unix(), Timestamp: t1.Format(time.RFC3339), CPUUsedPct: 20, MemUsed: 200, HostMemRSS: 300, CoWDeltaBytes: 4096})
	ring1.push(MetricPoint{TimestampUnix: t2.Unix(), Timestamp: t2.Format(time.RFC3339), CPUUsedPct: 35, MemUsed: 250, HostMemRSS: 400, CoWDeltaBytes: 8192})

	ring2 := newMetricRing(2)
	ring2.push(MetricPoint{TimestampUnix: t2.Unix(), Timestamp: t2.Format(time.RFC3339), CPUUsedPct: 15, MemUsed: 150, HostMemRSS: 200, CoWDeltaBytes: 2048})

	s := &Store{
		active: map[string]*sandboxHandle{
			"sb-1": {id: "sb-1", ring: ring1},
			"sb-2": {id: "sb-2", ring: ring2},
		},
		rings: map[string]*metricRing{
			"sb-1": ring1,
			"sb-2": ring2,
		},
	}

	got, err := s.MetricsRange("sb-1", t1, t2)
	if err != nil {
		t.Fatalf("MetricsRange: %v", err)
	}
	if len(got) != 2 || got[0].TimestampUnix != t1.Unix() || got[1].TimestampUnix != t2.Unix() {
		t.Fatalf("unexpected MetricsRange result: %+v", got)
	}

	batch := s.MetricsLatestBatch([]string{"sb-1", "sb-2", "missing"})
	if len(batch) != 2 || batch["sb-1"].CPUUsedPct != 35 || batch["sb-2"].CoWDeltaBytes != 2048 {
		t.Fatalf("unexpected MetricsLatestBatch result: %+v", batch)
	}

	tw := obs.NewTextWriter()
	s.WriteMetrics(tw)
	out := string(tw.Bytes())
	for _, want := range []string{
		"bowl_sandbox_active 2",
		"bowl_sandbox_cpu_used_pct_total 50",
		"bowl_sandbox_mem_used_bytes_total 400",
		"bowl_sandbox_host_mem_rss_bytes_total 600",
		"bowl_sandbox_cow_delta_bytes_total 10240",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in prometheus output:\n%s", want, out)
		}
	}
}

func TestFirecrackerClient(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "fc.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	var paths []string
	bodies := make(map[string]map[string]any)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPut {
				t.Errorf("unexpected method %s for %s", r.Method, r.URL.Path)
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode %s: %v", r.URL.Path, err)
			}
			paths = append(paths, r.URL.Path)
			bodies[r.URL.Path] = body
			w.WriteHeader(http.StatusNoContent)
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	cfg := firecrackerConfig{
		KernelImagePath: "/boot/vmlinux",
		BootArgs:        "console=ttyS0 root=/dev/vda rw",
		RootfsPath:      "/dev/nbd0",
		VsockUDSPath:    "/tmp/vsock.sock",
		VCPU:            2,
		MemoryMB:        512,
		MetricsFIFOPath: "/tmp/metrics.fifo",
		NetIface: firecrackerNetIface{
			IfaceID:     "eth0",
			HostDevName: sbnet.TapName,
			GuestMAC:    sbnet.GuestMAC,
		},
	}
	if err := newFirecrackerClient(sockPath).configureAndStart(context.Background(), cfg); err != nil {
		t.Fatalf("configureAndStart: %v", err)
	}

	wantOrder := []string{"/boot-source", "/drives/rootfs", "/vsock", "/machine-config", "/metrics", "/network-interfaces/eth0", "/entropy", "/actions"}
	if strings.Join(paths, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("got order %v, want %v", paths, wantOrder)
	}
	if bodies["/drives/rootfs"]["path_on_host"] != "/dev/nbd0" || bodies["/drives/rootfs"]["cache_type"] != "Writeback" || bodies["/drives/rootfs"]["io_engine"] != "Async" {
		t.Fatalf("unexpected rootfs body: %+v", bodies["/drives/rootfs"])
	}
	if bodies["/vsock"]["guest_cid"] != float64(3) {
		t.Fatalf("unexpected vsock body: %+v", bodies["/vsock"])
	}
	netBody := bodies["/network-interfaces/eth0"]
	if netBody["iface_id"] != "eth0" || netBody["host_dev_name"] != sbnet.TapName || netBody["guest_mac"] != sbnet.GuestMAC {
		t.Fatalf("unexpected network-interfaces body: %+v", netBody)
	}
	if bodies["/actions"]["action_type"] != "InstanceStart" {
		t.Fatalf("unexpected actions body: %+v", bodies["/actions"])
	}
}

func TestFirecrackerSnapshotRPC(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "snap.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	var calls []string
	bodies := make(map[string]map[string]any)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode %s %s: %v", r.Method, r.URL.Path, err)
			}
			key := r.Method + " " + r.URL.Path
			calls = append(calls, key)
			bodies[key] = body
			w.WriteHeader(http.StatusNoContent)
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	fc := newFirecrackerClient(sockPath)
	if err := fc.pauseVM(context.Background()); err != nil {
		t.Fatalf("pauseVM: %v", err)
	}
	if err := fc.createSnapshot(context.Background(), "/tmp/vmstate", "/tmp/mem"); err != nil {
		t.Fatalf("createSnapshot: %v", err)
	}
	if !slices.Equal(calls, []string{"PATCH /vm", "PUT /snapshot/create"}) {
		t.Fatalf("calls = %v", calls)
	}
	if bodies["PATCH /vm"]["state"] != "Paused" {
		t.Fatalf("unexpected pause body: %+v", bodies["PATCH /vm"])
	}
	snapBody := bodies["PUT /snapshot/create"]
	if snapBody["snapshot_type"] != "Full" || snapBody["snapshot_path"] != "/tmp/vmstate" || snapBody["mem_file_path"] != "/tmp/mem" {
		t.Fatalf("unexpected snapshot body: %+v", snapBody)
	}
}

func TestFirecrackerLoadSnapshotRPC(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "load.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	var calls []string
	bodies := make(map[string]map[string]any)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode %s %s: %v", r.Method, r.URL.Path, err)
			}
			key := r.Method + " " + r.URL.Path
			calls = append(calls, key)
			bodies[key] = body
			w.WriteHeader(http.StatusNoContent)
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	fc := newFirecrackerClient(sockPath)
	if err := fc.loadSnapshot(context.Background(), "/tmp/vmstate", "/tmp/uffd.sock", "/tmp/metrics.fifo"); err != nil {
		t.Fatalf("loadSnapshot: %v", err)
	}
	if err := fc.resumeVM(context.Background()); err != nil {
		t.Fatalf("resumeVM: %v", err)
	}
	if !slices.Equal(calls, []string{"PUT /metrics", "PUT /snapshot/load", "PATCH /vm"}) {
		t.Fatalf("calls = %v", calls)
	}
	loadBody := bodies["PUT /snapshot/load"]
	memBackend, _ := loadBody["mem_backend"].(map[string]any)
	if loadBody["snapshot_path"] != "/tmp/vmstate" || loadBody["resume_vm"] != false ||
		memBackend["backend_type"] != "Uffd" || memBackend["backend_path"] != "/tmp/uffd.sock" ||
		bodies["PATCH /vm"]["state"] != "Resumed" {
		t.Fatalf("unexpected load/resume body: load=%+v vm=%+v", loadBody, bodies["PATCH /vm"])
	}
}

func TestResolveHardwareSpec(t *testing.T) {
	envVer := env.Version{EnvName: "py", Version: "v1", VCPU: 4, MemoryMB: 1024, DiskSizeBytes: 8 << 30}

	vcpu, mem, disk, err := resolveHardwareSpec(CreateSpec{}, envVer)
	if err != nil || vcpu != 4 || mem != 1024 || disk != 8<<30 {
		t.Fatalf("inherit = (%d, %d, %d, %v)", vcpu, mem, disk, err)
	}
	if _, _, _, err := resolveHardwareSpec(CreateSpec{VCPU: 4, MemoryMB: 1024, RootfsSizeBytes: 8 << 30}, envVer); err != nil {
		t.Fatalf("matching spec failed: %v", err)
	}
	for _, bad := range []CreateSpec{
		{VCPU: 2},
		{MemoryMB: 512},
		{RootfsSizeBytes: 4 << 30},
	} {
		if _, _, _, err := resolveHardwareSpec(bad, envVer); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("conflicting spec %+v: err = %v, want ErrInvalidInput", bad, err)
		}
	}
}

func TestUFFDRegionParseAndResolve(t *testing.T) {
	raw := []byte(`[
		{"base_host_virt_addr": 81920, "size": 16384, "offset": 8192, "page_size": 4096},
		{"base_host_virt_addr": 40960, "size": 8192, "offset": 0, "page_size_kib": 4096}
	]`)
	regions, err := parseUFFDRegions(raw)
	if err != nil {
		t.Fatalf("parseUFFDRegions: %v", err)
	}
	pageAddr, fileOff, pageSize, err := resolveUFFDFault(regions, 81920+4096+123)
	if err != nil || pageAddr != 81920+4096 || fileOff != 8192+4096 || pageSize != 4096 {
		t.Fatalf("resolveUFFDFault = (0x%x, %d, %d, %v)", pageAddr, fileOff, pageSize, err)
	}
	pageAddr, fileOff, pageSize, err = resolveUFFDFault(regions, 40960+50)
	if err != nil || pageAddr != 40960 || fileOff != 0 || pageSize != 4096 {
		t.Fatalf("resolveUFFDFault legacy = (0x%x, %d, %d, %v)", pageAddr, fileOff, pageSize, err)
	}
	if _, _, _, err := resolveUFFDFault(regions, 40960+8192); err == nil {
		t.Fatalf("expected out-of-bounds fault error")
	}
}

func TestGoldenCapturerKernelIDAndFailFast(t *testing.T) {
	dir := t.TempDir()
	kernelPath := filepath.Join(dir, "vmlinux")
	if err := os.WriteFile(kernelPath, []byte("fake-kernel"), 0o600); err != nil {
		t.Fatalf("write kernel: %v", err)
	}
	cap, err := NewGoldenCapturer(GoldenCapturerOptions{
		FirecrackerBin:  "firecracker",
		KernelImagePath: kernelPath,
		WorkDir:         filepath.Join(dir, "work"),
		NBDPool:         &blk.NBDPool{},
		NetMgr:          &sbnet.Manager{},
		Timeout:         time.Second,
	})
	if err != nil {
		t.Fatalf("NewGoldenCapturer: %v", err)
	}
	if !strings.HasPrefix(cap.kernelID, "sha256:") || len(cap.kernelID) != len("sha256:")+64 {
		t.Fatalf("unexpected kernelID: %q", cap.kernelID)
	}
	if _, err := cap.Capture(context.Background(), env.SnapshotRequest{}); err == nil {
		t.Fatalf("Capture() unexpectedly succeeded")
	}
}

func TestFirecrackerBuild(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "s.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	var paths []string
	bodies := make(map[string]map[string]any)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode %s: %v", r.URL.Path, err)
			}
			paths = append(paths, r.URL.Path)
			bodies[r.URL.Path] = body
			w.WriteHeader(http.StatusNoContent)
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	cfg := firecrackerConfig{
		KernelImagePath: "/boot/vmlinux",
		BootArgs:        "console=ttyS0 root=/dev/vda ro bowl.mode=build",
		RootfsPath:      "/dev/nbd0",
		RootfsReadOnly:  true,
		ExtraDrives:     []firecrackerDrive{{DriveID: "diff", PathOnHost: "/tmp/diff.ext4", IsReadOnly: false}},
		VsockUDSPath:    "/tmp/vsock.sock",
		VCPU:            2,
		MemoryMB:        512,
		NetIface: firecrackerNetIface{
			IfaceID:     "eth0",
			HostDevName: sbnet.TapName,
			GuestMAC:    sbnet.GuestMAC,
		},
	}
	if err := newFirecrackerClient(sockPath).configureAndStart(context.Background(), cfg); err != nil {
		t.Fatalf("configureAndStart: %v", err)
	}

	wantOrder := []string{"/boot-source", "/drives/rootfs", "/drives/diff", "/vsock", "/machine-config", "/network-interfaces/eth0", "/entropy", "/actions"}
	if strings.Join(paths, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("got order %v, want %v", paths, wantOrder)
	}
	if bodies["/drives/rootfs"]["is_read_only"] != true || bodies["/drives/rootfs"]["cache_type"] != "Writeback" || bodies["/drives/rootfs"]["io_engine"] != "Async" || bodies["/drives/diff"]["path_on_host"] != "/tmp/diff.ext4" || bodies["/drives/diff"]["is_root_device"] != false || bodies["/drives/diff"]["is_read_only"] != false || bodies["/drives/diff"]["cache_type"] != "Writeback" || bodies["/drives/diff"]["io_engine"] != "Async" {
		t.Fatalf("unexpected drive bodies: rootfs=%+v diff=%+v", bodies["/drives/rootfs"], bodies["/drives/diff"])
	}
}

func TestParseMemoryEventsOOMKill(t *testing.T) {
	raw := []byte("low 0\nhigh 0\nmax 4\noom 2\noom_kill 3\noom_group_kill 0\n")
	if got := parseMemoryEventsOOMKill(raw); got != 3 {
		t.Fatalf("got %d, want 3", got)
	}
}

func TestCgroupCPUMax(t *testing.T) {
	if got := cgroupCPUMax(1); got != "100000 100000" {
		t.Fatalf("vcpu=1: got %q, want %q", got, "100000 100000")
	}
	if got := cgroupCPUMax(8); got != "800000 100000" {
		t.Fatalf("vcpu=8: got %q, want %q", got, "800000 100000")
	}
}

func TestReadVCPUTIDs(t *testing.T) {
	taskDir := t.TempDir()
	for tid, comm := range map[string]string{
		"100": "firecracker\n",
		"101": "fc_api\n",
		"102": "fc_vcpu 0\n",
		"103": "fc_vcpu 1\n",
		"104": "iou-wrk-100\n",
	} {
		dir := filepath.Join(taskDir, tid)
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", tid, err)
		}
		if err := os.WriteFile(filepath.Join(dir, "comm"), []byte(comm), 0o644); err != nil {
			t.Fatalf("write comm %s: %v", tid, err)
		}
	}

	got, err := readVCPUTIDs(taskDir)
	if err != nil {
		t.Fatalf("readVCPUTIDs: %v", err)
	}
	if want := []string{"102", "103"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestCollectExpiredTTLAndIdle(t *testing.T) {
	base := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	now := base.Add(6 * time.Minute)

	ttlExpired := &sandboxHandle{id: "ttl-expired", expiresAt: base.Add(5 * time.Minute)}
	ttlExpired.lastActiveNs.Store(now.UnixNano())

	idleExpired := &sandboxHandle{id: "idle-expired", idleTimeout: 5 * time.Minute}
	idleExpired.lastActiveNs.Store(base.UnixNano())

	idleBusy := &sandboxHandle{id: "idle-busy", idleTimeout: 5 * time.Minute}
	idleBusy.lastActiveNs.Store(base.UnixNano())
	idleBusy.inFlightOps.Store(1)

	idleDisabled := &sandboxHandle{id: "idle-disabled"}
	idleDisabled.lastActiveNs.Store(base.UnixNano())

	active := &sandboxHandle{id: "active", expiresAt: base.Add(time.Hour), idleTimeout: 5 * time.Minute}
	active.lastActiveNs.Store(now.Add(-time.Minute).UnixNano())

	s := &Store{
		active: map[string]*sandboxHandle{
			ttlExpired.id:   ttlExpired,
			idleExpired.id:  idleExpired,
			idleBusy.id:     idleBusy,
			idleDisabled.id: idleDisabled,
			active.id:       active,
		},
	}

	got := s.collectExpired(now)
	gotIDs := make([]string, len(got))
	for i, h := range got {
		gotIDs[i] = h.id
	}
	slices.Sort(gotIDs)
	if want := []string{"idle-expired", "ttl-expired"}; !slices.Equal(gotIDs, want) {
		t.Fatalf("collectExpired = %v, want %v", gotIDs, want)
	}
}

func TestExecRefreshesLastActive(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "vsock.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(started)
			<-release
			_ = json.NewEncoder(w).Encode(agentproto.ExecResponse{ExitCode: 0, Stdout: "ok"})
		}),
	}
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		buf := make([]byte, 64)
		n, _ := conn.Read(buf)
		if strings.HasPrefix(string(buf[:n]), "CONNECT ") {
			_, _ = conn.Write([]byte("OK 1024\n"))
		}
		oneLn := &singleConnListener{conn: conn}
		_ = srv.Serve(oneLn)
	}()
	defer srv.Close()

	stale := time.Now().UTC().Add(-10 * time.Minute)
	h := &sandboxHandle{
		id:          "sb-exec",
		agentClient: agentproto.NewClient(sockPath),
		idleTimeout: 5 * time.Minute,
	}
	h.lastActiveNs.Store(stale.UnixNano())
	defer h.agentClient.Close()

	s := &Store{active: map[string]*sandboxHandle{"sb-exec": h}}

	errCh := make(chan error, 1)
	go func() {
		_, err := s.Exec(context.Background(), "sb-exec", agentproto.ExecRequest{Cmd: "echo ok"})
		errCh <- err
	}()

	<-started
	if expired := s.collectExpired(time.Now().UTC().Add(time.Hour)); len(expired) != 0 {
		t.Fatalf("in-flight exec sandbox must not be reaped for idle, got %d", len(expired))
	}
	close(release)
	if err := <-errCh; err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if !time.Unix(0, h.lastActiveNs.Load()).UTC().After(stale) {
		t.Fatalf("Exec did not refresh lastActiveNs")
	}
}

type singleConnListener struct {
	conn net.Conn
	used bool
}

func (l *singleConnListener) Accept() (net.Conn, error) {
	if l.used {
		return nil, net.ErrClosed
	}
	l.used = true
	return l.conn, nil
}

func (l *singleConnListener) Close() error   { return nil }
func (l *singleConnListener) Addr() net.Addr { return l.conn.LocalAddr() }

func TestStoreSSHAuth(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatalf("NewPublicKey: %v", err)
	}
	pub2, _, _ := ed25519.GenerateKey(rand.Reader)
	sshPub2, _ := ssh.NewPublicKey(pub2)

	s := &Store{
		active: map[string]*sandboxHandle{
			"sb-1": {
				id:          "sb-1",
				accessToken: "secret-token",
				sshKeys:     map[string][]byte{"k-1": sshPub.Marshal()},
			},
		},
	}

	if !s.AuthorizeSSHPublicKey("sb-1", sshPub) || s.AuthorizeSSHPublicKey("sb-1", sshPub2) || s.AuthorizeSSHPublicKey("missing", sshPub) {
		t.Fatalf("unexpected public key auth result")
	}
	if !s.AuthorizeSSHToken("sb-1", "secret-token") || s.AuthorizeSSHToken("sb-1", "wrong") || s.AuthorizeSSHToken("missing", "secret-token") {
		t.Fatalf("unexpected token auth result")
	}
}
