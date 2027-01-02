package sandbox

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
	"github.com/starsrc/bowl/pkg/obs"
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

	wantOrder := []string{"/boot-source", "/drives/rootfs", "/vsock", "/machine-config", "/metrics", "/network-interfaces/eth0", "/actions"}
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

	wantOrder := []string{"/boot-source", "/drives/rootfs", "/drives/diff", "/vsock", "/machine-config", "/network-interfaces/eth0", "/actions"}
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
