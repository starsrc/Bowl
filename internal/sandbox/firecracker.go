package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

type firecrackerNetIface struct {
	IfaceID     string `json:"iface_id"`
	HostDevName string `json:"host_dev_name"`
	GuestMAC    string `json:"guest_mac"`
}

type firecrackerDrive struct {
	DriveID    string
	PathOnHost string
	IsReadOnly bool
}

type firecrackerConfig struct {
	KernelImagePath string
	BootArgs        string
	RootfsPath      string
	RootfsReadOnly  bool
	ExtraDrives     []firecrackerDrive
	VsockUDSPath    string
	VCPU            int
	MemoryMB        int
	MetricsFIFOPath string
	NetIface        firecrackerNetIface
}

type firecrackerClient struct {
	httpClient *http.Client
}

func newFirecrackerClient(apiSockPath string) *firecrackerClient {
	dialer := &net.Dialer{}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", apiSockPath)
		},
	}
	return &firecrackerClient{httpClient: &http.Client{Transport: tr}}
}

func (c *firecrackerClient) configureAndStart(ctx context.Context, cfg firecrackerConfig) error {
	defer c.httpClient.CloseIdleConnections()

	type step struct {
		path string
		body any
	}
	type driveBody struct {
		DriveID      string `json:"drive_id"`
		PathOnHost   string `json:"path_on_host"`
		IsRootDevice bool   `json:"is_root_device"`
		IsReadOnly   bool   `json:"is_read_only"`
		CacheType    string `json:"cache_type"`
		IOEngine     string `json:"io_engine"`
	}

	steps := []step{
		{"/boot-source", struct {
			KernelImagePath string `json:"kernel_image_path"`
			BootArgs        string `json:"boot_args"`
		}{cfg.KernelImagePath, cfg.BootArgs}},
		{"/drives/rootfs", driveBody{"rootfs", cfg.RootfsPath, true, cfg.RootfsReadOnly, "Writeback", "Async"}},
	}
	for _, d := range cfg.ExtraDrives {
		steps = append(steps, step{
			"/drives/" + d.DriveID,
			driveBody{d.DriveID, d.PathOnHost, false, d.IsReadOnly, "Writeback", "Async"},
		})
	}
	steps = append(steps,
		step{"/vsock", struct {
			GuestCID uint32 `json:"guest_cid"`
			UDSPath  string `json:"uds_path"`
		}{agentproto.VsockCIDGuest, cfg.VsockUDSPath}},
		step{"/machine-config", struct {
			VCPUCount  int `json:"vcpu_count"`
			MemSizeMiB int `json:"mem_size_mib"`
		}{cfg.VCPU, cfg.MemoryMB}},
	)
	if cfg.MetricsFIFOPath != "" {
		steps = append(steps, step{"/metrics", struct {
			MetricsPath string `json:"metrics_path"`
		}{cfg.MetricsFIFOPath}})
	}
	if cfg.NetIface.IfaceID != "" {
		steps = append(steps, step{"/network-interfaces/" + cfg.NetIface.IfaceID, cfg.NetIface})
	}
	steps = append(steps,
		step{"/entropy", struct{}{}},
		step{"/actions", struct {
			ActionType string `json:"action_type"`
		}{"InstanceStart"}},
	)

	for _, step := range steps {
		if err := c.doJSON(ctx, http.MethodPut, step.path, step.body); err != nil {
			return err
		}
	}
	return nil
}

func (c *firecrackerClient) pauseVM(ctx context.Context) error {
	return c.doJSON(ctx, http.MethodPatch, "/vm", struct {
		State string `json:"state"`
	}{State: "Paused"})
}

func (c *firecrackerClient) resumeVM(ctx context.Context) error {
	defer c.httpClient.CloseIdleConnections()
	return c.doJSON(ctx, http.MethodPatch, "/vm", struct {
		State string `json:"state"`
	}{State: "Resumed"})
}

func (c *firecrackerClient) createSnapshot(ctx context.Context, vmStatePath, memPath string) error {
	defer c.httpClient.CloseIdleConnections()
	return c.doJSON(ctx, http.MethodPut, "/snapshot/create", struct {
		SnapshotType string `json:"snapshot_type"`
		SnapshotPath string `json:"snapshot_path"`
		MemFilePath  string `json:"mem_file_path"`
	}{
		SnapshotType: "Full",
		SnapshotPath: vmStatePath,
		MemFilePath:  memPath,
	})
}

func (c *firecrackerClient) loadSnapshot(ctx context.Context, snapshotPath, uffdSockPath, metricsFIFOPath string) error {
	if err := c.doJSON(ctx, http.MethodPut, "/metrics", struct {
		MetricsPath string `json:"metrics_path"`
	}{metricsFIFOPath}); err != nil {
		return err
	}
	type memBackend struct {
		BackendType string `json:"backend_type"`
		BackendPath string `json:"backend_path"`
	}
	return c.doJSON(ctx, http.MethodPut, "/snapshot/load", struct {
		SnapshotPath string     `json:"snapshot_path"`
		MemBackend   memBackend `json:"mem_backend"`
		ResumeVM     bool       `json:"resume_vm"`
	}{
		SnapshotPath: snapshotPath,
		MemBackend: memBackend{
			BackendType: "Uffd",
			BackendPath: uffdSockPath,
		},
		ResumeVM: false,
	})
}

func (c *firecrackerClient) doJSON(ctx context.Context, method, path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://localhost"+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("firecracker: %s %s: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return fmt.Errorf("firecracker: %s %s: status %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return nil
}
