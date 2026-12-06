package firecracker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	DefaultNetworkIfaceID = "eth0"

	ActionInstanceStart  = "InstanceStart"
	ActionSendCtrlAltDel = "SendCtrlAltDel"

	VMStatePaused  = "Paused"
	VMStateResumed = "Resumed"

	SnapshotTypeFull = "Full"
	SnapshotTypeDiff = "Diff"

	MemBackendUffd = "Uffd"
	MemBackendFile = "File"

	defaultClientTimeout   = 10 * time.Second
	maxAPIErrorBodyBytes   = 64 * 1024
	maxAPIResponseBodySize = 1 << 20
	maxHostDevNameLen      = 15
)

type APIError struct {
	Method       string
	Path         string
	StatusCode   int
	FaultMessage string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("firecracker api %s %s failed (status %d): %s", e.Method, e.Path, e.StatusCode, e.FaultMessage)
}

type apiFaultResponse struct {
	FaultMessage string `json:"fault_message"`
}

type VersionInfo struct {
	FirecrackerVersion string `json:"firecracker_version"`
}

type MachineConfig struct {
	VCPUCount       int    `json:"vcpu_count"`
	MemSizeMiB      int    `json:"mem_size_mib"`
	SMT             bool   `json:"smt"`
	CPUTemplate     string `json:"cpu_template,omitempty"`
	TrackDirtyPages bool   `json:"track_dirty_pages,omitempty"`
	SharedMemory    bool   `json:"-"`
}

type BootSource struct {
	KernelImagePath string `json:"kernel_image_path"`
	BootArgs        string `json:"boot_args,omitempty"`
	InitrdPath      string `json:"initrd_path,omitempty"`
}

type Drive struct {
	DriveID      string `json:"drive_id"`
	PathOnHost   string `json:"path_on_host"`
	IsRootDevice bool   `json:"is_root_device"`
	IsReadOnly   bool   `json:"is_read_only"`
	PartUUID     string `json:"partuuid,omitempty"`
	CacheType    string `json:"cache_type,omitempty"`
	IOEngine     string `json:"io_engine,omitempty"`
}

type Pmem struct {
	ID         string `json:"id"`
	PathOnHost string `json:"path_on_host"`
	RootDevice bool   `json:"root_device"`
	ReadOnly   bool   `json:"read_only"`
}

type Vsock struct {
	GuestCID uint32 `json:"guest_cid"`
	UDSPath  string `json:"uds_path"`
}

type TokenBucket struct {
	Size         int64 `json:"size"`
	OneTimeBurst int64 `json:"one_time_burst,omitempty"`
	RefillTime   int64 `json:"refill_time"`
}

type RateLimiter struct {
	Bandwidth *TokenBucket `json:"bandwidth,omitempty"`
	Ops       *TokenBucket `json:"ops,omitempty"`
}

type NetworkInterface struct {
	IfaceID       string       `json:"iface_id"`
	HostDevName   string       `json:"host_dev_name"`
	GuestMAC      string       `json:"guest_mac,omitempty"`
	RxRateLimiter *RateLimiter `json:"rx_rate_limiter,omitempty"`
	TxRateLimiter *RateLimiter `json:"tx_rate_limiter,omitempty"`
}

type NetworkOverride struct {
	IfaceID     string `json:"iface_id"`
	HostDevName string `json:"host_dev_name"`
}

type SnapshotCreateParams struct {
	SnapshotType string `json:"snapshot_type"`
	SnapshotPath string `json:"snapshot_path"`
	MemFilePath  string `json:"mem_file_path"`
}

type MemBackend struct {
	BackendType string `json:"backend_type"`
	BackendPath string `json:"backend_path"`
}

type SnapshotLoadParams struct {
	SnapshotPath     string            `json:"snapshot_path"`
	MemBackend       MemBackend        `json:"mem_backend"`
	TrackDirtyPages  bool              `json:"track_dirty_pages"`
	ResumeVM         bool              `json:"resume_vm"`
	NetworkOverrides []NetworkOverride `json:"network_overrides,omitempty"`
	SharedMemory     bool              `json:"-"`
}

type DrivePatch struct {
	DriveID    string `json:"drive_id"`
	PathOnHost string `json:"path_on_host"`
}

type entropyDeviceConfig struct{}

type actionRequest struct {
	ActionType string `json:"action_type"`
}

type vmStateRequest struct {
	State string `json:"state"`
}

type Client struct {
	socketPath string
	transport  *http.Transport
	httpClient *http.Client
}

func NewClient(socketPath string) (*Client, error) {
	return NewClientWithTimeout(socketPath, defaultClientTimeout)
}

func NewClientWithTimeout(socketPath string, timeout time.Duration) (*Client, error) {
	trimmed := strings.TrimSpace(socketPath)
	if trimmed == "" || strings.Contains(trimmed, "\x00") {
		return nil, fmt.Errorf("%w: invalid firecracker api socket path %q", ErrInvalidSpec, socketPath)
	}
	if timeout <= 0 {
		timeout = defaultClientTimeout
	}
	dialer := &net.Dialer{Timeout: timeout}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", trimmed)
		},
		DisableCompression: true,
		MaxIdleConns:       4,
		IdleConnTimeout:    30 * time.Second,
	}
	return &Client{
		socketPath: trimmed,
		transport:  transport,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   timeout,
		},
	}, nil
}

func (c *Client) Close() error {
	if c == nil || c.transport == nil {
		return nil
	}
	c.transport.CloseIdleConnections()
	return nil
}

func validateDeviceID(kind, id string) error {
	if id == "" || len(id) > 64 {
		return fmt.Errorf("%w: invalid %s id %q", ErrInvalidSpec, kind, id)
	}
	if containsVhostUserToken(id) {
		return fmt.Errorf("%w: %s id %q", ErrForbiddenVhostUser, kind, id)
	}
	for i := range len(id) {
		ch := id[i]
		isLower := ch >= 'a' && ch <= 'z'
		isUpper := ch >= 'A' && ch <= 'Z'
		isDigit := ch >= '0' && ch <= '9'
		if !isLower && !isUpper && !isDigit && ch != '-' && ch != '_' {
			return fmt.Errorf("%w: %s id %q contains invalid character %q", ErrInvalidSpec, kind, id, ch)
		}
	}
	return nil
}

func (c *Client) GetVersion(ctx context.Context) (VersionInfo, error) {
	var out VersionInfo
	if err := c.doJSON(ctx, http.MethodGet, "/version", nil, &out); err != nil {
		return VersionInfo{}, err
	}
	return out, nil
}

func (c *Client) PutMachineConfig(ctx context.Context, cfg MachineConfig) error {
	if cfg.SharedMemory {
		return fmt.Errorf("%w: machine-config shared memory backend rejected", ErrForbiddenSharedMemory)
	}
	if cfg.VCPUCount <= 0 {
		return fmt.Errorf("%w: vcpu_count must be positive, got %d", ErrInvalidSpec, cfg.VCPUCount)
	}
	if cfg.MemSizeMiB <= 0 {
		return fmt.Errorf("%w: mem_size_mib must be positive, got %d", ErrInvalidSpec, cfg.MemSizeMiB)
	}
	if cfg.CPUTemplate != "" {
		switch cfg.CPUTemplate {
		case CPUTemplateT2S, CPUTemplateT2A, CPUTemplateV1N1:
		default:
			return fmt.Errorf("%w: unsupported cpu_template %q in machine-config", ErrInvalidCPUTemplatePolicy, cfg.CPUTemplate)
		}
	}
	return c.doJSON(ctx, http.MethodPut, "/machine-config", cfg, nil)
}

func (c *Client) PutBootSource(ctx context.Context, src BootSource) error {
	if strings.TrimSpace(src.KernelImagePath) == "" || strings.Contains(src.KernelImagePath, "\x00") {
		return fmt.Errorf("%w: kernel_image_path must be non-empty", ErrInvalidSpec)
	}
	if strings.Contains(src.InitrdPath, "\x00") {
		return fmt.Errorf("%w: initrd_path must not contain NUL bytes", ErrInvalidSpec)
	}
	if err := ValidateBootArgs(src.BootArgs); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPut, "/boot-source", src, nil)
}

func (c *Client) PutDrive(ctx context.Context, drv Drive) error {
	if err := validateDeviceID("drive", drv.DriveID); err != nil {
		return err
	}
	if strings.TrimSpace(drv.PathOnHost) == "" || strings.Contains(drv.PathOnHost, "\x00") {
		return fmt.Errorf("%w: drive path_on_host must be non-empty", ErrInvalidSpec)
	}
	if containsVhostUserToken(drv.PathOnHost) || containsVhostUserToken(drv.IOEngine) || containsVhostUserToken(drv.CacheType) {
		return fmt.Errorf("%w: drive %q attempts vhost-user configuration", ErrForbiddenVhostUser, drv.DriveID)
	}
	return c.doJSON(ctx, http.MethodPut, "/drives/"+url.PathEscape(drv.DriveID), drv, nil)
}

func (c *Client) PutPmem(ctx context.Context, pmem Pmem) error {
	if err := validateDeviceID("pmem", pmem.ID); err != nil {
		return err
	}
	if strings.TrimSpace(pmem.PathOnHost) == "" || strings.Contains(pmem.PathOnHost, "\x00") {
		return fmt.Errorf("%w: pmem path_on_host must be non-empty", ErrInvalidSpec)
	}
	if containsVhostUserToken(pmem.PathOnHost) {
		return fmt.Errorf("%w: pmem %q attempts vhost-user configuration", ErrForbiddenVhostUser, pmem.ID)
	}
	return c.doJSON(ctx, http.MethodPut, "/pmem/"+url.PathEscape(pmem.ID), pmem, nil)
}

func (c *Client) PutVsock(ctx context.Context, vsock Vsock) error {
	if vsock.GuestCID < 3 {
		return fmt.Errorf("%w: vsock guest_cid must be >= 3, got %d", ErrInvalidSpec, vsock.GuestCID)
	}
	if strings.TrimSpace(vsock.UDSPath) == "" || strings.Contains(vsock.UDSPath, "\x00") {
		return fmt.Errorf("%w: vsock uds_path must be non-empty", ErrInvalidSpec)
	}
	return c.doJSON(ctx, http.MethodPut, "/vsock", vsock, nil)
}

func validateHostDevName(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > maxHostDevNameLen {
		return "", fmt.Errorf("%w: host_dev_name %q must be 1..%d bytes", ErrInvalidSpec, raw, maxHostDevNameLen)
	}
	if strings.ContainsAny(trimmed, "/ \t\r\n\x00") {
		return "", fmt.Errorf("%w: host_dev_name %q contains invalid characters", ErrInvalidSpec, raw)
	}
	if containsVhostUserToken(trimmed) {
		return "", fmt.Errorf("%w: host_dev_name %q", ErrForbiddenVhostUser, raw)
	}
	return trimmed, nil
}

func validateNetworkInterface(iface NetworkInterface) (NetworkInterface, error) {
	if err := validateDeviceID("network interface", iface.IfaceID); err != nil {
		return NetworkInterface{}, err
	}
	hostDev, err := validateHostDevName(iface.HostDevName)
	if err != nil {
		return NetworkInterface{}, err
	}
	guestMAC := strings.TrimSpace(iface.GuestMAC)
	if guestMAC != "" {
		hw, macErr := net.ParseMAC(guestMAC)
		if macErr != nil || len(hw) != 6 {
			return NetworkInterface{}, fmt.Errorf("%w: invalid guest_mac %q", ErrInvalidSpec, iface.GuestMAC)
		}
		guestMAC = hw.String()
	}
	return NetworkInterface{
		IfaceID:       iface.IfaceID,
		HostDevName:   hostDev,
		GuestMAC:      guestMAC,
		RxRateLimiter: iface.RxRateLimiter,
		TxRateLimiter: iface.TxRateLimiter,
	}, nil
}

func validateNetworkOverride(ov NetworkOverride) (NetworkOverride, error) {
	if err := validateDeviceID("network override", ov.IfaceID); err != nil {
		return NetworkOverride{}, err
	}
	hostDev, err := validateHostDevName(ov.HostDevName)
	if err != nil {
		return NetworkOverride{}, err
	}
	return NetworkOverride{
		IfaceID:     ov.IfaceID,
		HostDevName: hostDev,
	}, nil
}

func (c *Client) PutNetworkInterface(ctx context.Context, iface NetworkInterface) error {
	validated, err := validateNetworkInterface(iface)
	if err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPut, "/network-interfaces/"+url.PathEscape(validated.IfaceID), validated, nil)
}

func (c *Client) PutAction(ctx context.Context, actionType string) error {
	switch actionType {
	case ActionInstanceStart, ActionSendCtrlAltDel:
	default:
		return fmt.Errorf("%w: unsupported action_type %q", ErrInvalidSpec, actionType)
	}
	return c.doJSON(ctx, http.MethodPut, "/actions", actionRequest{ActionType: actionType}, nil)
}

func (c *Client) PatchVM(ctx context.Context, state string) error {
	switch state {
	case VMStatePaused, VMStateResumed:
	default:
		return fmt.Errorf("%w: unsupported vm state %q", ErrInvalidSpec, state)
	}
	return c.doJSON(ctx, http.MethodPatch, "/vm", vmStateRequest{State: state}, nil)
}

func validateAPIPathField(fieldName, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.Contains(trimmed, "\x00") {
		return "", fmt.Errorf("%w: %s must be non-empty without NUL bytes", ErrInvalidSpec, fieldName)
	}
	if containsVhostUserToken(trimmed) {
		return "", fmt.Errorf("%w: %s %q", ErrForbiddenVhostUser, fieldName, raw)
	}
	if containsSharedMemoryToken(trimmed) {
		return "", fmt.Errorf("%w: %s %q", ErrForbiddenSharedMemory, fieldName, raw)
	}
	return trimmed, nil
}

func (c *Client) PutSnapshotCreate(ctx context.Context, params SnapshotCreateParams) error {
	switch params.SnapshotType {
	case SnapshotTypeFull, SnapshotTypeDiff:
	default:
		return fmt.Errorf("%w: unsupported snapshot_type %q", ErrInvalidSpec, params.SnapshotType)
	}
	snapPath, err := validateAPIPathField("snapshot_path", params.SnapshotPath)
	if err != nil {
		return err
	}
	memPath, err := validateAPIPathField("mem_file_path", params.MemFilePath)
	if err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPut, "/snapshot/create", SnapshotCreateParams{
		SnapshotType: params.SnapshotType,
		SnapshotPath: snapPath,
		MemFilePath:  memPath,
	}, nil)
}

func (c *Client) PutSnapshotLoad(ctx context.Context, params SnapshotLoadParams) error {
	if params.SharedMemory {
		return fmt.Errorf("%w: snapshot load shared memory backend rejected", ErrForbiddenSharedMemory)
	}
	snapPath, err := validateAPIPathField("snapshot_path", params.SnapshotPath)
	if err != nil {
		return err
	}
	if containsVhostUserToken(params.MemBackend.BackendType) {
		return fmt.Errorf("%w: mem_backend backend_type %q", ErrForbiddenVhostUser, params.MemBackend.BackendType)
	}
	if containsSharedMemoryToken(params.MemBackend.BackendType) {
		return fmt.Errorf("%w: mem_backend backend_type %q", ErrForbiddenSharedMemory, params.MemBackend.BackendType)
	}
	switch params.MemBackend.BackendType {
	case MemBackendUffd, MemBackendFile:
	default:
		return fmt.Errorf("%w: unsupported mem_backend backend_type %q", ErrInvalidSpec, params.MemBackend.BackendType)
	}
	backendPath, err := validateAPIPathField("mem_backend.backend_path", params.MemBackend.BackendPath)
	if err != nil {
		return err
	}
	var overrides []NetworkOverride
	if len(params.NetworkOverrides) > 0 {
		overrides = make([]NetworkOverride, 0, len(params.NetworkOverrides))
		for _, ov := range params.NetworkOverrides {
			validOv, ovErr := validateNetworkOverride(ov)
			if ovErr != nil {
				return ovErr
			}
			overrides = append(overrides, validOv)
		}
	}
	return c.doJSON(ctx, http.MethodPut, "/snapshot/load", SnapshotLoadParams{
		SnapshotPath: snapPath,
		MemBackend: MemBackend{
			BackendType: params.MemBackend.BackendType,
			BackendPath: backendPath,
		},
		TrackDirtyPages:  params.TrackDirtyPages,
		ResumeVM:         params.ResumeVM,
		NetworkOverrides: overrides,
	}, nil)
}

func (c *Client) PatchDrive(ctx context.Context, patch DrivePatch) error {
	if err := validateDeviceID("drive", patch.DriveID); err != nil {
		return err
	}
	pathOnHost, err := validateAPIPathField("drive path_on_host", patch.PathOnHost)
	if err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPatch, "/drives/"+url.PathEscape(patch.DriveID), DrivePatch{
		DriveID:    patch.DriveID,
		PathOnHost: pathOnHost,
	}, nil)
}

func (c *Client) PutEntropy(ctx context.Context) error {
	return c.doJSON(ctx, http.MethodPut, "/entropy", entropyDeviceConfig{}, nil)
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	if containsVhostUserToken(path) {
		return fmt.Errorf("%w: endpoint %s", ErrForbiddenVhostUser, path)
	}
	var bodyReader io.Reader
	if reqBody != nil {
		encoded, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal firecracker %s %s request: %w", method, path, err)
		}
		bodyReader = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, method, "http://localhost"+path, bodyReader)
	if err != nil {
		return fmt.Errorf("build firecracker %s %s request: %w", method, path, err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("firecracker %s %s: %w", method, path, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxAPIErrorBodyBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		rawErr, _ := io.ReadAll(io.LimitReader(resp.Body, maxAPIErrorBodyBytes))
		var fault apiFaultResponse
		faultMsg := strings.TrimSpace(string(rawErr))
		if json.Unmarshal(rawErr, &fault) == nil && strings.TrimSpace(fault.FaultMessage) != "" {
			faultMsg = strings.TrimSpace(fault.FaultMessage)
		}
		return &APIError{
			Method:       method,
			Path:         path,
			StatusCode:   resp.StatusCode,
			FaultMessage: faultMsg,
		}
	}

	if respBody != nil {
		rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxAPIResponseBodySize))
		if err != nil {
			return fmt.Errorf("read firecracker %s %s response: %w", method, path, err)
		}
		if err := json.Unmarshal(rawResp, respBody); err != nil {
			return fmt.Errorf("decode firecracker %s %s response: %w", method, path, err)
		}
	}
	return nil
}
