package vmm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultFirecrackerBinary = "firecracker"
	defaultChrootBaseDir     = "/run/bowl/j"
	defaultCgroupVersion     = "2"
	defaultSocketWaitTimeout = 5 * time.Second
	defaultShutdownTimeout   = 5 * time.Second
	defaultAPITimeout        = 10 * time.Second
	socketPollInterval       = 10 * time.Millisecond
	maxAPIErrorBodyBytes     = 4096
)

var (
	_ Driver = (*FirecrackerDriver)(nil)
	_ VM     = (*firecrackerVM)(nil)
)

type TokenBucket struct {
	Size         int64
	OneTimeBurst int64
	RefillTimeMs int64
}

type RateLimiterConfig struct {
	Bandwidth *TokenBucket
	Ops       *TokenBucket
}

type FirecrackerOptions struct {
	BinaryPath        string
	DefaultKernel     string
	DefaultBootArgs   string
	SocketWaitTimeout time.Duration
	ShutdownTimeout   time.Duration
	APITimeout        time.Duration

	JailerPath       string
	ChrootBaseDir    string
	UID              int
	GID              int
	CgroupVersion    string
	CgroupCPUQuota   string
	CgroupMemoryMax  string
	CgroupPidsMax    int
	RequireJailer    bool
	DefaultNetRxRate *RateLimiterConfig
	DefaultNetTxRate *RateLimiterConfig
}

type FirecrackerDriver struct {
	opts FirecrackerOptions
}

func NewFirecrackerDriver(opts FirecrackerOptions) *FirecrackerDriver {
	if opts.BinaryPath == "" {
		opts.BinaryPath = defaultFirecrackerBinary
	}
	if opts.ChrootBaseDir == "" {
		opts.ChrootBaseDir = defaultChrootBaseDir
	}
	if opts.CgroupVersion == "" {
		opts.CgroupVersion = defaultCgroupVersion
	}
	if opts.SocketWaitTimeout <= 0 {
		opts.SocketWaitTimeout = defaultSocketWaitTimeout
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = defaultShutdownTimeout
	}
	if opts.APITimeout <= 0 {
		opts.APITimeout = defaultAPITimeout
	}
	opts.DefaultNetRxRate = cloneRateLimiter(opts.DefaultNetRxRate)
	opts.DefaultNetTxRate = cloneRateLimiter(opts.DefaultNetTxRate)
	return &FirecrackerDriver{opts: opts}
}

type fcTokenBucket struct {
	Size         int64 `json:"size"`
	OneTimeBurst int64 `json:"one_time_burst,omitempty"`
	RefillTimeMs int64 `json:"refill_time"`
}

type fcRateLimiter struct {
	Bandwidth *fcTokenBucket `json:"bandwidth,omitempty"`
	Ops       *fcTokenBucket `json:"ops,omitempty"`
}

type fcMachineConfig struct {
	VCPUCount  int  `json:"vcpu_count"`
	MemSizeMiB int  `json:"mem_size_mib"`
	SMT        bool `json:"smt"`
}

type fcBootSource struct {
	KernelImagePath string `json:"kernel_image_path"`
	BootArgs        string `json:"boot_args,omitempty"`
}

type fcDrive struct {
	DriveID      string `json:"drive_id"`
	Socket       string `json:"socket"`
	IsRootDevice bool   `json:"is_root_device"`
}

type fcNetworkInterface struct {
	IfaceID       string         `json:"iface_id"`
	HostDevName   string         `json:"host_dev_name"`
	GuestMAC      string         `json:"guest_mac,omitempty"`
	RxRateLimiter *fcRateLimiter `json:"rx_rate_limiter,omitempty"`
	TxRateLimiter *fcRateLimiter `json:"tx_rate_limiter,omitempty"`
}

type fcVsock struct {
	GuestCID uint32 `json:"guest_cid"`
	UDSPath  string `json:"uds_path"`
}

type fcAction struct {
	ActionType string `json:"action_type"`
}

type launchSpec struct {
	cmd               *exec.Cmd
	apiSockPath       string
	hostVsockPath     string
	apiKernelPath     string
	apiRootfsSock     string
	apiVsockPath      string
	chrootInstanceDir string
}

func cloneTokenBucket(b *TokenBucket) *TokenBucket {
	if b == nil {
		return nil
	}
	cp := *b
	return &cp
}

func cloneRateLimiter(r *RateLimiterConfig) *RateLimiterConfig {
	if r == nil {
		return nil
	}
	return &RateLimiterConfig{
		Bandwidth: cloneTokenBucket(r.Bandwidth),
		Ops:       cloneTokenBucket(r.Ops),
	}
}

func toFCTokenBucket(b *TokenBucket) *fcTokenBucket {
	if b == nil {
		return nil
	}
	return &fcTokenBucket{
		Size:         b.Size,
		OneTimeBurst: b.OneTimeBurst,
		RefillTimeMs: b.RefillTimeMs,
	}
}

func toFCRateLimiter(r *RateLimiterConfig) *fcRateLimiter {
	if r == nil {
		return nil
	}
	return &fcRateLimiter{
		Bandwidth: toFCTokenBucket(r.Bandwidth),
		Ops:       toFCTokenBucket(r.Ops),
	}
}

func (d *FirecrackerDriver) Start(ctx context.Context, cfg StartConfig) (VM, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	cfg = cfg.Normalize(d.opts.DefaultKernel, d.opts.DefaultBootArgs)
	if err := d.validateStart(cfg); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.WorkDir, 0o700); err != nil {
		return nil, fmt.Errorf("create work dir: %w", err)
	}

	spec, err := d.prepareLaunch(cfg)
	if err != nil {
		return nil, err
	}

	var (
		vm      *firecrackerVM
		started bool
	)
	defer func() {
		if started {
			return
		}
		if vm != nil {
			vm.forceKill()
			vm.cleanupSockets()
			return
		}
		if spec.chrootInstanceDir != "" {
			_ = os.RemoveAll(spec.chrootInstanceDir)
		}
	}()

	logPath := filepath.Join(cfg.WorkDir, "firecracker.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open firecracker log: %w", err)
	}

	spec.cmd.Stdout = logFile
	spec.cmd.Stderr = logFile
	if err := spec.cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start firecracker: %w", err)
	}

	vm = &firecrackerVM{
		apiSockPath:       spec.apiSockPath,
		vsockPath:         spec.hostVsockPath,
		chrootInstanceDir: spec.chrootInstanceDir,
		agentPort:         cfg.AgentPort,
		shutdownTimeout:   d.opts.ShutdownTimeout,
		cmd:               spec.cmd,
		httpClient:        newUnixHTTPClient(spec.apiSockPath, d.opts.APITimeout),
		waitCh:            make(chan struct{}),
	}

	go func() {
		vm.waitErr = spec.cmd.Wait()
		_ = logFile.Close()
		close(vm.waitCh)
	}()

	waitCtx, cancelWait := context.WithTimeout(ctx, d.opts.SocketWaitTimeout)
	err = waitForUnixSocket(waitCtx, spec.apiSockPath, vm.waitCh)
	cancelWait()
	if err != nil {
		return nil, fmt.Errorf("wait firecracker api socket: %w", err)
	}

	if err := d.configureAndBoot(ctx, vm, cfg, spec); err != nil {
		return nil, err
	}

	started = true
	return vm, nil
}

func (d *FirecrackerDriver) validateStart(cfg StartConfig) error {
	if cfg.SandboxID == "" {
		return fmt.Errorf("%w: empty sandbox id", ErrInvalidConfig)
	}
	if cfg.WorkDir == "" {
		return fmt.Errorf("%w: empty work dir", ErrInvalidConfig)
	}
	if cfg.KernelImagePath == "" {
		return fmt.Errorf("%w: empty kernel image path", ErrInvalidConfig)
	}
	if cfg.RootfsVhostSocket == "" {
		return fmt.Errorf("%w: empty rootfs vhost socket", ErrInvalidConfig)
	}
	useJailer := d.opts.JailerPath != ""
	if d.opts.RequireJailer && !useJailer {
		return fmt.Errorf("%w: jailer path, uid (>0), and gid (>0) are required when RequireJailer is set", ErrInvalidConfig)
	}
	if (useJailer || d.opts.RequireJailer) && (d.opts.UID <= 0 || d.opts.GID <= 0) {
		return fmt.Errorf("%w: jailer requires non-root uid (>0) and gid (>0)", ErrInvalidConfig)
	}
	return nil
}

func (d *FirecrackerDriver) prepareLaunch(cfg StartConfig) (launchSpec, error) {
	var (
		spec launchSpec
		err  error
	)
	if d.opts.JailerPath != "" {
		spec, err = d.prepareJailerLaunch(cfg)
		if err != nil {
			return launchSpec{}, err
		}
	} else {
		apiSockPath := filepath.Join(cfg.WorkDir, "firecracker.sock")
		spec = launchSpec{
			cmd:           exec.Command(d.opts.BinaryPath, "--api-sock", apiSockPath, "--id", cfg.SandboxID),
			apiSockPath:   apiSockPath,
			hostVsockPath: cfg.VsockUDSPath,
			apiKernelPath: cfg.KernelImagePath,
			apiRootfsSock: cfg.RootfsVhostSocket,
			apiVsockPath:  cfg.VsockUDSPath,
		}
	}
	_ = os.Remove(spec.apiSockPath)
	_ = os.Remove(spec.hostVsockPath)
	return spec, nil
}

func (d *FirecrackerDriver) configureAndBoot(ctx context.Context, vm *firecrackerVM, cfg StartConfig, spec launchSpec) error {
	if err := vm.putJSON(ctx, "/machine-config", fcMachineConfig{
		VCPUCount:  cfg.VCPUCount,
		MemSizeMiB: cfg.MemSizeMiB,
	}); err != nil {
		return err
	}
	if err := vm.putJSON(ctx, "/boot-source", fcBootSource{
		KernelImagePath: spec.apiKernelPath,
		BootArgs:        cfg.KernelBootArgs,
	}); err != nil {
		return err
	}
	if err := vm.putJSON(ctx, "/drives/rootfs", fcDrive{
		DriveID:      "rootfs",
		Socket:       spec.apiRootfsSock,
		IsRootDevice: true,
	}); err != nil {
		return err
	}
	if cfg.TapDeviceName != "" {
		if err := vm.putJSON(ctx, "/network-interfaces/eth0", fcNetworkInterface{
			IfaceID:       "eth0",
			HostDevName:   cfg.TapDeviceName,
			GuestMAC:      cfg.GuestMAC,
			RxRateLimiter: toFCRateLimiter(d.opts.DefaultNetRxRate),
			TxRateLimiter: toFCRateLimiter(d.opts.DefaultNetTxRate),
		}); err != nil {
			return err
		}
	}
	if err := vm.putJSON(ctx, "/vsock", fcVsock{
		GuestCID: cfg.VsockCID,
		UDSPath:  spec.apiVsockPath,
	}); err != nil {
		return err
	}
	return vm.putJSON(ctx, "/actions", fcAction{
		ActionType: "InstanceStart",
	})
}

func newUnixHTTPClient(sockPath string, timeout time.Duration) *http.Client {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sockPath)
		},
		DisableKeepAlives: true,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}
}

func waitForUnixSocket(ctx context.Context, sockPath string, exited <-chan struct{}) error {
	var d net.Dialer
	ticker := time.NewTicker(socketPollInterval)
	defer ticker.Stop()

	for {
		conn, err := d.DialContext(ctx, "unix", sockPath)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		select {
		case <-exited:
			return errors.New("firecracker exited before api socket became ready")
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

type firecrackerVM struct {
	apiSockPath       string
	vsockPath         string
	chrootInstanceDir string
	agentPort         uint32
	shutdownTimeout   time.Duration
	cmd               *exec.Cmd
	httpClient        *http.Client

	waitCh  chan struct{}
	waitErr error

	mu      sync.Mutex
	stopped bool
}

func (vm *firecrackerVM) DialGuest(ctx context.Context, port uint32) (net.Conn, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	vm.mu.Lock()
	stopped := vm.stopped
	vm.mu.Unlock()
	if stopped {
		return nil, ErrVMStopped
	}
	select {
	case <-vm.waitCh:
		return nil, ErrVMStopped
	default:
	}
	if port == 0 {
		port = vm.agentPort
	}
	return DialFirecrackerVsock(ctx, vm.vsockPath, port)
}

func (vm *firecrackerVM) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	vm.mu.Lock()
	if vm.stopped {
		vm.mu.Unlock()
		return vm.wait(ctx)
	}
	vm.stopped = true
	vm.mu.Unlock()

	defer vm.cleanupSockets()

	select {
	case <-vm.waitCh:
		return nil
	default:
	}

	if vm.cmd.Process != nil {
		_ = vm.cmd.Process.Signal(syscall.SIGTERM)
	}
	if vm.waitExit(ctx, vm.shutdownTimeout) {
		return nil
	}

	vm.forceKill()
	return nil
}

func (vm *firecrackerVM) wait(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	select {
	case <-vm.waitCh:
		return vm.waitErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (vm *firecrackerVM) waitExit(ctx context.Context, timeout time.Duration) bool {
	if timeout <= 0 {
		timeout = defaultShutdownTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-vm.waitCh:
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
}

func (vm *firecrackerVM) forceKill() {
	if vm.cmd != nil && vm.cmd.Process != nil {
		_ = vm.cmd.Process.Kill()
	}
	<-vm.waitCh
}

func (vm *firecrackerVM) cleanupSockets() {
	if vm.httpClient != nil {
		vm.httpClient.CloseIdleConnections()
	}
	if vm.apiSockPath != "" {
		_ = os.Remove(vm.apiSockPath)
	}
	if vm.vsockPath != "" {
		_ = os.Remove(vm.vsockPath)
	}
	if vm.chrootInstanceDir != "" {
		_ = os.RemoveAll(vm.chrootInstanceDir)
	}
}

func (vm *firecrackerVM) putJSON(ctx context.Context, path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://localhost"+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := vm.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: PUT %s: %w", ErrAPIFailed, path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxAPIErrorBodyBytes))
		return fmt.Errorf("%w: PUT %s: status %d: %s", ErrAPIFailed, path, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}
