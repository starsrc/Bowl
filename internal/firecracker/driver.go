package firecracker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultAPISocketTimeout             = 5 * time.Second
	defaultAPISocketPollInterval        = 15 * time.Millisecond
	defaultRestoreAPISocketPollInterval = 1 * time.Millisecond
	defaultStopTimeout                  = 3 * time.Second
	defaultStopPollInterval             = 15 * time.Millisecond
	defaultGracefulWait                 = 2 * time.Second
	maxProcessStderrCapture             = 4096
)

type ProcessHandle interface {
	PID() int
	Wait() error
	Kill() error
}

type ProcessStarter interface {
	Start(ctx context.Context, bin string, args []string) (ProcessHandle, error)
}

type ProcessStarterFunc func(ctx context.Context, bin string, args []string) (ProcessHandle, error)

func (f ProcessStarterFunc) Start(ctx context.Context, bin string, args []string) (ProcessHandle, error) {
	return f(ctx, bin, args)
}

type boundedBuffer struct {
	mu  sync.Mutex
	max int
	buf bytes.Buffer
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len() < b.max {
		rem := b.max - b.buf.Len()
		if len(p) > rem {
			_, _ = b.buf.Write(p[:rem])
		} else {
			_, _ = b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(b.buf.String())
}

type osProcessStarter struct{}

type osProcessHandle struct {
	cmd    *exec.Cmd
	stderr *boundedBuffer
}

func (osProcessStarter) Start(ctx context.Context, bin string, args []string) (ProcessHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cmd := exec.Command(bin, args...)
	stderr := &boundedBuffer{max: maxProcessStderrCapture}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", bin, err)
	}
	return &osProcessHandle{
		cmd:    cmd,
		stderr: stderr,
	}, nil
}

func (h *osProcessHandle) PID() int {
	if h == nil || h.cmd == nil || h.cmd.Process == nil {
		return 0
	}
	return h.cmd.Process.Pid
}

func (h *osProcessHandle) Wait() error {
	if h == nil || h.cmd == nil {
		return nil
	}
	err := h.cmd.Wait()
	if err != nil {
		if tail := h.stderr.String(); tail != "" {
			return fmt.Errorf("%w (stderr: %s)", err, tail)
		}
	}
	return err
}

func (h *osProcessHandle) Kill() error {
	if h == nil || h.cmd == nil || h.cmd.Process == nil {
		return nil
	}
	err := h.cmd.Process.Kill()
	if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

type managedProcess struct {
	handle  ProcessHandle
	done    chan struct{}
	mu      sync.Mutex
	waitErr error
}

func newManagedProcess(handle ProcessHandle) *managedProcess {
	mp := &managedProcess{
		handle: handle,
		done:   make(chan struct{}),
	}
	go func() {
		err := handle.Wait()
		mp.mu.Lock()
		mp.waitErr = err
		mp.mu.Unlock()
		close(mp.done)
	}()
	return mp
}

func (m *managedProcess) pid() int {
	if m == nil || m.handle == nil {
		return 0
	}
	return m.handle.PID()
}

func (m *managedProcess) kill() error {
	if m == nil || m.handle == nil {
		return nil
	}
	return m.handle.Kill()
}

func (m *managedProcess) err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.waitErr
}

func (m *managedProcess) waitContext(ctx context.Context, timeout time.Duration) error {
	if m == nil {
		return nil
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-m.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("timed out waiting for vm pid %d to exit", m.pid())
	}
}

type preflightCacheKey struct {
	firecrackerBin    string
	cpuTemplatePolicy string
}

type DriverOptions struct {
	Probe                        HostProbe
	ProcessStarter               ProcessStarter
	ChrootPreparer               ChrootPreparer
	RestoreChrootPreparer        RestoreChrootPreparer
	CgroupRoot                   string
	KillPID                      func(pid int) error
	APISocketTimeout             time.Duration
	APISocketPollInterval        time.Duration
	RestoreAPISocketPollInterval time.Duration
	StopTimeout                  time.Duration
	StopPollInterval             time.Duration
}

type Driver struct {
	probe                        HostProbe
	processStarter               ProcessStarter
	chrootPreparer               ChrootPreparer
	restoreChrootPreparer        RestoreChrootPreparer
	cgroupRoot                   string
	killPID                      func(pid int) error
	apiSocketTimeout             time.Duration
	apiSocketPollInterval        time.Duration
	restoreAPISocketPollInterval time.Duration
	stopTimeout                  time.Duration
	stopPollInterval             time.Duration

	preflightMu    sync.Mutex
	preflightCache map[preflightCacheKey]PreflightReport
}

func NewDriver(opts DriverOptions) *Driver {
	probe := opts.Probe.withDefaults()
	starter := opts.ProcessStarter
	if starter == nil {
		starter = osProcessStarter{}
	}
	preparer := opts.ChrootPreparer
	if preparer == nil {
		preparer = defaultChrootPreparer()
	}
	restorePreparer := opts.RestoreChrootPreparer
	if restorePreparer == nil {
		if rp, ok := preparer.(RestoreChrootPreparer); ok {
			restorePreparer = rp
		} else {
			restorePreparer = defaultRestoreChrootPreparer()
		}
	}
	cgroupRoot := strings.TrimSpace(opts.CgroupRoot)
	if cgroupRoot == "" {
		cgroupRoot = DefaultCgroupRoot
	}
	killPID := opts.KillPID
	if killPID == nil {
		killPID = defaultKillPID
	}
	apiTimeout := opts.APISocketTimeout
	if apiTimeout <= 0 {
		apiTimeout = defaultAPISocketTimeout
	}
	apiPoll := opts.APISocketPollInterval
	if apiPoll <= 0 {
		apiPoll = defaultAPISocketPollInterval
	}
	restoreAPIPoll := opts.RestoreAPISocketPollInterval
	if restoreAPIPoll <= 0 {
		restoreAPIPoll = defaultRestoreAPISocketPollInterval
	}
	stopTimeout := opts.StopTimeout
	if stopTimeout <= 0 {
		stopTimeout = defaultStopTimeout
	}
	stopPoll := opts.StopPollInterval
	if stopPoll <= 0 {
		stopPoll = defaultStopPollInterval
	}
	return &Driver{
		probe:                        probe,
		processStarter:               starter,
		chrootPreparer:               preparer,
		restoreChrootPreparer:        restorePreparer,
		cgroupRoot:                   filepath.Clean(cgroupRoot),
		killPID:                      killPID,
		apiSocketTimeout:             apiTimeout,
		apiSocketPollInterval:        apiPoll,
		restoreAPISocketPollInterval: restoreAPIPoll,
		stopTimeout:                  stopTimeout,
		stopPollInterval:             stopPoll,
		preflightCache:               make(map[preflightCacheKey]PreflightReport),
	}
}

func (d *Driver) Preflight(ctx context.Context, req PreflightRequest) (PreflightReport, error) {
	return RunPreflight(ctx, req, d.probe)
}

func (d *Driver) cachedPreflight(ctx context.Context, req PreflightRequest) (PreflightReport, error) {
	key := preflightCacheKey{
		firecrackerBin:    filepath.Clean(strings.TrimSpace(req.FirecrackerBin)),
		cpuTemplatePolicy: strings.TrimSpace(req.CPUTemplatePolicy),
	}
	d.preflightMu.Lock()
	if cached, ok := d.preflightCache[key]; ok {
		d.preflightMu.Unlock()
		return cached, nil
	}
	d.preflightMu.Unlock()

	report, err := RunPreflight(ctx, req, d.probe)
	if err != nil {
		return PreflightReport{}, err
	}

	d.preflightMu.Lock()
	d.preflightCache[key] = report
	d.preflightMu.Unlock()
	return report, nil
}

func (d *Driver) Start(ctx context.Context, spec VMSpec) (*VM, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mountMode, err := validateVMSpec(spec)
	if err != nil {
		return nil, err
	}
	jailerArgs, err := BuildJailerArgs(spec)
	if err != nil {
		return nil, err
	}
	layout, err := ComputeChrootLayout(spec, d.cgroupRoot)
	if err != nil {
		return nil, err
	}

	report, err := d.cachedPreflight(ctx, PreflightRequest{
		FirecrackerBin:    spec.FirecrackerBin,
		CPUTemplatePolicy: spec.CPUTemplatePolicy,
	})
	if err != nil {
		return nil, err
	}

	if prepErr := d.chrootPreparer.Prepare(ctx, spec, layout); prepErr != nil {
		cleanupErr := d.cleanupArtifacts(context.Background(), spec.ChrootBaseDir, layout, nil, nil)
		return nil, errors.Join(fmt.Errorf("prepare jailer chroot: %w", prepErr), cleanupErr)
	}

	procHandle, err := d.processStarter.Start(ctx, filepath.Clean(strings.TrimSpace(spec.JailerBin)), jailerArgs)
	if err != nil {
		cleanupErr := d.cleanupArtifacts(context.Background(), spec.ChrootBaseDir, layout, nil, nil)
		return nil, errors.Join(fmt.Errorf("start jailer process: %w", err), cleanupErr)
	}
	mp := newManagedProcess(procHandle)

	var client *Client
	failWithCleanup := func(bootErr error) (*VM, error) {
		cleanupErr := d.cleanupArtifacts(context.Background(), spec.ChrootBaseDir, layout, mp, client)
		return nil, errors.Join(bootErr, cleanupErr)
	}

	if schedErr := d.probe.IsolateCoreSched(mp.pid()); schedErr != nil {
		return failWithCleanup(fmt.Errorf("%w: isolate vm pid %d: %w", ErrSchedCoreUnavailable, mp.pid(), schedErr))
	}

	if sockErr := d.waitForAPISocket(ctx, layout.HostAPISocketPath, mp, d.apiSocketPollInterval); sockErr != nil {
		return failWithCleanup(sockErr)
	}

	client, err = NewClient(layout.HostAPISocketPath)
	if err != nil {
		return failWithCleanup(err)
	}

	if err := d.configureAndBootVM(ctx, client, spec, layout, mountMode, report.CPUTemplate); err != nil {
		return failWithCleanup(err)
	}

	return &VM{
		id:                  spec.VMID,
		chrootBaseDir:       filepath.Clean(strings.TrimSpace(spec.ChrootBaseDir)),
		layout:              layout,
		mountMode:           mountMode,
		resolvedCPUTemplate: report.CPUTemplate,
		proc:                mp,
		client:              client,
		driver:              d,
	}, nil
}

func (d *Driver) Restore(ctx context.Context, spec RestoreSpec) (*VM, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	validated, err := validateRestoreSpec(spec)
	if err != nil {
		return nil, err
	}
	mountMode := validated.mountMode
	memBackend := validated.memBackend
	jailerArgs, err := BuildRestoreJailerArgs(spec)
	if err != nil {
		return nil, err
	}
	layout, err := ComputeRestoreChrootLayout(spec, d.cgroupRoot)
	if err != nil {
		return nil, err
	}

	report, err := d.cachedPreflight(ctx, PreflightRequest{
		FirecrackerBin:    spec.FirecrackerBin,
		CPUTemplatePolicy: spec.CPUTemplatePolicy,
	})
	if err != nil {
		return nil, err
	}

	if prepErr := d.restoreChrootPreparer.PrepareRestore(ctx, spec, layout); prepErr != nil {
		cleanupErr := d.cleanupArtifacts(context.Background(), spec.ChrootBaseDir, layout.ChrootLayout, nil, nil)
		return nil, errors.Join(fmt.Errorf("prepare restore jailer chroot: %w", prepErr), cleanupErr)
	}

	if spec.PrepareUFFD != nil {
		if uffdErr := spec.PrepareUFFD(ctx, layout); uffdErr != nil {
			cleanupErr := d.cleanupArtifacts(context.Background(), spec.ChrootBaseDir, layout.ChrootLayout, nil, nil)
			return nil, errors.Join(fmt.Errorf("prepare restore uffd socket: %w", uffdErr), cleanupErr)
		}
	}

	procHandle, err := d.processStarter.Start(ctx, filepath.Clean(strings.TrimSpace(spec.JailerBin)), jailerArgs)
	if err != nil {
		cleanupErr := d.cleanupArtifacts(context.Background(), spec.ChrootBaseDir, layout.ChrootLayout, nil, nil)
		return nil, errors.Join(fmt.Errorf("start restore jailer process: %w", err), cleanupErr)
	}
	mp := newManagedProcess(procHandle)

	var client *Client
	failWithCleanup := func(restoreErr error) (*VM, error) {
		cleanupErr := d.cleanupArtifacts(context.Background(), spec.ChrootBaseDir, layout.ChrootLayout, mp, client)
		return nil, errors.Join(restoreErr, cleanupErr)
	}

	if schedErr := d.probe.IsolateCoreSched(mp.pid()); schedErr != nil {
		return failWithCleanup(fmt.Errorf("%w: isolate restored vm pid %d: %w", ErrSchedCoreUnavailable, mp.pid(), schedErr))
	}

	if sockErr := d.waitForAPISocket(ctx, layout.HostAPISocketPath, mp, d.restoreAPISocketPollInterval); sockErr != nil {
		return failWithCleanup(sockErr)
	}

	client, err = NewClient(layout.HostAPISocketPath)
	if err != nil {
		return failWithCleanup(err)
	}

	if verErr := d.verifyRuntimeVersion(ctx, client); verErr != nil {
		return failWithCleanup(verErr)
	}

	backendPath := layout.ChrootUFFDSocketPath
	if memBackend == MemBackendFile {
		backendPath = layout.ChrootMemFilePath
	}

	loadResume := spec.ResumeVM && len(spec.DrivePatches) == 0
	if loadErr := client.PutSnapshotLoad(ctx, SnapshotLoadParams{
		SnapshotPath: layout.ChrootVMStatePath,
		MemBackend: MemBackend{
			BackendType: memBackend,
			BackendPath: backendPath,
		},
		TrackDirtyPages:  spec.TrackDirtyPages,
		ResumeVM:         loadResume,
		NetworkOverrides: spec.NetworkOverrides,
		SharedMemory:     spec.SharedMemory,
	}); loadErr != nil {
		return failWithCleanup(loadErr)
	}

	if len(spec.DrivePatches) > 0 {
		for _, patch := range spec.DrivePatches {
			if patchErr := client.PatchDrive(ctx, patch); patchErr != nil {
				return failWithCleanup(patchErr)
			}
		}
		if spec.ResumeVM {
			if resumeErr := client.PatchVM(ctx, VMStateResumed); resumeErr != nil {
				return failWithCleanup(resumeErr)
			}
		}
	}

	return &VM{
		id:                  spec.VMID,
		chrootBaseDir:       filepath.Clean(strings.TrimSpace(spec.ChrootBaseDir)),
		layout:              layout.ChrootLayout,
		mountMode:           mountMode,
		resolvedCPUTemplate: report.CPUTemplate,
		proc:                mp,
		client:              client,
		driver:              d,
	}, nil
}

func (d *Driver) verifyRuntimeVersion(ctx context.Context, client *Client) error {
	verInfo, err := client.GetVersion(ctx)
	if err != nil {
		return fmt.Errorf("query firecracker runtime version: %w", err)
	}
	runtimeVer, err := ParseFirecrackerVersion(verInfo.FirecrackerVersion)
	if err != nil {
		return err
	}
	if runtimeVer.LessThan(MinFirecrackerVersion) {
		return fmt.Errorf(
			"%w: runtime api reported v%s, require >= v%s",
			ErrFirecrackerVersionTooOld,
			runtimeVer.String(),
			MinFirecrackerVersion.String(),
		)
	}
	return nil
}

func (d *Driver) configureAndBootVM(
	ctx context.Context,
	client *Client,
	spec VMSpec,
	layout ChrootLayout,
	mountMode string,
	cpuTemplate string,
) error {
	if err := d.verifyRuntimeVersion(ctx, client); err != nil {
		return err
	}

	if err := client.PutMachineConfig(ctx, MachineConfig{
		VCPUCount:       spec.VCPUs,
		MemSizeMiB:      spec.MemSizeMiB,
		SMT:             spec.SMT,
		CPUTemplate:     cpuTemplate,
		TrackDirtyPages: spec.TrackDirtyPages,
		SharedMemory:    spec.SharedMemory,
	}); err != nil {
		return err
	}

	if err := client.PutBootSource(ctx, BootSource{
		KernelImagePath: layout.ChrootKernelPath,
		BootArgs:        spec.BootArgs,
		InitrdPath:      layout.ChrootInitrdPath,
	}); err != nil {
		return err
	}

	switch mountMode {
	case BaseMountModeVirtioPmem:
		if err := client.PutPmem(ctx, Pmem{
			ID:         DefaultBaseDeviceID,
			PathOnHost: layout.ChrootBaseEROFSPath,
			RootDevice: false,
			ReadOnly:   true,
		}); err != nil {
			return err
		}
	case BaseMountModeVirtioBlk:
		if err := client.PutDrive(ctx, Drive{
			DriveID:      DefaultBaseDeviceID,
			PathOnHost:   layout.ChrootBaseEROFSPath,
			IsRootDevice: false,
			IsReadOnly:   true,
		}); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: %q", ErrUnsupportedBaseMountMode, mountMode)
	}

	if err := client.PutDrive(ctx, Drive{
		DriveID:      DefaultRootFSDeviceID,
		PathOnHost:   layout.ChrootRootFSPath,
		IsRootDevice: spec.RootFSIsRootDevice,
		IsReadOnly:   false,
	}); err != nil {
		return err
	}

	if err := client.PutVsock(ctx, Vsock{
		GuestCID: spec.GuestCID,
		UDSPath:  layout.ChrootVsockUDSPath,
	}); err != nil {
		return err
	}

	if spec.EnableEntropy {
		if err := client.PutEntropy(ctx); err != nil {
			return err
		}
	}

	if spec.NetworkInterface != nil {
		if err := client.PutNetworkInterface(ctx, *spec.NetworkInterface); err != nil {
			return err
		}
	}

	if err := client.PutAction(ctx, ActionInstanceStart); err != nil {
		return err
	}
	return nil
}

func (d *Driver) waitForAPISocket(ctx context.Context, socketPath string, mp *managedProcess, pollInterval time.Duration) error {
	deadline := time.Now().Add(d.apiSocketTimeout)
	for {
		select {
		case <-mp.done:
			if waitErr := mp.err(); waitErr != nil {
				return fmt.Errorf("%w: %w", ErrVMExitedEarly, waitErr)
			}
			return fmt.Errorf("%w: pid %d exited with status 0", ErrVMExitedEarly, mp.pid())
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		dialer := net.Dialer{Timeout: pollInterval}
		conn, dialErr := dialer.DialContext(ctx, "unix", socketPath)
		if dialErr == nil {
			_ = conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: socket %q not ready within %s (%w)", ErrAPISocketTimeout, socketPath, d.apiSocketTimeout, dialErr)
		}

		timer := time.NewTimer(pollInterval)
		select {
		case <-mp.done:
			timer.Stop()
			if waitErr := mp.err(); waitErr != nil {
				return fmt.Errorf("%w: %w", ErrVMExitedEarly, waitErr)
			}
			return fmt.Errorf("%w: pid %d exited with status 0", ErrVMExitedEarly, mp.pid())
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (d *Driver) cleanupArtifacts(
	ctx context.Context,
	chrootBaseDir string,
	layout ChrootLayout,
	mp *managedProcess,
	client *Client,
) error {
	var errs []error
	if client != nil {
		if err := client.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if layout.HostCgroupPath != "" {
		if err := d.killCgroup(layout.HostCgroupPath); err != nil {
			errs = append(errs, err)
		}
	}
	if mp != nil {
		if err := mp.kill(); err != nil {
			errs = append(errs, err)
		}
		if err := mp.waitContext(ctx, d.stopTimeout); err != nil {
			errs = append(errs, err)
		}
	}
	if layout.HostCgroupPath != "" {
		if err := d.waitAndRemoveCgroup(ctx, layout.HostCgroupPath); err != nil {
			errs = append(errs, err)
		}
	}
	if layout.ChrootDir != "" {
		if err := removeContainedChroot(chrootBaseDir, layout.ChrootDir); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (d *Driver) killCgroup(rawCgroupDir string) error {
	cgroupDir, err := resolveContainedPath(d.cgroupRoot, rawCgroupDir)
	if err != nil {
		return fmt.Errorf("invalid vm cgroup path %q: %w", rawCgroupDir, err)
	}
	if _, statErr := os.Lstat(cgroupDir); errors.Is(statErr, os.ErrNotExist) {
		return nil
	} else if statErr != nil {
		return fmt.Errorf("stat vm cgroup %q: %w", cgroupDir, statErr)
	}

	killPath := filepath.Join(cgroupDir, "cgroup.kill")
	if err := writeCgroupKill(killPath); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("write cgroup.kill %q: %w", killPath, err)
		}
		if fallbackErr := d.killCgroupProcs(cgroupDir); fallbackErr != nil {
			return fallbackErr
		}
	}
	return nil
}

func (d *Driver) waitAndRemoveCgroup(ctx context.Context, rawCgroupDir string) error {
	cgroupDir, err := resolveContainedPath(d.cgroupRoot, rawCgroupDir)
	if err != nil {
		return fmt.Errorf("invalid vm cgroup path %q: %w", rawCgroupDir, err)
	}
	if _, statErr := os.Lstat(cgroupDir); errors.Is(statErr, os.ErrNotExist) {
		return nil
	} else if statErr != nil {
		return fmt.Errorf("stat vm cgroup %q: %w", cgroupDir, statErr)
	}

	if err := d.waitCgroupProcsEmpty(ctx, filepath.Join(cgroupDir, "cgroup.procs")); err != nil {
		return err
	}
	if rmErr := os.Remove(cgroupDir); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		if rmAllErr := os.RemoveAll(cgroupDir); rmAllErr != nil && !errors.Is(rmAllErr, os.ErrNotExist) {
			return fmt.Errorf("remove vm cgroup %q: %w", cgroupDir, rmErr)
		}
	}
	return nil
}

func writeCgroupKill(killPath string) error {
	f, err := os.OpenFile(killPath, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, writeErr := f.WriteString("1")
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func (d *Driver) killCgroupProcs(cgroupDir string) error {
	procsPath := filepath.Join(cgroupDir, "cgroup.procs")
	pids, err := readCgroupProcs(procsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read cgroup.procs %q: %w", procsPath, err)
	}
	for _, pid := range pids {
		if killErr := d.killPID(pid); killErr != nil && !errors.Is(killErr, syscall.ESRCH) {
			return fmt.Errorf("kill pid %d from %q: %w", pid, procsPath, killErr)
		}
	}
	return nil
}

func (d *Driver) waitCgroupProcsEmpty(ctx context.Context, procsPath string) error {
	deadline := time.Now().Add(d.stopTimeout)
	for {
		pids, err := readCgroupProcs(procsPath)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read cgroup.procs %q: %w", procsPath, err)
		}
		if len(pids) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cgroup %q still has %d live process(es)", procsPath, len(pids))
		}
		timer := time.NewTimer(d.stopPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func readCgroupProcs(procsPath string) ([]int, error) {
	data, err := os.ReadFile(procsPath)
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(string(data))
	pids := make([]int, 0, len(fields))
	for _, field := range fields {
		pid, parseErr := strconv.Atoi(field)
		if parseErr != nil {
			return nil, fmt.Errorf("parse pid %q: %w", field, parseErr)
		}
		pids = append(pids, pid)
	}
	return pids, nil
}

func removeContainedChroot(baseDir, targetDir string) error {
	contained, err := resolveContainedPath(baseDir, targetDir)
	if err != nil {
		return fmt.Errorf("refusing to remove chroot %q outside %q: %w", targetDir, baseDir, err)
	}
	if _, statErr := os.Lstat(contained); errors.Is(statErr, os.ErrNotExist) {
		return nil
	} else if statErr != nil {
		return fmt.Errorf("stat chroot %q: %w", contained, statErr)
	}
	if rmErr := os.RemoveAll(contained); rmErr != nil {
		makeDirsWritable(contained)
		if retryErr := os.RemoveAll(contained); retryErr != nil {
			return fmt.Errorf("remove chroot %q: %w", contained, retryErr)
		}
	}
	return nil
}

func resolveContainedPath(baseDir, targetDir string) (string, error) {
	if strings.Contains(baseDir, "\x00") || strings.Contains(targetDir, "\x00") {
		return "", errors.New("path contains NUL byte")
	}
	cleanBase := filepath.Clean(strings.TrimSpace(baseDir))
	cleanTarget := filepath.Clean(strings.TrimSpace(targetDir))
	if !filepath.IsAbs(cleanBase) || !filepath.IsAbs(cleanTarget) {
		return "", errors.New("paths must be absolute")
	}
	rel, err := filepath.Rel(cleanBase, cleanTarget)
	if err != nil {
		return "", err
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes base %q", cleanTarget, cleanBase)
	}
	return cleanTarget, nil
}

func makeDirsWritable(root string) {
	_ = os.Chmod(root, 0o700)
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			makeDirsWritable(filepath.Join(root, entry.Name()))
		}
	}
}

func defaultKillPID(pid int) error {
	if pid <= 0 {
		return nil
	}
	return syscall.Kill(pid, syscall.SIGKILL)
}

type VM struct {
	id                  string
	chrootBaseDir       string
	layout              ChrootLayout
	mountMode           string
	resolvedCPUTemplate string
	proc                *managedProcess
	client              *Client
	driver              *Driver

	stopMu  sync.Mutex
	stopped bool
}

func (v *VM) ID() string                    { return v.id }
func (v *VM) PID() int                      { return v.proc.pid() }
func (v *VM) Layout() ChrootLayout          { return v.layout }
func (v *VM) VsockUDSPath() string          { return v.layout.HostVsockUDSPath }
func (v *VM) VsockPortPath(p uint32) string { return VsockHostPortPath(v.layout.HostVsockUDSPath, p) }
func (v *VM) VsockControlPortPath() string {
	return VsockGuestControlPortPath(v.layout.HostVsockUDSPath)
}
func (v *VM) Client() *Client             { return v.client }
func (v *VM) ResolvedCPUTemplate() string { return v.resolvedCPUTemplate }
func (v *VM) BaseMountMode() string       { return v.mountMode }

var closedVMChan = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

func (v *VM) Done() <-chan struct{} {
	if v == nil || v.proc == nil {
		return closedVMChan
	}
	return v.proc.done
}

func (v *VM) ExitErr() error {
	if v == nil || v.proc == nil {
		return nil
	}
	return v.proc.err()
}

func (v *VM) GracefulShutdown(ctx context.Context) error {
	if v == nil {
		return nil
	}
	v.stopMu.Lock()
	alreadyStopped := v.stopped
	v.stopMu.Unlock()
	if alreadyStopped {
		return nil
	}

	if v.client != nil {
		_ = v.client.PutAction(ctx, ActionSendCtrlAltDel)
	}
	_ = v.proc.waitContext(ctx, defaultGracefulWait)
	return v.Stop(ctx)
}

func (v *VM) Stop(ctx context.Context) error {
	if v == nil {
		return nil
	}
	v.stopMu.Lock()
	defer v.stopMu.Unlock()
	if v.stopped {
		return nil
	}
	if err := v.driver.cleanupArtifacts(ctx, v.chrootBaseDir, v.layout, v.proc, v.client); err != nil {
		return err
	}
	v.stopped = true
	return nil
}
