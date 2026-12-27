package sandbox

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

const (
	agentPollInterval    = 20 * time.Millisecond
	minHeartbeatInterval = 20 * time.Millisecond
	maxUDSPathLen        = 100
)

type runtimePathsProvider interface {
	SandboxRuntimePaths(sandboxID string) vmm.RuntimePaths
}

type validatedCreateInput struct {
	id             SandboxID
	agentPort      uint32
	exposedPorts   []uint16
	exposedPortSet map[uint16]struct{}
}

type preparedIngressRoute struct {
	hasRoute   bool
	route      ingress.Route
	summary    *IngressSummary
	authSecret []byte
}

type preparedVolume struct {
	volID        volume.VolumeID
	branch       string
	readOnly     bool
	createdVolID volume.VolumeID
}

type createState struct {
	id                SandboxID
	createdVolID      volume.VolumeID
	blk               *volume.BlockMount
	blkSrv            vhostblk.Server
	egressAtt         *egress.Attachment
	vmInst            vmm.VM
	agentCli          *agentproto.Client
	sbWorkDir         string
	chrootInstanceDir string
	vhostSock         string
	vsockPath         string
	vsockCID          uint32
	ingressRegistered bool
	dbInserted        bool
	committed         bool
}

type vmBootTimings struct {
	vmmBoot    time.Duration
	agentReady time.Duration
	bootstrap  time.Duration
}

func validateExposedPorts(ports []uint16, agentPort uint32) ([]uint16, map[uint16]struct{}, error) {
	if agentPort == 0 {
		agentPort = agentproto.DefaultPort
	}
	if len(ports) == 0 {
		return nil, nil, nil
	}
	set := make(map[uint16]struct{}, len(ports))
	out := make([]uint16, 0, len(ports))
	for _, p := range ports {
		if p == 0 || uint32(p) == agentproto.DefaultPort || uint32(p) == agentproto.IngressPort || uint32(p) == agentPort {
			return nil, nil, fmt.Errorf("%w: port %d cannot be exposed", ErrInvalidInput, p)
		}
		if _, dup := set[p]; !dup {
			set[p] = struct{}{}
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out, set, nil
}

func (m *Manager) Create(ctx context.Context, opts CreateOptions) (res Sandbox, retErr error) {
	totalStart := time.Now()
	var (
		id                SandboxID
		volID             volume.VolumeID
		storageStart      time.Time
		storageDone       bool
		storagePrepareDur time.Duration
		timings           vmBootTimings
	)
	defer func() {
		if !storageDone && !storageStart.IsZero() {
			storagePrepareDur = time.Since(storageStart)
		}
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.create",
				"sandbox_id", string(id),
				"volume_id", string(volID),
				"storage_prepare_ms", storagePrepareDur.Milliseconds(),
				"vmm_boot_ms", timings.vmmBoot.Milliseconds(),
				"agent_ready_ms", timings.agentReady.Milliseconds(),
				"bootstrap_ms", timings.bootstrap.Milliseconds(),
				"total_ms", time.Since(totalStart).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.create",
			"sandbox_id", string(id),
			"volume_id", string(volID),
			"storage_prepare_ms", storagePrepareDur.Milliseconds(),
			"vmm_boot_ms", timings.vmmBoot.Milliseconds(),
			"agent_ready_ms", timings.agentReady.Milliseconds(),
			"bootstrap_ms", timings.bootstrap.Milliseconds(),
			"total_ms", time.Since(totalStart).Milliseconds(),
			"error", "",
		)
	}()

	input, err := m.validateCreateInput(ctx, opts)
	if err != nil {
		return Sandbox{}, err
	}
	id = input.id

	ingressPrep, err := m.prepareIngressRoute(id, opts.Ingress, input.exposedPorts, input.exposedPortSet)
	if err != nil {
		return Sandbox{}, err
	}

	storageStart = time.Now()
	volPrep, err := m.prepareCreateVolume(ctx, opts)
	if err != nil {
		return Sandbox{}, err
	}
	volID = volPrep.volID

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		m.rollbackNewVolume(volPrep.createdVolID)
		return Sandbox{}, ErrClosed
	}
	if _, exists := m.sandboxes[id]; exists {
		m.mu.Unlock()
		m.rollbackNewVolume(volPrep.createdVolID)
		return Sandbox{}, fmt.Errorf("%w: %s", ErrAlreadyExists, id)
	}
	m.sandboxes[id] = nil
	m.mu.Unlock()

	st := &createState{
		id:           id,
		createdVolID: volPrep.createdVolID,
	}
	defer m.rollbackCreate(st)

	mountMode := volume.MountModeRW
	if volPrep.readOnly {
		mountMode = volume.MountModeRO
	}
	st.blk, err = m.volumes.OpenBlockMount(ctx, volume.AcquireMountOptions{
		VolumeID: volID,
		Branch:   volPrep.branch,
		Mode:     mountMode,
		HolderID: string(id),
		TTL:      m.leaseTTL,
	})
	if err != nil {
		return Sandbox{}, err
	}

	if err := m.setupRuntimeSockets(ctx, st); err != nil {
		return Sandbox{}, err
	}

	if m.egressMgr != nil {
		att, err := m.egressMgr.Attach(ctx, egress.AttachOptions{
			SandboxID:     string(id),
			PolicyID:      opts.EgressPolicyID,
			InlinePolicy:  opts.InlineEgress,
			InlineSecrets: opts.InlineSecrets,
		})
		if err != nil {
			return Sandbox{}, err
		}
		st.egressAtt = &att
	}

	st.vsockCID, err = m.cids.acquire()
	if err != nil {
		return Sandbox{}, err
	}

	mergedEnv := mergeStartEnv(opts.Env, st.egressAtt)

	startCfg := vmm.StartConfig{
		SandboxID:         string(id),
		WorkDir:           st.sbWorkDir,
		VCPUCount:         opts.VCPUCount,
		MemSizeMiB:        opts.MemSizeMiB,
		KernelImagePath:   opts.KernelImage,
		KernelBootArgs:    opts.KernelBootArgs,
		RootfsVhostSocket: st.blkSrv.SocketPath(),
		RootfsReadOnly:    volPrep.readOnly,
		VsockCID:          st.vsockCID,
		VsockUDSPath:      st.vsockPath,
		AgentPort:         input.agentPort,
	}
	if st.egressAtt != nil {
		startCfg.TapDeviceName = st.egressAtt.TapDeviceName
		startCfg.GuestMAC = st.egressAtt.GuestMAC
		startCfg.GuestIP = st.egressAtt.GuestIP
		startCfg.HostIP = st.egressAtt.HostIP
	}

	storagePrepareDur = time.Since(storageStart)
	storageDone = true

	caCertPath, err := m.bootAndBootstrapVM(ctx, st, startCfg, input.exposedPorts, mergedEnv, &timings)
	if err != nil {
		return Sandbox{}, err
	}

	if ingressPrep.hasRoute {
		if err := m.ingressStore.Register(ingressPrep.route); err != nil {
			return Sandbox{}, err
		}
		st.ingressRegistered = true
	}

	egressPolicyID := opts.EgressPolicyID
	if egressPolicyID == "" && st.egressAtt != nil {
		egressPolicyID = st.egressAtt.PolicyID
	}

	inst := &instance{
		id:                id,
		volumeID:          volID,
		branch:            volPrep.branch,
		readOnly:          volPrep.readOnly,
		vcpuCount:         opts.VCPUCount,
		memSizeMiB:        opts.MemSizeMiB,
		egressPolicyID:    egressPolicyID,
		workDir:           st.sbWorkDir,
		vhostSocket:       st.blkSrv.SocketPath(),
		vsockSocket:       st.vsockPath,
		vsockCID:          st.vsockCID,
		agentPort:         input.agentPort,
		caCertPath:        caCertPath,
		exposedPorts:      input.exposedPorts,
		exposedPortSet:    input.exposedPortSet,
		baseEnv:           formatEnvMap(opts.Env),
		ingressLimiter:    newIngressBucket(m.ingressRateBytesPS),
		ingressRegistered: st.ingressRegistered,
		ingressSummary:    ingressPrep.summary,
		ingressAuthSecret: ingressPrep.authSecret,
		egressAtt:         st.egressAtt,
		createdAt:         time.Now().UTC(),
		blk:               st.blk,
		blkServer:         st.blkSrv,
		vm:                st.vmInst,
		agent:             st.agentCli,
	}

	if m.queries != nil {
		if _, err := m.queries.InsertSandbox(ctx, insertSandboxParams(inst.info())); err != nil {
			if isUniqueViolation(err) {
				return Sandbox{}, fmt.Errorf("%w: %s", ErrAlreadyExists, id)
			}
			return Sandbox{}, fmt.Errorf("sandbox: persist metadata: %w", err)
		}
		st.dbInserted = true
	}

	hbCtx, hbCancel := context.WithCancel(context.Background())
	hbDone := make(chan struct{})
	go m.heartbeatLoop(hbCtx, hbDone, id, st.blk)
	inst.hbCancel = hbCancel
	inst.hbDone = hbDone

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		hbCancel()
		<-hbDone
		return Sandbox{}, ErrClosed
	}
	m.sandboxes[id] = inst
	m.mu.Unlock()

	st.committed = true
	return inst.info(), nil
}

func (m *Manager) validateCreateInput(ctx context.Context, opts CreateOptions) (validatedCreateInput, error) {
	if ctx == nil {
		return validatedCreateInput{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return validatedCreateInput{}, err
	}
	if (opts.Existing == nil) == (opts.NewVolume == nil) {
		return validatedCreateInput{}, fmt.Errorf("%w: exactly one of Existing or NewVolume must be specified", ErrInvalidInput)
	}
	if opts.EgressPolicyID != "" && opts.InlineEgress != nil {
		return validatedCreateInput{}, fmt.Errorf("%w: specify either EgressPolicyID or InlineEgress, not both", ErrInvalidInput)
	}
	if m.egressMgr == nil && (opts.EgressPolicyID != "" || opts.InlineEgress != nil || len(opts.InlineSecrets) > 0) {
		return validatedCreateInput{}, fmt.Errorf("%w: egress options specified but Manager.Egress is nil", ErrInvalidInput)
	}
	if opts.VCPUCount < 0 {
		return validatedCreateInput{}, fmt.Errorf("%w: VCPUCount must not be negative", ErrInvalidInput)
	}
	if opts.MemSizeMiB < 0 {
		return validatedCreateInput{}, fmt.Errorf("%w: MemSizeMiB must not be negative", ErrInvalidInput)
	}

	agentPort := opts.AgentPort
	if agentPort == 0 {
		agentPort = agentproto.DefaultPort
	}
	exposedPorts, exposedPortSet, err := validateExposedPorts(opts.ExposedPorts, agentPort)
	if err != nil {
		return validatedCreateInput{}, err
	}

	var id SandboxID
	if opts.ID != "" {
		if err := ValidateSandboxID(opts.ID); err != nil {
			return validatedCreateInput{}, err
		}
		id = opts.ID
	} else {
		id, err = GenerateSandboxID()
		if err != nil {
			return validatedCreateInput{}, err
		}
	}

	return validatedCreateInput{
		id:             id,
		agentPort:      agentPort,
		exposedPorts:   exposedPorts,
		exposedPortSet: exposedPortSet,
	}, nil
}

func (m *Manager) prepareIngressRoute(id SandboxID, opts *IngressOptions, exposedPorts []uint16, exposedPortSet map[uint16]struct{}) (preparedIngressRoute, error) {
	if opts != nil && m.ingressStore == nil {
		return preparedIngressRoute{}, fmt.Errorf("%w: ingress options specified but Manager.Ingress is nil", ErrInvalidInput)
	}
	if opts != nil && len(exposedPorts) == 0 {
		return preparedIngressRoute{}, fmt.Errorf("%w: ingress options require at least one exposed port", ErrInvalidInput)
	}
	if m.ingressStore != nil && len(exposedPorts) > 0 && opts == nil {
		return preparedIngressRoute{}, fmt.Errorf("%w: exposed ports require Ingress options when Manager.Ingress is configured", ErrInvalidInput)
	}
	if opts == nil {
		return preparedIngressRoute{}, nil
	}

	authSecret := slices.Clone(opts.AuthSecret)
	if !opts.Public && len(authSecret) == 0 {
		authSecret = make([]byte, ingress.MinAuthSecretBytes)
		if _, err := rand.Read(authSecret); err != nil {
			return preparedIngressRoute{}, fmt.Errorf("sandbox: generate ingress auth secret: %w", err)
		}
	}
	route := ingress.Route{
		SandboxID:      string(id),
		ExposedPorts:   exposedPortSet,
		Public:         opts.Public,
		AuthSecret:     authSecret,
		MaxConns:       opts.MaxConns,
		MaxBytesPerSec: opts.MaxBytesPerSec,
	}
	if err := ingress.ValidateRoute(route); err != nil {
		return preparedIngressRoute{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	effectiveMaxConns := route.MaxConns
	if effectiveMaxConns == 0 {
		effectiveMaxConns = ingress.DefaultMaxConns
	}
	summary := &IngressSummary{
		Public:         route.Public,
		MaxConns:       effectiveMaxConns,
		MaxBytesPerSec: route.MaxBytesPerSec,
	}
	var savedSecret []byte
	if !route.Public {
		savedSecret = slices.Clone(authSecret)
	}
	return preparedIngressRoute{
		hasRoute:   true,
		route:      route,
		summary:    summary,
		authSecret: savedSecret,
	}, nil
}

func (m *Manager) prepareCreateVolume(ctx context.Context, opts CreateOptions) (preparedVolume, error) {
	if opts.Existing != nil {
		if err := volume.ValidateVolumeID(opts.Existing.VolumeID); err != nil {
			return preparedVolume{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
		}
		if err := volume.ValidateRefName(opts.Existing.Branch); err != nil {
			return preparedVolume{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
		}
		vol, err := m.volumes.GetVolume(ctx, opts.Existing.VolumeID)
		if err != nil {
			return preparedVolume{}, err
		}
		if vol.Kind != volume.VolumeKindRootfs {
			return preparedVolume{}, fmt.Errorf("%w: volume %s has kind %q", ErrVolumeKindMismatch, vol.ID, vol.Kind)
		}
		return preparedVolume{
			volID:    vol.ID,
			branch:   opts.Existing.Branch,
			readOnly: opts.Existing.ReadOnly,
		}, nil
	}

	if strings.TrimSpace(opts.NewVolume.ImageRef) == "" {
		return preparedVolume{}, fmt.Errorf("%w: NewVolume.ImageRef must not be empty", ErrInvalidInput)
	}
	if m.images == nil {
		return preparedVolume{}, fmt.Errorf("%w: ImageResolver is required for NewVolume", ErrInvalidInput)
	}
	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		return preparedVolume{}, ErrClosed
	}

	src, err := m.images.Resolve(ctx, opts.NewVolume.ImageRef)
	if err != nil {
		return preparedVolume{}, err
	}
	vol, _, err := m.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name:          opts.NewVolume.VolumeName,
		Kind:          volume.VolumeKindRootfs,
		Rootfs:        &src,
		DefaultBranch: opts.NewVolume.DefaultBranch,
		Quota:         opts.NewVolume.Quota,
		Message:       opts.NewVolume.Message,
		Author:        opts.NewVolume.Author,
	})
	if err != nil {
		return preparedVolume{}, err
	}
	return preparedVolume{
		volID:        vol.ID,
		branch:       vol.DefaultBranch,
		createdVolID: vol.ID,
	}, nil
}

func (m *Manager) setupRuntimeSockets(ctx context.Context, st *createState) error {
	st.sbWorkDir = filepath.Join(m.workDir, "sandboxes", string(st.id))
	if err := os.MkdirAll(st.sbWorkDir, 0o700); err != nil {
		return err
	}

	var runtimePaths vmm.RuntimePaths
	if prov, ok := m.vmmDriver.(runtimePathsProvider); ok {
		runtimePaths = prov.SandboxRuntimePaths(string(st.id))
	}
	if runtimePaths.UseJailer {
		st.chrootInstanceDir = filepath.Dir(runtimePaths.ChrootDir)
		if err := os.MkdirAll(runtimePaths.ChrootDir, 0o750); err != nil {
			return err
		}
		if len(runtimePaths.HostRootfsSock) >= maxUDSPathLen {
			return fmt.Errorf("%w: unix socket path %q length %d >= %d", ErrInvalidInput, runtimePaths.HostRootfsSock, len(runtimePaths.HostRootfsSock), maxUDSPathLen)
		}
		if len(runtimePaths.HostVsockPath) >= maxUDSPathLen {
			return fmt.Errorf("%w: unix socket path %q length %d >= %d", ErrInvalidInput, runtimePaths.HostVsockPath, len(runtimePaths.HostVsockPath), maxUDSPathLen)
		}
		st.vhostSock = runtimePaths.HostRootfsSock
		st.vsockPath = runtimePaths.HostVsockPath
	} else {
		var err error
		st.vhostSock, err = shortUDSPath(st.sbWorkDir, "blk")
		if err != nil {
			return err
		}
		st.vsockPath, err = shortUDSPath(st.sbWorkDir, "vsock")
		if err != nil {
			return err
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	var err error
	st.blkSrv, err = m.blockServer.Serve(context.Background(), st.vhostSock, st.blk)
	if err != nil {
		return err
	}
	if runtimePaths.UseJailer {
		if err := os.Chmod(st.vhostSock, 0o660); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("chmod jailer rootfs socket: %w", err)
		}
		if os.Geteuid() == 0 && runtimePaths.GID > 0 {
			if err := os.Chown(st.vhostSock, -1, runtimePaths.GID); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("chown jailer rootfs socket: %w", err)
			}
		}
	}
	return nil
}

func (m *Manager) bootAndBootstrapVM(
	ctx context.Context,
	st *createState,
	startCfg vmm.StartConfig,
	exposedPorts []uint16,
	mergedEnv map[string]string,
	timings *vmBootTimings,
) (string, error) {
	vmmStart := time.Now()
	var err error
	st.vmInst, err = m.vmmDriver.Start(ctx, startCfg)
	timings.vmmBoot = time.Since(vmmStart)
	if err != nil {
		return "", err
	}

	st.agentCli = agentproto.NewDialClient(func(dialCtx context.Context) (io.ReadWriteCloser, error) {
		return st.vmInst.DialGuest(dialCtx, startCfg.AgentPort)
	})
	agentStart := time.Now()
	_, err = st.agentCli.WaitReady(ctx, agentPollInterval)
	timings.agentReady = time.Since(agentStart)
	if err != nil {
		return "", err
	}

	bootReq := agentproto.BootstrapRequest{
		ExposedPorts: exposedPorts,
		Env:          formatEnvMap(mergedEnv),
	}
	if st.egressAtt != nil && len(st.egressAtt.CACertPEM) > 0 {
		bootReq.CACertPEM = st.egressAtt.CACertPEM
	}
	bootStart := time.Now()
	bootResp, err := st.agentCli.Bootstrap(ctx, bootReq)
	timings.bootstrap = time.Since(bootStart)
	if err != nil {
		return "", err
	}
	caCertPath := bootResp.CACertPath
	if len(bootReq.CACertPEM) > 0 && caCertPath == "" {
		caCertPath = defaultGuestCACertPath
	}
	return caCertPath, nil
}

func (m *Manager) rollbackCreate(st *createState) {
	if st.committed {
		return
	}
	if st.ingressRegistered && m.ingressStore != nil {
		m.ingressStore.Unregister(string(st.id))
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	if st.dbInserted && m.queries != nil {
		if _, err := m.queries.DeleteSandbox(cleanCtx, string(st.id)); err != nil {
			m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(st.id), "step", "delete_db", "error", err)
		}
	}
	if st.agentCli != nil {
		if err := st.agentCli.Close(); err != nil {
			m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(st.id), "step", "close_agent", "error", err)
		}
	}
	if st.vmInst != nil {
		if err := st.vmInst.Stop(cleanCtx); err != nil {
			m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(st.id), "step", "stop_vm", "error", err)
		}
	}
	if st.blkSrv != nil {
		if err := st.blkSrv.Close(); err != nil {
			m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(st.id), "step", "close_block_server", "error", err)
		}
	}
	if st.egressAtt != nil && m.egressMgr != nil {
		if err := m.egressMgr.Detach(cleanCtx, string(st.id)); err != nil {
			m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(st.id), "step", "detach_egress", "error", err)
		}
	}
	if st.blk != nil {
		if err := st.blk.Close(cleanCtx); err != nil {
			m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(st.id), "step", "close_block_mount", "error", err)
		}
	}
	if st.vhostSock != "" {
		_ = os.Remove(st.vhostSock)
	}
	if st.vsockPath != "" {
		_ = os.Remove(st.vsockPath)
	}
	if st.sbWorkDir != "" {
		_ = os.RemoveAll(st.sbWorkDir)
	}
	if st.chrootInstanceDir != "" {
		_ = os.RemoveAll(st.chrootInstanceDir)
	}
	if st.vsockCID >= 3 {
		m.cids.release(st.vsockCID)
	}
	m.mu.Lock()
	if m.sandboxes[st.id] == nil {
		delete(m.sandboxes, st.id)
	}
	m.mu.Unlock()
	m.rollbackNewVolume(st.createdVolID)
}

func (m *Manager) heartbeatLoop(ctx context.Context, done chan struct{}, id SandboxID, blk *volume.BlockMount) {
	defer close(done)
	if blk == nil {
		return
	}
	interval := max(m.leaseTTL/3, minHeartbeatInterval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hbCtx, cancel := context.WithTimeout(ctx, interval)
			if _, err := blk.Heartbeat(hbCtx, m.leaseTTL); err != nil && ctx.Err() == nil {
				m.log().Warn("sandbox.heartbeat_failed", "sandbox_id", string(id), "error", err)
			}
			cancel()
		}
	}
}

func (m *Manager) rollbackNewVolume(volID volume.VolumeID) {
	if volID == "" {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	if err := m.volumes.DeleteVolume(cleanCtx, volID); err != nil {
		m.log().Warn("sandbox.rollback_volume_failed", "volume_id", string(volID), "error", err)
	}
}

func shortUDSPath(workDir string, suffix string) (string, error) {
	cand := filepath.Join(workDir, suffix+".sock")
	if len(cand) >= maxUDSPathLen {
		return "", fmt.Errorf("%w: unix socket path %q length %d >= %d", ErrInvalidInput, cand, len(cand), maxUDSPathLen)
	}
	return cand, nil
}
