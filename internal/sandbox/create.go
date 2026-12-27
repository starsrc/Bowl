package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

const (
	agentPollInterval = 20 * time.Millisecond
	maxUDSPathLen     = 100
)

type ExistingVolumeSpec struct {
	VolumeID volume.VolumeID
	Branch   string
	CommitID volume.CommitID
	ReadOnly bool
}

type NewRootfsVolumeSpec struct {
	ImageRef      string
	VolumeName    string
	Quota         volume.Quota
	DefaultBranch string
	Message       string
	Author        string
}

type CreateOptions struct {
	ID             ID
	Existing       *ExistingVolumeSpec
	NewVolume      *NewRootfsVolumeSpec
	EgressPolicyID egress.PolicyID
	InlineEgress   *egress.Policy
	InlineSecrets  []egress.InlineSecret
	VCPUCount      int
	MemSizeMiB     int
	KernelImage    string
	KernelBootArgs string
	AgentPort      uint32
	ExposedPorts   []uint16
	Ingress        *IngressOptions
	Env            map[string]string
}

type runtimePathsProvider interface {
	SandboxRuntimePaths(sandboxID string) vmm.RuntimePaths
}

type validatedCreateInput struct {
	id             ID
	agentPort      uint32
	exposedPorts   []uint16
	exposedPortSet map[uint16]struct{}
}

type preparedVolume struct {
	volID        volume.VolumeID
	branch       string
	commitID     volume.CommitID
	readOnly     bool
	createdVolID volume.VolumeID
}

type createState struct {
	id                ID
	reserved          bool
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

type createTelemetry struct {
	id                ID
	volID             volume.VolumeID
	storageStart      time.Time
	storageDone       bool
	storagePrepareDur time.Duration
	vmmBoot           time.Duration
	agentReady        time.Duration
	bootstrap         time.Duration
}

func (m *Manager) Create(ctx context.Context, opts CreateOptions) (res Sandbox, retErr error) {
	totalStart := time.Now()
	var tele createTelemetry
	defer func() {
		if !tele.storageDone && !tele.storageStart.IsZero() {
			tele.storagePrepareDur = time.Since(tele.storageStart)
		}
		m.logOp(ctx, "sandbox.create", retErr,
			"sandbox_id", string(tele.id),
			"volume_id", string(tele.volID),
			"storage_prepare_ms", tele.storagePrepareDur.Milliseconds(),
			"vmm_boot_ms", tele.vmmBoot.Milliseconds(),
			"agent_ready_ms", tele.agentReady.Milliseconds(),
			"bootstrap_ms", tele.bootstrap.Milliseconds(),
			"total_ms", time.Since(totalStart).Milliseconds(),
		)
	}()

	res, err := m.create(ctx, opts, &tele)
	if err != nil {
		return Sandbox{}, wrapSubpackageErr("create", err)
	}
	return res, nil
}

func (m *Manager) create(ctx context.Context, opts CreateOptions, tele *createTelemetry) (Sandbox, error) {
	input, err := m.validateCreateInput(ctx, opts)
	if err != nil {
		return Sandbox{}, err
	}
	tele.id = input.id

	ingressPrep, err := m.prepareIngressRoute(input.id, opts.Ingress, input.exposedPorts, input.exposedPortSet)
	if err != nil {
		return Sandbox{}, err
	}

	tele.storageStart = time.Now()
	volPrep, err := m.prepareCreateVolume(ctx, opts)
	if err != nil {
		return Sandbox{}, err
	}
	tele.volID = volPrep.volID

	st := &createState{
		id:           input.id,
		createdVolID: volPrep.createdVolID,
	}
	defer m.rollbackCreate(st)

	if err := m.reserveSandboxID(input.id); err != nil {
		return Sandbox{}, err
	}
	st.reserved = true

	mountMode := volume.MountModeRW
	if volPrep.readOnly {
		mountMode = volume.MountModeRO
	}
	st.blk, err = m.volumes.OpenBlockMount(ctx, volume.AcquireMountOptions{
		VolumeID: volPrep.volID,
		Branch:   volPrep.branch,
		CommitID: volPrep.commitID,
		Mode:     mountMode,
		HolderID: string(input.id),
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
			SandboxID:     string(input.id),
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
		SandboxID:         string(input.id),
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

	tele.storagePrepareDur = time.Since(tele.storageStart)
	tele.storageDone = true

	caCertPath, err := m.bootAndBootstrapVM(ctx, st, startCfg, input.exposedPorts, mergedEnv, tele)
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
		id:                input.id,
		volumeID:          volPrep.volID,
		branch:            volPrep.branch,
		commitID:          volPrep.commitID,
		readOnly:          volPrep.readOnly,
		vcpuCount:         opts.VCPUCount,
		memSizeMiB:        opts.MemSizeMiB,
		egressPolicyID:    egressPolicyID,
		workDir:           st.sbWorkDir,
		chrootInstanceDir: st.chrootInstanceDir,
		vhostSocket:       st.blkSrv.SocketPath(),
		vsockSocket:       st.vsockPath,
		vsockCID:          st.vsockCID,
		agentPort:         input.agentPort,
		caCertPath:        caCertPath,
		exposedPorts:      input.exposedPorts,
		exposedPortSet:    input.exposedPortSet,
		baseEnv:           formatEnvMap(opts.Env),
		ingressLimiter:    newIngressBucket(m.ingressRateBytesPerSec),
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

	if err := m.persistSandbox(ctx, inst.info()); err != nil {
		return Sandbox{}, err
	}
	st.dbInserted = m.hasMetadataStore()

	hbCtx, hbCancel := context.WithCancel(context.Background())
	hbDone := make(chan struct{})

	var (
		flushCtx    context.Context
		flushCancel context.CancelFunc
		flushDone   chan struct{}
		flushNotify chan struct{}
		notifyFn    func()
	)
	if !volPrep.readOnly && m.blockFlushThresholdBytes > 0 && st.blk != nil {
		flushCtx, flushCancel = context.WithCancel(context.Background())
		flushDone = make(chan struct{})
		flushNotify = make(chan struct{}, 1)
		notifyFn = func() {
			select {
			case flushNotify <- struct{}{}:
			default:
			}
		}
		st.blk.SetDirtyThresholdCallback(m.blockFlushThresholdBytes, notifyFn)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		hbCancel()
		if flushCancel != nil {
			flushCancel()
		}
		if st.blk != nil {
			st.blk.SetDirtyThresholdCallback(0, nil)
		}
		return Sandbox{}, ErrClosed
	}
	inst.hbCancel = hbCancel
	inst.hbDone = hbDone
	inst.flushCancel = flushCancel
	inst.flushDone = flushDone
	inst.flushNotify = flushNotify
	delete(m.creating, input.id)
	m.sandboxes[input.id] = inst
	m.mu.Unlock()

	go m.heartbeatLoop(hbCtx, hbDone, input.id, st.blk)
	if flushDone != nil {
		if st.blk.ActiveDirtyBytes() >= m.blockFlushThresholdBytes {
			notifyFn()
		}
		go m.autoFlushLoop(flushCtx, flushDone, inst)
	}
	st.committed = true
	return inst.info(), nil
}

func (m *Manager) reserveSandboxID(id ID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	if _, exists := m.sandboxes[id]; exists {
		return fmt.Errorf("%w: %s", ErrAlreadyExists, id)
	}
	if _, creating := m.creating[id]; creating {
		return fmt.Errorf("%w: %s", ErrAlreadyExists, id)
	}
	if m.creating == nil {
		m.creating = make(map[ID]struct{})
	}
	m.creating[id] = struct{}{}
	return nil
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

	var id ID
	if opts.ID != "" {
		if err := opts.ID.Validate(); err != nil {
			return validatedCreateInput{}, err
		}
		id = opts.ID
	} else {
		id, err = generateID()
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

func (m *Manager) prepareCreateVolume(ctx context.Context, opts CreateOptions) (preparedVolume, error) {
	if opts.Existing != nil {
		if err := volume.ValidateVolumeID(opts.Existing.VolumeID); err != nil {
			return preparedVolume{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		if opts.Existing.CommitID != "" {
			if opts.Existing.Branch != "" {
				return preparedVolume{}, fmt.Errorf("%w: cannot specify both Branch and CommitID", ErrInvalidInput)
			}
		} else if opts.Existing.Branch != "" {
			if err := volume.ValidateRefName(opts.Existing.Branch); err != nil {
				return preparedVolume{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
			}
		}
		vol, err := m.volumes.GetVolume(ctx, opts.Existing.VolumeID)
		if err != nil {
			return preparedVolume{}, err
		}
		if vol.Kind != volume.KindRootfs {
			return preparedVolume{}, fmt.Errorf("%w: volume %s has kind %q", ErrVolumeKindMismatch, vol.ID, vol.Kind)
		}
		branch := opts.Existing.Branch
		if opts.Existing.CommitID == "" && branch == "" {
			branch = vol.DefaultBranch
		}
		return preparedVolume{
			volID:    vol.ID,
			branch:   branch,
			commitID: opts.Existing.CommitID,
			readOnly: opts.Existing.ReadOnly,
		}, nil
	}

	if strings.TrimSpace(opts.NewVolume.ImageRef) == "" {
		return preparedVolume{}, fmt.Errorf("%w: NewVolume.ImageRef must not be empty", ErrInvalidInput)
	}
	if m.images == nil {
		return preparedVolume{}, fmt.Errorf("%w: ImageResolver is required for NewVolume", ErrInvalidInput)
	}
	if m.isClosed() {
		return preparedVolume{}, ErrClosed
	}

	src, err := m.images(ctx, opts.NewVolume.ImageRef)
	if err != nil {
		return preparedVolume{}, err
	}
	vol, _, err := m.volumes.CreateVolume(ctx, volume.CreateOptions{
		Name:          opts.NewVolume.VolumeName,
		Kind:          volume.KindRootfs,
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
		if err := validateUDSPath(runtimePaths.HostRootfsSock); err != nil {
			return err
		}
		if err := validateUDSPath(runtimePaths.HostVsockPath); err != nil {
			return err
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
	st.blkSrv, err = m.blockDriver.Serve(context.Background(), st.vhostSock, st.blk)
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
	tele *createTelemetry,
) (string, error) {
	vmmStart := time.Now()
	var err error
	st.vmInst, err = m.vmmDriver.Start(ctx, startCfg)
	tele.vmmBoot = time.Since(vmmStart)
	if err != nil {
		return "", err
	}

	st.agentCli = agentproto.NewClient(func(dialCtx context.Context) (io.ReadWriteCloser, error) {
		return st.vmInst.DialGuest(dialCtx, startCfg.AgentPort)
	})
	agentStart := time.Now()
	_, err = st.agentCli.WaitReady(ctx, agentPollInterval)
	tele.agentReady = time.Since(agentStart)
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
	tele.bootstrap = time.Since(bootStart)
	if err != nil {
		return "", err
	}
	caCertPath := bootResp.CACertPath
	if len(bootReq.CACertPEM) > 0 && caCertPath == "" {
		caCertPath = agentproto.DefaultCACertPath
	}
	return caCertPath, nil
}

func (m *Manager) rollbackCreate(st *createState) {
	if st.committed {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()

	warnStep := func(step string, err error) {
		m.log().Warn("sandbox.create_rollback_failed",
			"sandbox_id", string(st.id),
			"step", step,
			"error", err,
		)
	}

	if st.dbInserted {
		if err := m.deletePersistedSandbox(cleanCtx, st.id); err != nil {
			warnStep("delete_db", err)
		}
	}

	m.cleanupRuntimeResources(cleanCtx, cleanCtx, runtimeResources{
		id:                st.id,
		ingressRegistered: st.ingressRegistered,
		agent:             st.agentCli,
		vm:                st.vmInst,
		blkServer:         st.blkSrv,
		egressAttached:    st.egressAtt != nil,
		blk:               st.blk,
		workDir:           st.sbWorkDir,
		chrootInstanceDir: st.chrootInstanceDir,
		vhostSocket:       st.vhostSock,
		vsockSocket:       st.vsockPath,
		vsockCID:          st.vsockCID,
	}, warnStep)

	if st.reserved {
		m.mu.Lock()
		delete(m.creating, st.id)
		m.mu.Unlock()
	}
	m.rollbackNewVolume(cleanCtx, st.createdVolID)
}

func (m *Manager) rollbackNewVolume(cleanCtx context.Context, volID volume.VolumeID) {
	if volID == "" {
		return
	}
	if err := m.volumes.DeleteVolume(cleanCtx, volID); err != nil {
		m.log().Warn("sandbox.rollback_volume_failed", "volume_id", string(volID), "error", err)
	}
}

func validateUDSPath(path string) error {
	if len(path) >= maxUDSPathLen {
		return fmt.Errorf("%w: unix socket path %q length %d >= %d", ErrInvalidInput, path, len(path), maxUDSPathLen)
	}
	return nil
}

func shortUDSPath(workDir, suffix string) (string, error) {
	cand := filepath.Join(workDir, suffix+".sock")
	if err := validateUDSPath(cand); err != nil {
		return "", err
	}
	return cand, nil
}
