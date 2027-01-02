package sandbox

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/blk"
	"github.com/starsrc/bowl/internal/sandbox/metadata"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
	"github.com/starsrc/bowl/pkg/idval"
	"github.com/starsrc/bowl/pkg/pg"
)

const (
	idempotencyKeyTTL  = 24 * time.Hour
	reaperInterval     = time.Second
	gracefulShutdownTO = 2 * time.Second
)

var (
	ErrInvalidInput = errors.New("sandbox: invalid input")
	ErrNotFound     = errors.New("sandbox: not found")
	ErrNotRunning   = errors.New("sandbox: not running")

	errIdempotencyHit = errors.New("sandbox: idempotency hit")
)

type State string

const (
	StateStarting State = "starting"
	StateRunning  State = "running"
	StateStopped  State = "stopped"
	StateFailed   State = "failed"
)

type ErrorReason string

const (
	ReasonNone      ErrorReason = ""
	ReasonOOMKilled ErrorReason = "OOMKilled"
	ReasonCrashed   ErrorReason = "Crashed"
	ReasonTimeout   ErrorReason = "Timeout"
)

type CreateSpec struct {
	EnvName         string
	EnvVersion      string
	VCPU            int
	MemoryMB        int
	RootfsSizeBytes int64
	TimeoutSec      int
	Env             map[string]string
	Metadata        map[string]string
	Network         *sbnet.Policy
	IdempotencyKey  string
}

type Sandbox struct {
	ID          string
	EnvName     string
	EnvVersion  string
	State       State
	ErrorReason ErrorReason
	Spec        CreateSpec
	Network     sbnet.Policy
	HostIP      string
	CreatedAt   time.Time
	ExpiresAt   time.Time
}

type ListFilter struct {
	States   []State
	EnvName  string
	Metadata map[string]string
}

type Options struct {
	DB                     *pgxpool.Pool
	Envs                   *env.Store
	FirecrackerBin         string
	KernelImagePath        string
	StateDir               string
	MaxNBDDevices          int
	DefaultVCPU            int
	DefaultMemoryMB        int
	DefaultRootfsSizeBytes int64
	DefaultTimeout         time.Duration
	MaxTimeout             time.Duration
	MetricsInterval        time.Duration
	MetricsRetentionPoints int
	Network                sbnet.ManagerConfig
}

type sandboxHandle struct {
	id          string
	cmd         *exec.Cmd
	exitCh      <-chan struct{}
	agentClient *agentproto.Client
	nbdAtt      *blk.NBDAttachment
	cowDisk     *blk.COWDisk
	cg          *cgroupHandle
	net         *sbnet.SandboxNet
	fifoFile    *os.File
	runDir      string
	ring        *metricRing

	mu          sync.Mutex
	netMu       sync.Mutex
	expiresAt   time.Time
	stopping    atomic.Bool
	cleanupOnce sync.Once
}

type Store struct {
	opts    Options
	fcBin   string
	nbdPool *blk.NBDPool
	netMgr  *sbnet.Manager

	mu     sync.RWMutex
	active map[string]*sandboxHandle
	rings  map[string]*metricRing

	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Envs == nil {
		return nil, fmt.Errorf("%w: Envs must not be nil", ErrInvalidInput)
	}
	if opts.FirecrackerBin == "" || opts.KernelImagePath == "" || opts.StateDir == "" {
		return nil, fmt.Errorf("%w: FirecrackerBin, KernelImagePath, and StateDir are required", ErrInvalidInput)
	}
	if opts.MaxNBDDevices <= 0 || opts.DefaultVCPU <= 0 || opts.DefaultMemoryMB <= 0 || opts.DefaultRootfsSizeBytes <= 0 {
		return nil, fmt.Errorf("%w: resource defaults must be positive", ErrInvalidInput)
	}
	if opts.DefaultTimeout <= 0 || opts.MaxTimeout <= 0 || opts.DefaultTimeout > opts.MaxTimeout {
		return nil, fmt.Errorf("%w: invalid timeout bounds", ErrInvalidInput)
	}
	if opts.MetricsInterval == 0 {
		opts.MetricsInterval = defaultMetricsInterval
	} else if opts.MetricsInterval < 0 {
		return nil, fmt.Errorf("%w: MetricsInterval must be positive", ErrInvalidInput)
	}
	if opts.MetricsRetentionPoints == 0 {
		opts.MetricsRetentionPoints = defaultMetricsRetention
	} else if opts.MetricsRetentionPoints < 0 {
		return nil, fmt.Errorf("%w: MetricsRetentionPoints must be positive", ErrInvalidInput)
	}
	if opts.Network.MaxSlots == 0 {
		opts.Network.MaxSlots = opts.MaxNBDDevices
	}

	fcBin, err := preflightHost(opts.FirecrackerBin, opts.KernelImagePath)
	if err != nil {
		return nil, err
	}
	nbdPool, err := blk.NewNBDPool(opts.MaxNBDDevices)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.StateDir, 0o755); err != nil {
		return nil, fmt.Errorf("sandbox: create state dir: %w", err)
	}
	if err := metadata.Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}

	nowNs := time.Now().UTC().UnixNano()
	if err := sqlcgen.New(opts.DB).ReconcileStaleInstances(ctx, nowNs); err != nil {
		return nil, fmt.Errorf("sandbox: reconcile stale instances: %w", err)
	}
	entries, err := os.ReadDir(opts.StateDir)
	if err != nil {
		return nil, fmt.Errorf("sandbox: read state dir: %w", err)
	}
	for _, entry := range entries {
		_ = os.RemoveAll(filepath.Join(opts.StateDir, entry.Name()))
	}

	netMgr, err := sbnet.NewManager(opts.Network)
	if err != nil {
		return nil, err
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	s := &Store{
		opts:     opts,
		fcBin:    fcBin,
		nbdPool:  nbdPool,
		netMgr:   netMgr,
		active:   make(map[string]*sandboxHandle),
		rings:    make(map[string]*metricRing),
		bgCancel: bgCancel,
	}
	s.bgWG.Add(2)
	go s.reapLoop(bgCtx)
	go s.metricsLoop(bgCtx)
	return s, nil
}

func HasActiveEnv(ctx context.Context, db *pgxpool.Pool, envName, envVersion string) (bool, error) {
	return sqlcgen.New(db).HasActiveEnv(ctx, sqlcgen.HasActiveEnvParams{
		EnvName:    envName,
		EnvVersion: envVersion,
	})
}

func (s *Store) Create(ctx context.Context, spec CreateSpec) (Sandbox, error) {
	if err := idval.Validate(spec.EnvName, "env name", ErrInvalidInput); err != nil {
		return Sandbox{}, err
	}
	u := uuid.New()
	id := hex.EncodeToString(u[:8])
	if spec.VCPU == 0 {
		spec.VCPU = s.opts.DefaultVCPU
	} else if spec.VCPU < 0 {
		return Sandbox{}, fmt.Errorf("%w: vcpu must be positive", ErrInvalidInput)
	}
	if spec.MemoryMB == 0 {
		spec.MemoryMB = s.opts.DefaultMemoryMB
	} else if spec.MemoryMB < 0 {
		return Sandbox{}, fmt.Errorf("%w: memory_mb must be positive", ErrInvalidInput)
	}
	if spec.RootfsSizeBytes == 0 {
		spec.RootfsSizeBytes = s.opts.DefaultRootfsSizeBytes
	} else if spec.RootfsSizeBytes < 0 {
		return Sandbox{}, fmt.Errorf("%w: rootfs_size_bytes must be positive", ErrInvalidInput)
	}
	if spec.TimeoutSec == 0 {
		spec.TimeoutSec = int(s.opts.DefaultTimeout / time.Second)
	} else if spec.TimeoutSec < 0 || time.Duration(spec.TimeoutSec)*time.Second > s.opts.MaxTimeout {
		return Sandbox{}, fmt.Errorf("%w: timeout_sec out of range", ErrInvalidInput)
	}

	var policy sbnet.Policy
	if spec.Network != nil {
		policy = *spec.Network
	}
	if _, err := s.netMgr.CompilePolicy(policy); err != nil {
		return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}

	now := time.Now().UTC()
	if spec.IdempotencyKey != "" {
		row, err := sqlcgen.New(s.opts.DB).GetIdempotentInstance(ctx, sqlcgen.GetIdempotentInstanceParams{
			IdempotencyKey: spec.IdempotencyKey,
			ExpiresAtNs:    now.UnixNano(),
		})
		if err == nil {
			return sandboxFromRow(row)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return Sandbox{}, err
		}
	}

	platform := layer.DefaultPlatform()
	envVer, err := s.opts.Envs.Get(ctx, spec.EnvName, spec.EnvVersion, platform)
	if err != nil {
		if errors.Is(err, env.ErrNotFound) {
			return Sandbox{}, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		if errors.Is(err, env.ErrInvalidInput) {
			return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return Sandbox{}, err
	}
	spec.EnvVersion = envVer.Version

	img, err := s.opts.Envs.OpenImage(ctx, spec.EnvName, spec.EnvVersion, platform, spec.RootfsSizeBytes)
	if err != nil {
		if errors.Is(err, env.ErrInvalidInput) {
			return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return Sandbox{}, err
	}
	spec.RootfsSizeBytes = img.Size()

	envJSON := []byte("{}")
	if len(spec.Env) > 0 {
		envJSON, err = json.Marshal(spec.Env)
		if err != nil {
			return Sandbox{}, err
		}
	}
	metaJSON := []byte("{}")
	if len(spec.Metadata) > 0 {
		metaJSON, err = json.Marshal(spec.Metadata)
		if err != nil {
			return Sandbox{}, err
		}
	}
	netJSON, err := json.Marshal(policy)
	if err != nil {
		return Sandbox{}, err
	}

	sbNet, err := s.netMgr.Setup(ctx, policy)
	if err != nil {
		return Sandbox{}, err
	}

	runDir := filepath.Join(s.opts.StateDir, id)
	var (
		dbInserted  bool
		cowDisk     *blk.COWDisk
		nbdAtt      *blk.NBDAttachment
		cg          *cgroupHandle
		fifoFile    *os.File
		cmd         *exec.Cmd
		exitCh      chan struct{}
		agentClient *agentproto.Client
		started     bool
	)
	defer func() {
		if started {
			return
		}
		if cmd != nil {
			_ = cmd.Process.Kill()
			<-exitCh
		}
		if agentClient != nil {
			_ = agentClient.Close()
		}
		if fifoFile != nil {
			_ = fifoFile.Close()
		}
		if cg != nil {
			_ = cg.remove()
		}
		_ = sbNet.Close()
		if nbdAtt != nil {
			_ = nbdAtt.Detach()
		}
		if cowDisk != nil {
			_ = cowDisk.Close()
		}
		if dbInserted {
			_ = os.RemoveAll(runDir)
			_ = sqlcgen.New(s.opts.DB).UpdateInstanceStateIfActive(context.Background(), sqlcgen.UpdateInstanceStateIfActiveParams{
				ID:          id,
				State:       string(StateFailed),
				ErrorReason: string(ReasonCrashed),
				StoppedAtNs: time.Now().UTC().UnixNano(),
			})
		}
	}()

	now = time.Now().UTC()
	expiresAt := now.Add(time.Duration(spec.TimeoutSec) * time.Second)

	var inserted sqlcgen.SandboxInstance
	err = pg.WriteTx(ctx, s.opts.DB, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		var txErr error
		inserted, txErr = q.InsertInstance(ctx, sqlcgen.InsertInstanceParams{
			ID:              id,
			EnvName:         spec.EnvName,
			EnvVersion:      spec.EnvVersion,
			State:           string(StateStarting),
			ErrorReason:     string(ReasonNone),
			Vcpu:            int32(spec.VCPU),
			MemoryMb:        int32(spec.MemoryMB),
			RootfsSizeBytes: spec.RootfsSizeBytes,
			EnvJson:         envJSON,
			MetadataJson:    metaJSON,
			CreatedAtNs:     now.UnixNano(),
			ExpiresAtNs:     expiresAt.UnixNano(),
			StoppedAtNs:     0,
			NetworkJson:     netJSON,
			HostIp:          sbNet.Slot.HostIP.String(),
		})
		if txErr != nil {
			return txErr
		}
		if spec.IdempotencyKey != "" {
			affected, txErr := q.UpsertIdempotencyKey(ctx, sqlcgen.UpsertIdempotencyKeyParams{
				IdempotencyKey: spec.IdempotencyKey,
				SandboxID:      id,
				ExpiresAtNs:    now.Add(idempotencyKeyTTL).UnixNano(),
				ExpiresAtNs_2:  now.UnixNano(),
			})
			if txErr != nil {
				return txErr
			}
			if affected == 0 {
				return errIdempotencyHit
			}
		}
		return nil
	})
	if errors.Is(err, errIdempotencyHit) {
		row, getErr := sqlcgen.New(s.opts.DB).GetIdempotentInstance(ctx, sqlcgen.GetIdempotentInstanceParams{
			IdempotencyKey: spec.IdempotencyKey,
			ExpiresAtNs:    now.UnixNano(),
		})
		if getErr != nil {
			return Sandbox{}, getErr
		}
		return sandboxFromRow(row)
	}
	if err != nil {
		return Sandbox{}, err
	}
	dbInserted = true

	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return Sandbox{}, err
	}
	cowDisk, err = blk.OpenCOWDisk(img, filepath.Join(runDir, "rootfs.delta"))
	if err != nil {
		return Sandbox{}, err
	}
	nbdAtt, err = s.nbdPool.Attach(ctx, cowDisk)
	if err != nil {
		return Sandbox{}, err
	}
	cg, err = createCgroup(id, spec.VCPU, spec.MemoryMB)
	if err != nil {
		return Sandbox{}, err
	}
	metricsFIFOPath := filepath.Join(runDir, "metrics.fifo")
	fifoFile, err = openMetricsFIFO(metricsFIFOPath)
	if err != nil {
		return Sandbox{}, err
	}
	apiSock := filepath.Join(runDir, "api.sock")
	vsockPath := filepath.Join(runDir, "vsock.sock")

	cmd, err = startFirecracker(s.fcBin, apiSock, cg, sbNet.NetNSFD())
	if err != nil {
		return Sandbox{}, err
	}
	exitCh = make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exitCh)
	}()

	sockTicker := time.NewTicker(10 * time.Millisecond)
	defer sockTicker.Stop()
	for {
		if _, statErr := os.Stat(apiSock); statErr == nil {
			break
		}
		select {
		case <-exitCh:
			return Sandbox{}, errors.New("sandbox: firecracker exited before api socket ready")
		case <-ctx.Done():
			return Sandbox{}, ctx.Err()
		case <-sockTicker.C:
		}
	}

	if err := newFirecrackerClient(apiSock).configureAndStart(ctx, firecrackerConfig{
		KernelImagePath: s.opts.KernelImagePath,
		BootArgs:        "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda rw init=" + env.SystemAgentBinPath,
		RootfsPath:      nbdAtt.DevicePath,
		VsockUDSPath:    vsockPath,
		VCPU:            spec.VCPU,
		MemoryMB:        spec.MemoryMB,
		MetricsFIFOPath: metricsFIFOPath,
		NetIface: firecrackerNetIface{
			IfaceID:     "eth0",
			HostDevName: sbnet.TapName,
			GuestMAC:    sbnet.GuestMAC,
		},
	}); err != nil {
		return Sandbox{}, err
	}
	if err := cg.isolateVCPUs(cmd.Process.Pid, spec.VCPU); err != nil {
		return Sandbox{}, err
	}

	agentClient = agentproto.NewClient(vsockPath)
	mergedEnv := make(map[string]string, len(envVer.Runtime.Env)+len(spec.Env)+1)
	for k, v := range envVer.Runtime.Env {
		mergedEnv[k] = v
	}
	if len(envVer.Runtime.Path) > 0 {
		joined := strings.Join(envVer.Runtime.Path, ":")
		if prev := mergedEnv["PATH"]; prev != "" {
			mergedEnv["PATH"] = joined + ":" + prev
		} else {
			mergedEnv["PATH"] = joined
		}
	}
	for k, v := range spec.Env {
		mergedEnv[k] = v
	}

	initReq := agentproto.InitRequest{
		SandboxID: id,
		Env:       mergedEnv,
		Workdir:   envVer.Runtime.Workdir,
		User:      envVer.Runtime.User,
		Network: &agentproto.GuestNetConfig{
			IP:         sbnet.GuestCIDR,
			Gateway:    sbnet.TapGatewayIP,
			DNSServers: []string{sbnet.TapGatewayIP},
		},
	}
	initTicker := time.NewTicker(20 * time.Millisecond)
	defer initTicker.Stop()
	for {
		initReq.UnixTimeNano = time.Now().UnixNano()
		if err := agentClient.Init(ctx, initReq); err == nil {
			break
		}
		select {
		case <-exitCh:
			return Sandbox{}, errors.New("sandbox: firecracker exited during guest init")
		case <-ctx.Done():
			return Sandbox{}, ctx.Err()
		case <-initTicker.C:
		}
	}

	if err := sqlcgen.New(s.opts.DB).UpdateInstanceStateIfActive(ctx, sqlcgen.UpdateInstanceStateIfActiveParams{
		ID:          id,
		State:       string(StateRunning),
		ErrorReason: string(ReasonNone),
		StoppedAtNs: 0,
	}); err != nil {
		return Sandbox{}, err
	}

	ring := newMetricRing(s.opts.MetricsRetentionPoints)
	h := &sandboxHandle{
		id:          id,
		cmd:         cmd,
		exitCh:      exitCh,
		agentClient: agentClient,
		nbdAtt:      nbdAtt,
		cowDisk:     cowDisk,
		cg:          cg,
		net:         sbNet,
		fifoFile:    fifoFile,
		runDir:      runDir,
		ring:        ring,
		expiresAt:   expiresAt,
	}

	s.mu.Lock()
	s.active[id] = h
	s.rings[id] = ring
	s.mu.Unlock()
	started = true

	go func() {
		<-h.exitCh
		if !h.stopping.CompareAndSwap(false, true) {
			return
		}
		reason := ReasonCrashed
		if h.cg.oomKilled() {
			reason = ReasonOOMKilled
		}
		s.mu.Lock()
		delete(s.active, h.id)
		s.mu.Unlock()
		_ = h.cleanup(s.opts.DB, StateFailed, reason)
	}()

	inserted.State = string(StateRunning)
	return sandboxFromRow(inserted)
}

func (s *Store) NewBuildExecutor(workDir string) (*BuildExecutor, error) {
	return NewBuildExecutor(BuildExecutorOptions{
		FirecrackerBin:  s.fcBin,
		KernelImagePath: s.opts.KernelImagePath,
		WorkDir:         workDir,
		NBDPool:         s.nbdPool,
		NetMgr:          s.netMgr,
		VCPU:            s.opts.DefaultVCPU,
		MemoryMB:        s.opts.DefaultMemoryMB,
		DiffDiskBytes:   s.opts.DefaultRootfsSizeBytes,
		Timeout:         s.opts.DefaultTimeout,
	})
}

func (s *Store) Get(ctx context.Context, id string) (Sandbox, error) {
	row, err := sqlcgen.New(s.opts.DB).GetInstance(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Sandbox{}, ErrNotFound
	}
	if err != nil {
		return Sandbox{}, err
	}
	return sandboxFromRow(row)
}

func (s *Store) List(ctx context.Context, filter ListFilter) ([]Sandbox, error) {
	states := make([]string, len(filter.States))
	for i, st := range filter.States {
		states[i] = string(st)
	}
	metaJSON := []byte("{}")
	if len(filter.Metadata) > 0 {
		var err error
		metaJSON, err = json.Marshal(filter.Metadata)
		if err != nil {
			return nil, err
		}
	}
	rows, err := sqlcgen.New(s.opts.DB).ListInstances(ctx, sqlcgen.ListInstancesParams{
		States:       states,
		EnvName:      filter.EnvName,
		MetadataJson: metaJSON,
	})
	if err != nil {
		return nil, err
	}
	out := make([]Sandbox, len(rows))
	for i, row := range rows {
		sb, err := sandboxFromRow(row)
		if err != nil {
			return nil, err
		}
		out[i] = sb
	}
	return out, nil
}

func (s *Store) SetTimeout(ctx context.Context, id string, timeout time.Duration) (Sandbox, error) {
	if timeout <= 0 || timeout > s.opts.MaxTimeout {
		return Sandbox{}, fmt.Errorf("%w: timeout must be in (0, %s]", ErrInvalidInput, s.opts.MaxTimeout)
	}
	s.mu.RLock()
	h, ok := s.active[id]
	s.mu.RUnlock()
	if !ok {
		if _, err := s.Get(ctx, id); err != nil {
			return Sandbox{}, err
		}
		return Sandbox{}, ErrNotRunning
	}

	newExpiresAt := time.Now().UTC().Add(timeout)
	row, err := sqlcgen.New(s.opts.DB).UpdateInstanceExpiresAt(ctx, sqlcgen.UpdateInstanceExpiresAtParams{
		ID:          id,
		ExpiresAtNs: newExpiresAt.UnixNano(),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Sandbox{}, ErrNotRunning
	}
	if err != nil {
		return Sandbox{}, err
	}
	h.mu.Lock()
	h.expiresAt = newExpiresAt
	h.mu.Unlock()
	return sandboxFromRow(row)
}

func (s *Store) UpdateNetwork(ctx context.Context, id string, policy sbnet.Policy) (Sandbox, error) {
	if _, err := s.netMgr.CompilePolicy(policy); err != nil {
		return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	s.mu.RLock()
	h, ok := s.active[id]
	s.mu.RUnlock()
	if !ok {
		if _, err := s.Get(ctx, id); err != nil {
			return Sandbox{}, err
		}
		return Sandbox{}, ErrNotRunning
	}

	netJSON, err := json.Marshal(policy)
	if err != nil {
		return Sandbox{}, err
	}

	h.netMu.Lock()
	defer h.netMu.Unlock()
	if h.stopping.Load() {
		return Sandbox{}, ErrNotRunning
	}
	if err := h.net.UpdatePolicy(policy); err != nil {
		return Sandbox{}, err
	}
	row, err := sqlcgen.New(s.opts.DB).UpdateInstanceNetwork(ctx, sqlcgen.UpdateInstanceNetworkParams{
		ID:          id,
		NetworkJson: netJSON,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Sandbox{}, ErrNotRunning
	}
	if err != nil {
		return Sandbox{}, err
	}
	return sandboxFromRow(row)
}

func (s *Store) activeHandle(ctx context.Context, id string) (*sandboxHandle, error) {
	s.mu.RLock()
	h, ok := s.active[id]
	s.mu.RUnlock()
	if !ok {
		if _, err := s.Get(ctx, id); err != nil {
			return nil, err
		}
		return nil, ErrNotRunning
	}
	if h.stopping.Load() {
		return nil, ErrNotRunning
	}
	return h, nil
}

func mapAgentErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, agentproto.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, agentproto.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	default:
		return err
	}
}

func (s *Store) Exec(ctx context.Context, id string, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return agentproto.ExecResponse{}, err
	}
	resp, err := h.agentClient.Exec(ctx, req)
	return resp, mapAgentErr(err)
}

func (s *Store) StartCommand(ctx context.Context, id string, req agentproto.CommandRequest) (agentproto.ProcessInfo, error) {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return agentproto.ProcessInfo{}, err
	}
	resp, err := h.agentClient.StartCommand(ctx, req)
	return resp, mapAgentErr(err)
}

func (s *Store) StreamCommand(ctx context.Context, id string, req agentproto.CommandRequest, onEvent func(agentproto.CommandEvent) error) error {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	return mapAgentErr(h.agentClient.StreamCommand(ctx, req, onEvent))
}

func (s *Store) ListCommands(ctx context.Context, id string) ([]agentproto.ProcessInfo, error) {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return nil, err
	}
	resp, err := h.agentClient.ListCommands(ctx)
	return resp, mapAgentErr(err)
}

func (s *Store) AttachCommand(ctx context.Context, id string, pid int, onEvent func(agentproto.CommandEvent) error) error {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	return mapAgentErr(h.agentClient.AttachCommand(ctx, pid, onEvent))
}

func (s *Store) SendStdin(ctx context.Context, id string, pid int, req agentproto.StdinRequest) error {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	return mapAgentErr(h.agentClient.SendStdin(ctx, pid, req))
}

func (s *Store) KillCommand(ctx context.Context, id string, pid int, req agentproto.KillRequest) error {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	return mapAgentErr(h.agentClient.KillCommand(ctx, pid, req))
}

func (s *Store) CreatePTY(ctx context.Context, id string, req agentproto.PTYRequest) (agentproto.ProcessInfo, error) {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return agentproto.ProcessInfo{}, err
	}
	resp, err := h.agentClient.CreatePTY(ctx, req)
	return resp, mapAgentErr(err)
}

func (s *Store) AttachPTY(ctx context.Context, id string, pid int) (net.Conn, error) {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return nil, err
	}
	conn, err := h.agentClient.AttachPTY(ctx, pid)
	return conn, mapAgentErr(err)
}

func (s *Store) ResizePTY(ctx context.Context, id string, pid int, req agentproto.PTYResizeRequest) error {
	h, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	return mapAgentErr(h.agentClient.ResizePTY(ctx, pid, req))
}

func (s *Store) Kill(ctx context.Context, id string) error {
	s.mu.Lock()
	h, ok := s.active[id]
	if ok {
		h.stopping.Store(true)
		delete(s.active, id)
	}
	s.mu.Unlock()
	if !ok {
		if _, err := s.Get(ctx, id); err != nil {
			return err
		}
		return nil
	}
	return s.stopHandle(ctx, h, StateStopped, ReasonNone)
}

func (s *Store) Close(ctx context.Context) error {
	s.bgCancel()
	s.bgWG.Wait()

	s.mu.Lock()
	handles := make([]*sandboxHandle, 0, len(s.active))
	for id, h := range s.active {
		h.stopping.Store(true)
		delete(s.active, id)
		handles = append(handles, h)
	}
	s.mu.Unlock()

	var retErr error
	for _, h := range handles {
		retErr = errors.Join(retErr, s.stopHandle(ctx, h, StateStopped, ReasonNone))
	}
	return errors.Join(retErr, s.netMgr.Close())
}

func (s *Store) reapLoop(ctx context.Context) {
	defer s.bgWG.Done()
	ticker := time.NewTicker(reaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			nowUTC := now.UTC()
			s.mu.Lock()
			var expired []*sandboxHandle
			for id, h := range s.active {
				h.mu.Lock()
				exp := h.expiresAt
				h.mu.Unlock()
				if !nowUTC.Before(exp) {
					h.stopping.Store(true)
					delete(s.active, id)
					expired = append(expired, h)
				}
			}
			s.mu.Unlock()

			for _, h := range expired {
				_ = s.stopHandle(ctx, h, StateFailed, ReasonTimeout)
			}
		}
	}
}

func (s *Store) stopHandle(ctx context.Context, h *sandboxHandle, finalState State, reason ErrorReason) error {
	shutdownCtx, cancel := context.WithTimeout(ctx, gracefulShutdownTO)
	_ = h.agentClient.Shutdown(shutdownCtx)
	cancel()

	timer := time.NewTimer(gracefulShutdownTO)
	select {
	case <-h.exitCh:
		timer.Stop()
	case <-timer.C:
		_ = h.cmd.Process.Kill()
		<-h.exitCh
	}
	return h.cleanup(s.opts.DB, finalState, reason)
}

func (h *sandboxHandle) cleanup(db *pgxpool.Pool, finalState State, reason ErrorReason) error {
	var retErr error
	h.cleanupOnce.Do(func() {
		h.netMu.Lock()
		netErr := h.net.Close()
		h.netMu.Unlock()
		retErr = errors.Join(
			h.agentClient.Close(),
			h.fifoFile.Close(),
			h.cg.remove(),
			netErr,
			h.nbdAtt.Detach(),
			h.cowDisk.Close(),
			os.RemoveAll(h.runDir),
			sqlcgen.New(db).UpdateInstanceStateIfActive(context.Background(), sqlcgen.UpdateInstanceStateIfActiveParams{
				ID:          h.id,
				State:       string(finalState),
				ErrorReason: string(reason),
				StoppedAtNs: time.Now().UTC().UnixNano(),
			}),
		)
	})
	return retErr
}

func sandboxFromRow(row sqlcgen.SandboxInstance) (Sandbox, error) {
	var envMap map[string]string
	if err := json.Unmarshal(row.EnvJson, &envMap); err != nil {
		return Sandbox{}, err
	}
	var metaMap map[string]string
	if err := json.Unmarshal(row.MetadataJson, &metaMap); err != nil {
		return Sandbox{}, err
	}
	var netPolicy sbnet.Policy
	if err := json.Unmarshal(row.NetworkJson, &netPolicy); err != nil {
		return Sandbox{}, err
	}
	return Sandbox{
		ID:          row.ID,
		EnvName:     row.EnvName,
		EnvVersion:  row.EnvVersion,
		State:       State(row.State),
		ErrorReason: ErrorReason(row.ErrorReason),
		Spec: CreateSpec{
			EnvName:         row.EnvName,
			EnvVersion:      row.EnvVersion,
			VCPU:            int(row.Vcpu),
			MemoryMB:        int(row.MemoryMb),
			RootfsSizeBytes: row.RootfsSizeBytes,
			TimeoutSec:      int((row.ExpiresAtNs - row.CreatedAtNs) / int64(time.Second)),
			Env:             envMap,
			Metadata:        metaMap,
		},
		Network:   netPolicy,
		HostIP:    row.HostIp,
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
		ExpiresAt: time.Unix(0, row.ExpiresAtNs).UTC(),
	}, nil
}
