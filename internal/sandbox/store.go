package sandbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
	"golang.org/x/crypto/ssh"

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
	pauseTimeout       = 30 * time.Second
	pausedStateSubdir  = "paused"
	RetryAfterSeconds  = 1
)

var (
	ErrInvalidInput  = errors.New("sandbox: invalid input")
	ErrNotFound      = errors.New("sandbox: not found")
	ErrNotRunning    = errors.New("sandbox: not running")
	ErrTransitioning = errors.New("sandbox: state transition in progress")

	errIdempotencyHit = errors.New("sandbox: idempotency hit")
)

type State string

const (
	StateStarting     State = "starting"
	StateRunning      State = "running"
	StatePausing      State = "pausing"
	StatePaused       State = "paused"
	StateResuming     State = "resuming"
	StateSnapshotting State = "snapshotting"
	StateRollingBack  State = "rolling_back"
	StateStopped      State = "stopped"
	StateFailed       State = "failed"
)

type TimeoutAction string

const (
	TimeoutActionKill  TimeoutAction = "kill"
	TimeoutActionPause TimeoutAction = "pause"
)

type LifecyclePolicy struct {
	OnTimeout  TimeoutAction `json:"on_timeout,omitempty"`
	AutoResume bool          `json:"auto_resume,omitempty"`
}

type ErrorReason string

const (
	ReasonNone      ErrorReason = ""
	ReasonOOMKilled ErrorReason = "OOMKilled"
	ReasonCrashed   ErrorReason = "Crashed"
)

type CreateSpec struct {
	EnvName         string
	EnvVersion      string
	VCPU            int
	MemoryMB        int
	RootfsSizeBytes int64
	TTL             time.Duration
	IdleTimeout     *time.Duration
	Lifecycle       LifecyclePolicy
	Env             map[string]string
	Metadata        map[string]string
	Network         *sbnet.Policy
	IdempotencyKey  string
}

type Sandbox struct {
	ID           string
	EnvName      string
	EnvVersion   string
	State        State
	ErrorReason  ErrorReason
	Spec         CreateSpec
	Network      sbnet.Policy
	HostIP       string
	AccessToken  string
	CreatedAt    time.Time
	LastActiveAt time.Time
	PausedAt     time.Time
	ExpiresAt    time.Time
}

type SSHKey struct {
	ID          string
	Fingerprint string
	PublicKey   string
	CreatedAt   time.Time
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
	DefaultIdleTimeout     time.Duration
	MaxTTL                 time.Duration
	BuildTimeout           time.Duration
	MetricsInterval        time.Duration
	MetricsRetentionPoints int
	Network                sbnet.ManagerConfig
}

type sandboxHandle struct {
	id          string
	cmd         *exec.Cmd
	exitCh      <-chan struct{}
	agentClient *agentproto.Client
	uffdPager   *uffdPager
	nbdAtt      *blk.NBDAttachment
	cowDisk     *blk.COWDisk
	cg          *cgroupHandle
	net         *sbnet.SandboxNet
	fifoFile    *os.File
	runDir      string
	pauseDir    string
	ring        *metricRing

	mu           sync.Mutex
	netMu        sync.Mutex
	expiresAt    time.Time
	idleTimeout  time.Duration
	lifecycle    LifecyclePolicy
	lastActiveNs atomic.Int64
	inFlightOps  atomic.Int32
	accessToken  string
	sshKeys      map[string][]byte
	stopping     atomic.Bool
	cleanupOnce  sync.Once
}

type Store struct {
	opts     Options
	fcBin    string
	kernelID string
	nbdPool  *blk.NBDPool
	netMgr   *sbnet.Manager

	mu          sync.RWMutex
	active      map[string]*sandboxHandle
	transitions map[string]State
	rings       map[string]*metricRing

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
	if opts.DefaultIdleTimeout < 0 || opts.MaxTTL < 0 || opts.BuildTimeout <= 0 {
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

	var err error
	if opts.KernelImagePath, err = filepath.Abs(opts.KernelImagePath); err != nil {
		return nil, err
	}
	if opts.StateDir, err = filepath.Abs(opts.StateDir); err != nil {
		return nil, err
	}
	fcBin, err := preflightHost(opts.FirecrackerBin, opts.KernelImagePath)
	if err != nil {
		return nil, err
	}
	kernelID, err := hashKernelImage(opts.KernelImagePath)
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
		if entry.Name() == pausedStateSubdir {
			continue
		}
		_ = os.RemoveAll(filepath.Join(opts.StateDir, entry.Name()))
	}
	if err := cleanupOrphanPausedDirs(ctx, opts.DB, filepath.Join(opts.StateDir, pausedStateSubdir)); err != nil {
		return nil, err
	}

	netMgr, err := sbnet.NewManager(opts.Network)
	if err != nil {
		return nil, err
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	s := &Store{
		opts:        opts,
		fcBin:       fcBin,
		kernelID:    kernelID,
		nbdPool:     nbdPool,
		netMgr:      netMgr,
		active:      make(map[string]*sandboxHandle),
		transitions: make(map[string]State),
		rings:       make(map[string]*metricRing),
		bgCancel:    bgCancel,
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
	var tokenBuf [32]byte
	if _, err := rand.Read(tokenBuf[:]); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: generate access token: %w", err)
	}
	accessToken := hex.EncodeToString(tokenBuf[:])
	if spec.VCPU < 0 {
		return Sandbox{}, fmt.Errorf("%w: vcpu must be positive", ErrInvalidInput)
	}
	if spec.MemoryMB < 0 {
		return Sandbox{}, fmt.Errorf("%w: memory_mb must be positive", ErrInvalidInput)
	}
	if spec.RootfsSizeBytes < 0 {
		return Sandbox{}, fmt.Errorf("%w: rootfs_size_bytes must be positive", ErrInvalidInput)
	}
	if spec.TTL < 0 || (s.opts.MaxTTL > 0 && spec.TTL > s.opts.MaxTTL) {
		return Sandbox{}, fmt.Errorf("%w: ttl out of range", ErrInvalidInput)
	}
	idleTimeout := s.opts.DefaultIdleTimeout
	if spec.IdleTimeout != nil {
		if *spec.IdleTimeout < 0 {
			return Sandbox{}, fmt.Errorf("%w: idle_timeout must be non-negative", ErrInvalidInput)
		}
		idleTimeout = *spec.IdleTimeout
	}
	lifecycle := spec.Lifecycle
	switch lifecycle.OnTimeout {
	case "", TimeoutActionKill:
		lifecycle.OnTimeout = TimeoutActionKill
	case TimeoutActionPause:
	default:
		return Sandbox{}, fmt.Errorf("%w: invalid lifecycle on_timeout %q", ErrInvalidInput, lifecycle.OnTimeout)
	}
	spec.Lifecycle = lifecycle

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
	snap, err := s.opts.Envs.OpenGoldenSnapshot(ctx, spec.EnvName, spec.EnvVersion, platform)
	if err != nil {
		if errors.Is(err, env.ErrNotFound) {
			return Sandbox{}, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		if errors.Is(err, env.ErrInvalidInput) {
			return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return Sandbox{}, err
	}
	envVer := snap.Version
	if envVer.GoldenSnapshot.KernelID == "" {
		return Sandbox{}, fmt.Errorf("%w: env %s:%s has no golden snapshot", env.ErrIncompatible, envVer.EnvName, envVer.Version)
	}
	if envVer.GoldenSnapshot.KernelID != s.kernelID {
		return Sandbox{}, fmt.Errorf("%w: env golden kernel %s != host kernel %s", env.ErrIncompatible, envVer.GoldenSnapshot.KernelID, s.kernelID)
	}
	vcpu, memoryMB, diskSize, err := resolveHardwareSpec(spec, envVer)
	if err != nil {
		return Sandbox{}, err
	}
	spec.EnvVersion = envVer.Version
	spec.VCPU = vcpu
	spec.MemoryMB = memoryMB
	spec.RootfsSizeBytes = diskSize

	vmState, err := snap.ReadVMState(ctx)
	if err != nil {
		return Sandbox{}, err
	}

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
		pager       *uffdPager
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
		if pager != nil {
			_ = pager.Close()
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
	var expiresAt time.Time
	var expiresAtNs int64
	if spec.TTL > 0 {
		expiresAt = now.Add(spec.TTL)
		expiresAtNs = expiresAt.UnixNano()
	}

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
			ExpiresAtNs:     expiresAtNs,
			StoppedAtNs:     0,
			NetworkJson:     netJSON,
			HostIp:          sbNet.Slot.HostIP.String(),
			TtlNs:           int64(spec.TTL),
			IdleTimeoutNs:   int64(idleTimeout),
			AccessToken:     accessToken,
			OnTimeout:       string(lifecycle.OnTimeout),
			AutoResume:      lifecycle.AutoResume,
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
	cowDisk, err = blk.OpenCOWDisk(snap.Image, filepath.Join(runDir, "rootfs.delta"))
	if err != nil {
		return Sandbox{}, err
	}
	nbdAtt, err = s.nbdPool.Attach(ctx, cowDisk)
	if err != nil {
		return Sandbox{}, err
	}
	if err := os.Symlink(nbdAtt.DevicePath, filepath.Join(runDir, "rootfs")); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: symlink rootfs: %w", err)
	}
	vmStatePath := filepath.Join(runDir, "vmstate")
	if err := os.WriteFile(vmStatePath, vmState, 0o600); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: write vmstate: %w", err)
	}
	uffdSockPath := filepath.Join(runDir, "uffd.sock")
	pager, err = startUFFDPager(uffdSockPath, snap)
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

	fc := newFirecrackerClient(apiSock)
	if err := fc.loadSnapshot(ctx, vmStatePath, uffdSockPath, metricsFIFOPath); err != nil {
		return Sandbox{}, err
	}
	if err := cg.isolateVCPUs(cmd.Process.Pid, spec.VCPU); err != nil {
		return Sandbox{}, err
	}
	if err := fc.resumeVM(ctx); err != nil {
		return Sandbox{}, err
	}

	agentClient = agentproto.NewClient(vsockPath)
	mergedEnv := make(map[string]string, len(envVer.Runtime.Env)+len(spec.Env)+1)
	maps.Copy(mergedEnv, envVer.Runtime.Env)
	if len(envVer.Runtime.Path) > 0 {
		joined := strings.Join(envVer.Runtime.Path, ":")
		if prev := mergedEnv["PATH"]; prev != "" {
			mergedEnv["PATH"] = joined + ":" + prev
		} else {
			mergedEnv["PATH"] = joined
		}
	}
	maps.Copy(mergedEnv, spec.Env)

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
		attemptCtx, attemptCancel := context.WithTimeout(ctx, time.Second)
		initReq.UnixTimeNano = time.Now().UnixNano()
		err := agentClient.Init(attemptCtx, initReq)
		attemptCancel()
		if err == nil {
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
	lastActive := time.Now().UTC()
	h := &sandboxHandle{
		id:          id,
		cmd:         cmd,
		exitCh:      exitCh,
		agentClient: agentClient,
		uffdPager:   pager,
		nbdAtt:      nbdAtt,
		cowDisk:     cowDisk,
		cg:          cg,
		net:         sbNet,
		fifoFile:    fifoFile,
		runDir:      runDir,
		pauseDir:    s.pauseDir(id),
		ring:        ring,
		expiresAt:   expiresAt,
		idleTimeout: idleTimeout,
		lifecycle:   lifecycle,
		accessToken: accessToken,
		sshKeys:     make(map[string][]byte),
	}
	h.lastActiveNs.Store(lastActive.UnixNano())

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
	sb, err := sandboxFromRow(inserted)
	if err != nil {
		return Sandbox{}, err
	}
	sb.LastActiveAt = lastActive
	return sb, nil
}

func resolveHardwareSpec(spec CreateSpec, envVer env.Version) (int, int, int64, error) {
	if spec.VCPU > 0 && spec.VCPU != envVer.VCPU {
		return 0, 0, 0, fmt.Errorf("%w: vcpu %d conflicts with env bound vcpu %d", ErrInvalidInput, spec.VCPU, envVer.VCPU)
	}
	if spec.MemoryMB > 0 && spec.MemoryMB != envVer.MemoryMB {
		return 0, 0, 0, fmt.Errorf("%w: memory_mb %d conflicts with env bound memory_mb %d", ErrInvalidInput, spec.MemoryMB, envVer.MemoryMB)
	}
	if spec.RootfsSizeBytes > 0 && spec.RootfsSizeBytes != envVer.DiskSizeBytes {
		return 0, 0, 0, fmt.Errorf("%w: rootfs_size_bytes %d conflicts with env bound disk_size_bytes %d", ErrInvalidInput, spec.RootfsSizeBytes, envVer.DiskSizeBytes)
	}
	return envVer.VCPU, envVer.MemoryMB, envVer.DiskSizeBytes, nil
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
		Timeout:         s.opts.BuildTimeout,
	})
}

func (s *Store) NewGoldenCapturer(workDir string) (*GoldenCapturer, error) {
	return NewGoldenCapturer(GoldenCapturerOptions{
		FirecrackerBin:  s.fcBin,
		KernelImagePath: s.opts.KernelImagePath,
		WorkDir:         workDir,
		NBDPool:         s.nbdPool,
		NetMgr:          s.netMgr,
		Timeout:         s.opts.BuildTimeout,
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
	sb, err := sandboxFromRow(row)
	if err != nil {
		return Sandbox{}, err
	}
	s.mu.RLock()
	if h, ok := s.active[id]; ok {
		sb.LastActiveAt = time.Unix(0, h.lastActiveNs.Load()).UTC()
	}
	if tr, ok := s.transitions[id]; ok {
		sb.State = tr
	}
	s.mu.RUnlock()
	return sb, nil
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
	s.mu.RLock()
	for i, row := range rows {
		sb, err := sandboxFromRow(row)
		if err != nil {
			s.mu.RUnlock()
			return nil, err
		}
		if h, ok := s.active[sb.ID]; ok {
			sb.LastActiveAt = time.Unix(0, h.lastActiveNs.Load()).UTC()
		}
		if tr, ok := s.transitions[sb.ID]; ok {
			sb.State = tr
		}
		out[i] = sb
	}
	s.mu.RUnlock()
	return out, nil
}

func (s *Store) UpdateNetwork(ctx context.Context, id string, policy sbnet.Policy) (Sandbox, error) {
	if _, err := s.netMgr.CompilePolicy(policy); err != nil {
		return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return Sandbox{}, err
	}
	defer done()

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
	now := time.Now().UTC()
	h.lastActiveNs.Store(now.UnixNano())
	sb, err := sandboxFromRow(row)
	if err != nil {
		return Sandbox{}, err
	}
	sb.LastActiveAt = now
	return sb, nil
}

func (s *Store) acquireActiveHandle(id string) (*sandboxHandle, func(), error) {
	s.mu.RLock()
	_, transitioning := s.transitions[id]
	h, ok := s.active[id]
	if !transitioning && ok && !h.stopping.Load() {
		h.inFlightOps.Add(1)
	} else {
		h = nil
	}
	s.mu.RUnlock()
	if h != nil {
		done := sync.OnceFunc(func() {
			h.lastActiveNs.Store(time.Now().UTC().UnixNano())
			h.inFlightOps.Add(-1)
		})
		return h, done, nil
	}
	if transitioning {
		return nil, nil, ErrTransitioning
	}
	return nil, nil, ErrNotRunning
}

func (s *Store) activeHandle(ctx context.Context, id string) (*sandboxHandle, func(), error) {
	h, done, err := s.acquireActiveHandle(id)
	if err == nil || !errors.Is(err, ErrNotRunning) {
		return h, done, err
	}
	sb, err := s.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	switch sb.State {
	case StatePausing, StateResuming, StateSnapshotting, StateRollingBack:
		return nil, nil, ErrTransitioning
	case StatePaused:
		if !sb.Spec.Lifecycle.AutoResume {
			return nil, nil, ErrNotRunning
		}
		if _, err := s.Resume(ctx, id); err != nil {
			return nil, nil, err
		}
		return s.acquireActiveHandle(id)
	default:
		return nil, nil, ErrNotRunning
	}
}

type trackedConn struct {
	net.Conn
	onClose func()
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.onClose()
	return err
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
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return agentproto.ExecResponse{}, err
	}
	defer done()
	resp, err := h.agentClient.Exec(ctx, req)
	return resp, mapAgentErr(err)
}

func (s *Store) StartCommand(ctx context.Context, id string, req agentproto.CommandRequest) (agentproto.ProcessInfo, error) {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return agentproto.ProcessInfo{}, err
	}
	defer done()
	resp, err := h.agentClient.StartCommand(ctx, req)
	return resp, mapAgentErr(err)
}

func (s *Store) StreamCommand(ctx context.Context, id string, req agentproto.CommandRequest, onEvent func(agentproto.CommandEvent) error) error {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	defer done()
	return mapAgentErr(h.agentClient.StreamCommand(ctx, req, onEvent))
}

func (s *Store) ListCommands(ctx context.Context, id string) ([]agentproto.ProcessInfo, error) {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return nil, err
	}
	defer done()
	resp, err := h.agentClient.ListCommands(ctx)
	return resp, mapAgentErr(err)
}

func (s *Store) AttachCommand(ctx context.Context, id string, pid int, onEvent func(agentproto.CommandEvent) error) error {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	defer done()
	return mapAgentErr(h.agentClient.AttachCommand(ctx, pid, onEvent))
}

func (s *Store) SendStdin(ctx context.Context, id string, pid int, req agentproto.StdinRequest) error {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	defer done()
	return mapAgentErr(h.agentClient.SendStdin(ctx, pid, req))
}

func (s *Store) KillCommand(ctx context.Context, id string, pid int, req agentproto.KillRequest) error {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	defer done()
	return mapAgentErr(h.agentClient.KillCommand(ctx, pid, req))
}

func (s *Store) CreatePTY(ctx context.Context, id string, req agentproto.PTYRequest) (agentproto.ProcessInfo, error) {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return agentproto.ProcessInfo{}, err
	}
	defer done()
	resp, err := h.agentClient.CreatePTY(ctx, req)
	return resp, mapAgentErr(err)
}

func (s *Store) AttachPTY(ctx context.Context, id string, pid int) (net.Conn, error) {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return nil, err
	}
	conn, err := h.agentClient.AttachPTY(ctx, pid)
	if err != nil {
		done()
		return nil, mapAgentErr(err)
	}
	return &trackedConn{Conn: conn, onClose: done}, nil
}

func (s *Store) ResizePTY(ctx context.Context, id string, pid int, req agentproto.PTYResizeRequest) error {
	h, done, err := s.activeHandle(ctx, id)
	if err != nil {
		return err
	}
	defer done()
	return mapAgentErr(h.agentClient.ResizePTY(ctx, pid, req))
}

func (s *Store) AddSSHKey(ctx context.Context, sandboxID, publicKey string) (SSHKey, error) {
	pubKey, _, _, _, err := ssh.ParseAuthorizedKey([]byte(publicKey))
	if err != nil {
		return SSHKey{}, fmt.Errorf("%w: invalid ssh public key: %w", ErrInvalidInput, err)
	}
	h, done, err := s.activeHandle(ctx, sandboxID)
	if err != nil {
		return SSHKey{}, err
	}
	defer done()

	fp := ssh.FingerprintSHA256(pubKey)
	canonical := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(pubKey)))
	u := uuid.New()
	keyID := hex.EncodeToString(u[:8])
	row, err := sqlcgen.New(s.opts.DB).UpsertSSHKey(ctx, sqlcgen.UpsertSSHKeyParams{
		ID:          keyID,
		SandboxID:   sandboxID,
		Fingerprint: fp,
		PublicKey:   canonical,
		CreatedAtNs: time.Now().UTC().UnixNano(),
	})
	if err != nil {
		return SSHKey{}, err
	}
	h.mu.Lock()
	h.sshKeys[row.ID] = pubKey.Marshal()
	h.mu.Unlock()
	return SSHKey{
		ID:          row.ID,
		Fingerprint: row.Fingerprint,
		PublicKey:   row.PublicKey,
		CreatedAt:   time.Unix(0, row.CreatedAtNs).UTC(),
	}, nil
}

func (s *Store) ListSSHKeys(ctx context.Context, sandboxID string) ([]SSHKey, error) {
	if _, err := s.Get(ctx, sandboxID); err != nil {
		return nil, err
	}
	rows, err := sqlcgen.New(s.opts.DB).ListSSHKeys(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	out := make([]SSHKey, len(rows))
	for i, row := range rows {
		out[i] = SSHKey{
			ID:          row.ID,
			Fingerprint: row.Fingerprint,
			PublicKey:   row.PublicKey,
			CreatedAt:   time.Unix(0, row.CreatedAtNs).UTC(),
		}
	}
	return out, nil
}

func (s *Store) DeleteSSHKey(ctx context.Context, sandboxID, keyID string) error {
	s.mu.RLock()
	_, transitioning := s.transitions[sandboxID]
	s.mu.RUnlock()
	if transitioning {
		return ErrTransitioning
	}
	if _, err := s.Get(ctx, sandboxID); err != nil {
		return err
	}
	affected, err := sqlcgen.New(s.opts.DB).DeleteSSHKey(ctx, sqlcgen.DeleteSSHKeyParams{
		SandboxID: sandboxID,
		ID:        keyID,
	})
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrNotFound
	}
	s.mu.RLock()
	h, ok := s.active[sandboxID]
	s.mu.RUnlock()
	if ok {
		h.mu.Lock()
		delete(h.sshKeys, keyID)
		h.mu.Unlock()
	}
	return nil
}

func (s *Store) AuthorizeSSHPublicKey(sandboxID string, key ssh.PublicKey) bool {
	s.mu.RLock()
	h, ok := s.active[sandboxID]
	s.mu.RUnlock()
	if ok && !h.stopping.Load() {
		wire := key.Marshal()
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, want := range h.sshKeys {
			if bytes.Equal(want, wire) {
				return true
			}
		}
		return false
	}
	return s.authorizePausedSSH(sandboxID, func(ctx context.Context, _ sqlcgen.SandboxInstance) bool {
		rows, err := sqlcgen.New(s.opts.DB).ListSSHKeys(ctx, sandboxID)
		if err != nil {
			return false
		}
		wire := key.Marshal()
		for _, row := range rows {
			pub, _, _, _, err := ssh.ParseAuthorizedKey([]byte(row.PublicKey))
			if err == nil && bytes.Equal(pub.Marshal(), wire) {
				return true
			}
		}
		return false
	})
}

func (s *Store) AuthorizeSSHToken(sandboxID, token string) bool {
	if token == "" {
		return false
	}
	s.mu.RLock()
	h, ok := s.active[sandboxID]
	s.mu.RUnlock()
	if ok && !h.stopping.Load() {
		return subtle.ConstantTimeCompare([]byte(h.accessToken), []byte(token)) == 1
	}
	return s.authorizePausedSSH(sandboxID, func(_ context.Context, row sqlcgen.SandboxInstance) bool {
		return subtle.ConstantTimeCompare([]byte(row.AccessToken), []byte(token)) == 1
	})
}

func (s *Store) AgentClient(sandboxID string) (*agentproto.Client, error) {
	s.mu.RLock()
	_, transitioning := s.transitions[sandboxID]
	h, ok := s.active[sandboxID]
	s.mu.RUnlock()
	if transitioning {
		return nil, ErrTransitioning
	}
	if !ok || h.stopping.Load() {
		return nil, ErrNotRunning
	}
	h.lastActiveNs.Store(time.Now().UTC().UnixNano())
	return h.agentClient, nil
}

func (s *Store) Kill(ctx context.Context, id string) error {
	s.mu.Lock()
	if _, transitioning := s.transitions[id]; transitioning {
		s.mu.Unlock()
		return ErrTransitioning
	}
	h, ok := s.active[id]
	if ok && h.stopping.CompareAndSwap(false, true) {
		delete(s.active, id)
		s.mu.Unlock()
		return s.stopHandle(ctx, h)
	}
	s.transitions[id] = StateStopped
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.transitions, id)
		s.mu.Unlock()
	}()

	row, err := sqlcgen.New(s.opts.DB).GetInstance(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	switch State(row.State) {
	case StatePausing, StateResuming:
		return ErrTransitioning
	case StatePaused:
		affected, err := sqlcgen.New(s.opts.DB).MarkPausedInstanceStopped(ctx, sqlcgen.MarkPausedInstanceStoppedParams{
			ID:          id,
			StoppedAtNs: time.Now().UTC().UnixNano(),
		})
		if err != nil {
			return err
		}
		if affected == 0 {
			return ErrTransitioning
		}
		return os.RemoveAll(s.pauseDir(id))
	default:
		return nil
	}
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
		retErr = errors.Join(retErr, s.stopHandle(ctx, h))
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
			toKill, toPause := s.collectExpired(now.UTC())
			for _, h := range toKill {
				_ = s.stopHandle(ctx, h)
			}
			for _, h := range toPause {
				s.bgWG.Go(func() {
					pauseCtx, cancel := context.WithTimeout(context.Background(), pauseTimeout)
					defer cancel()
					_, _ = s.pauseHandle(pauseCtx, h)
				})
			}
		}
	}
}

func (s *Store) collectExpired(now time.Time) (toKill []*sandboxHandle, toPause []*sandboxHandle) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, h := range s.active {
		if _, transitioning := s.transitions[id]; transitioning {
			continue
		}
		ttlExpired := !h.expiresAt.IsZero() && !now.Before(h.expiresAt)
		idleExpired := h.idleTimeout > 0 && h.inFlightOps.Load() == 0 &&
			!now.Before(time.Unix(0, h.lastActiveNs.Load()).UTC().Add(h.idleTimeout))
		if ttlExpired || idleExpired {
			if !h.stopping.CompareAndSwap(false, true) {
				continue
			}
			delete(s.active, id)
			if h.lifecycle.OnTimeout == TimeoutActionPause {
				s.transitions[id] = StatePausing
				toPause = append(toPause, h)
			} else {
				toKill = append(toKill, h)
			}
		}
	}
	return toKill, toPause
}

func (s *Store) stopHandle(ctx context.Context, h *sandboxHandle) error {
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
	return h.cleanup(s.opts.DB, StateStopped, ReasonNone)
}

func (h *sandboxHandle) cleanup(db *pgxpool.Pool, finalState State, reason ErrorReason) error {
	var retErr error
	h.cleanupOnce.Do(func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.netMu.Lock()
		netErr := h.net.Close()
		h.netMu.Unlock()
		retErr = errors.Join(
			h.agentClient.Close(),
			h.uffdPager.Close(),
			h.fifoFile.Close(),
			h.cg.remove(),
			netErr,
			h.nbdAtt.Detach(),
			h.cowDisk.Close(),
			os.RemoveAll(h.runDir),
			os.RemoveAll(h.pauseDir),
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
	idleTimeout := time.Duration(row.IdleTimeoutNs)
	var expiresAt time.Time
	if row.ExpiresAtNs > 0 {
		expiresAt = time.Unix(0, row.ExpiresAtNs).UTC()
	}
	var pausedAt time.Time
	if row.PausedAtNs > 0 {
		pausedAt = time.Unix(0, row.PausedAtNs).UTC()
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
			TTL:             time.Duration(row.TtlNs),
			IdleTimeout:     &idleTimeout,
			Lifecycle: LifecyclePolicy{
				OnTimeout:  TimeoutAction(row.OnTimeout),
				AutoResume: row.AutoResume,
			},
			Env:      envMap,
			Metadata: metaMap,
		},
		Network:     netPolicy,
		HostIP:      row.HostIp,
		AccessToken: row.AccessToken,
		CreatedAt:   time.Unix(0, row.CreatedAtNs).UTC(),
		PausedAt:    pausedAt,
		ExpiresAt:   expiresAt,
	}, nil
}
