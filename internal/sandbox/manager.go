package sandbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/sandbox/ratelimit"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

var _ vhostblk.BlockBackend = (*volume.BlockMount)(nil)

const (
	cleanupTimeout   = 10 * time.Second
	startupDBTimeout = 30 * time.Second
)

type instance struct {
	id                SandboxID
	volumeID          volume.VolumeID
	branch            string
	readOnly          bool
	vcpuCount         int
	memSizeMiB        int
	egressPolicyID    egress.PolicyID
	workDir           string
	vhostSocket       string
	vsockSocket       string
	vsockCID          uint32
	agentPort         uint32
	caCertPath        string
	exposedPorts      []uint16
	exposedPortSet    map[uint16]struct{}
	baseEnv           []string
	ingressLimiter    *ratelimit.TokenBucket
	ingressRegistered bool
	ingressSummary    *IngressSummary
	ingressAuthSecret []byte
	egressAtt         *egress.Attachment
	createdAt         time.Time

	blk       *volume.BlockMount
	blkServer vhostblk.Server
	vm        vmm.VM
	agent     *agentproto.Client

	hbCancel context.CancelFunc
	hbDone   chan struct{}

	commitMu  sync.Mutex
	destroyed bool
	stoppedAt time.Time
}

func (inst *instance) info() Sandbox {
	inst.commitMu.Lock()
	destroyed := inst.destroyed
	stoppedAt := inst.stoppedAt
	inst.commitMu.Unlock()

	status := StatusRunning
	if destroyed {
		status = StatusStopped
	}
	var egressCopy *egress.Attachment
	if inst.egressAtt != nil {
		cp := *inst.egressAtt
		if len(inst.egressAtt.CACertPEM) > 0 {
			cp.CACertPEM = slices.Clone(inst.egressAtt.CACertPEM)
		}
		if len(inst.egressAtt.Env) > 0 {
			cp.Env = make(map[string]string, len(inst.egressAtt.Env))
			maps.Copy(cp.Env, inst.egressAtt.Env)
		}
		egressCopy = &cp
	}
	var ingressCopy *IngressSummary
	if inst.ingressSummary != nil {
		cp := *inst.ingressSummary
		ingressCopy = &cp
	}

	sb := Sandbox{
		ID:             inst.id,
		Status:         status,
		VolumeID:       inst.volumeID,
		Branch:         inst.branch,
		ReadOnly:       inst.readOnly,
		VCPUCount:      inst.vcpuCount,
		MemSizeMiB:     inst.memSizeMiB,
		EgressPolicyID: inst.egressPolicyID,
		WorkDir:        inst.workDir,
		VhostSocket:    inst.vhostSocket,
		ExposedPorts:   slices.Clone(inst.exposedPorts),
		Ingress:        ingressCopy,
		Egress:         egressCopy,
		CreatedAt:      inst.createdAt,
		StoppedAt:      stoppedAt,
	}
	if inst.blk != nil {
		sb.BaseCommitID = inst.blk.BaseCommitID()
		sb.BaseLayerID = inst.blk.BaseLayerID()
		sb.MountID = inst.blk.Mount().ID
	}
	return sb
}

type Manager struct {
	queries            *sqlcgen.Queries
	volumes            volume.Store
	egressMgr          egress.Manager
	ingressStore       ingress.RouteStore
	vmmDriver          vmm.Driver
	blockServer        vhostblk.Driver
	images             ImageResolver
	workDir            string
	leaseTTL           time.Duration
	ingressRateBytesPS int64
	logger             *slog.Logger
	cids               *cidPool

	mu        sync.RWMutex
	closed    bool
	sandboxes map[SandboxID]*instance
}

func NewManager(opts Options) (*Manager, error) {
	if opts.Volumes == nil {
		return nil, fmt.Errorf("%w: Volumes must not be nil", ErrInvalidInput)
	}
	if opts.VMM == nil {
		return nil, fmt.Errorf("%w: VMM must not be nil", ErrInvalidInput)
	}
	if opts.BlockServer == nil {
		return nil, fmt.Errorf("%w: BlockServer must not be nil", ErrInvalidInput)
	}
	if strings.TrimSpace(opts.WorkDir) == "" {
		return nil, fmt.Errorf("%w: WorkDir must not be empty", ErrInvalidInput)
	}
	if opts.LeaseTTL < 0 {
		return nil, fmt.Errorf("%w: LeaseTTL must not be negative", ErrInvalidInput)
	}
	if opts.IngressRateBytesPerSec < 0 {
		return nil, fmt.Errorf("%w: IngressRateBytesPerSec must not be negative", ErrInvalidInput)
	}

	leaseTTL := opts.LeaseTTL
	if leaseTTL == 0 {
		leaseTTL = volume.DefaultMountTTL
	}
	ingressRate := opts.IngressRateBytesPerSec
	if ingressRate == 0 {
		ingressRate = defaultIngressRateBytesPerSec
	}

	if err := os.MkdirAll(filepath.Join(opts.WorkDir, "sandboxes"), 0o700); err != nil {
		return nil, err
	}

	var queries *sqlcgen.Queries
	if opts.DB != nil {
		dbCtx, cancel := context.WithTimeout(context.Background(), startupDBTimeout)
		defer cancel()
		if err := Migrate(dbCtx, opts.DB); err != nil {
			return nil, err
		}
		queries = sqlcgen.New(opts.DB)
		if _, err := queries.ReconcileRunningSandboxes(dbCtx, time.Now().UTC().UnixNano()); err != nil {
			return nil, fmt.Errorf("sandbox: reconcile running sandboxes: %w", err)
		}
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &Manager{
		queries:            queries,
		volumes:            opts.Volumes,
		egressMgr:          opts.Egress,
		ingressStore:       opts.Ingress,
		vmmDriver:          opts.VMM,
		blockServer:        opts.BlockServer,
		images:             opts.Images,
		workDir:            opts.WorkDir,
		leaseTTL:           leaseTTL,
		ingressRateBytesPS: ingressRate,
		logger:             logger,
		cids:               newCIDPool(),
		sandboxes:          make(map[SandboxID]*instance),
	}, nil
}

func (m *Manager) ActiveCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, inst := range m.sandboxes {
		if inst != nil {
			count++
		}
	}
	return count
}

func (m *Manager) log() *slog.Logger {
	if m.logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return m.logger
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func nonNilContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (m *Manager) lookupPersistedNotRunning(ctx context.Context, id SandboxID) error {
	if m.queries == nil || ctx == nil {
		return ErrNotFound
	}
	row, err := m.queries.GetSandbox(ctx, string(id))
	if err == nil {
		return fmt.Errorf("%w: sandbox %s is %s", ErrNotRunning, id, row.Status)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func (m *Manager) getInstance(ctx context.Context, id SandboxID) (*instance, error) {
	if err := ValidateSandboxID(id); err != nil {
		return nil, err
	}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	inst, ok := m.sandboxes[id]
	m.mu.RUnlock()
	if !ok {
		return nil, m.lookupPersistedNotRunning(ctx, id)
	}
	if inst == nil {
		return nil, ErrNotFound
	}
	return inst, nil
}

func (m *Manager) Get(ctx context.Context, id SandboxID) (Sandbox, error) {
	if ctx == nil {
		return Sandbox{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	if err := ValidateSandboxID(id); err != nil {
		return Sandbox{}, err
	}

	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return Sandbox{}, ErrClosed
	}
	inst, exists := m.sandboxes[id]
	m.mu.RUnlock()
	if exists {
		if inst == nil {
			return Sandbox{}, ErrNotFound
		}
		return inst.info(), nil
	}
	if m.queries == nil {
		return Sandbox{}, ErrNotFound
	}
	row, err := m.queries.GetSandbox(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Sandbox{}, ErrNotFound
		}
		return Sandbox{}, err
	}
	return sandboxFromRow(row), nil
}

func (m *Manager) ListSandboxes(ctx context.Context, opts ListOptions) ([]Sandbox, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !opts.IncludeStopped || m.queries == nil {
		m.mu.RLock()
		if m.closed {
			m.mu.RUnlock()
			return nil, ErrClosed
		}
		insts := make([]*instance, 0, len(m.sandboxes))
		for _, inst := range m.sandboxes {
			if inst != nil {
				insts = append(insts, inst)
			}
		}
		m.mu.RUnlock()

		out := make([]Sandbox, 0, len(insts))
		for _, inst := range insts {
			out = append(out, inst.info())
		}
		sortSandboxesByCreatedDesc(out)
		return out, nil
	}

	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}

	rows, err := m.queries.ListSandboxes(ctx)
	if err != nil {
		return nil, err
	}

	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	liveByID := make(map[SandboxID]Sandbox, len(m.sandboxes))
	for id, inst := range m.sandboxes {
		if inst != nil {
			liveByID[id] = inst.info()
		}
	}
	m.mu.RUnlock()

	out := make([]Sandbox, 0, len(rows)+len(liveByID))
	for _, row := range rows {
		id := SandboxID(row.ID)
		if liveSB, ok := liveByID[id]; ok {
			out = append(out, liveSB)
			delete(liveByID, id)
			continue
		}
		out = append(out, sandboxFromRow(row))
	}
	for _, liveSB := range liveByID {
		out = append(out, liveSB)
	}
	sortSandboxesByCreatedDesc(out)
	return out, nil
}

func (m *Manager) Exec(ctx context.Context, id SandboxID, req ExecRequest) (res ExecResponse, retErr error) {
	start := time.Now()
	defer func() {
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.exec",
				"sandbox_id", string(id),
				"exit_code", res.ExitCode,
				"duration_ms", time.Since(start).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.exec",
			"sandbox_id", string(id),
			"exit_code", res.ExitCode,
			"duration_ms", time.Since(start).Milliseconds(),
			"error", "",
		)
	}()

	if ctx == nil {
		return ExecResponse{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return ExecResponse{}, err
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return ExecResponse{}, err
	}
	if len(inst.baseEnv) > 0 || inst.egressAtt != nil {
		req.Env = mergeSandboxExecEnv(inst.baseEnv, req.Env, inst.egressAtt, inst.caCertPath)
	}
	return inst.agent.Exec(ctx, req)
}
