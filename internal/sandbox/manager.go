package sandbox

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

var _ vhostblk.BlockBackend = (*volume.BlockMount)(nil)

const (
	cleanupTimeout   = 10 * time.Second
	startupDBTimeout = 30 * time.Second
)

var discardLogger = slog.New(slog.DiscardHandler)

type ImageResolver func(ctx context.Context, imageRef string) (volume.RootfsSource, error)

type VolumeStore interface {
	GetVolume(ctx context.Context, id volume.VolumeID) (volume.Volume, error)
	CreateVolume(ctx context.Context, opts volume.CreateOptions) (volume.Volume, volume.Commit, error)
	DeleteVolume(ctx context.Context, id volume.VolumeID) error
	OpenBlockMount(ctx context.Context, opts volume.AcquireMountOptions) (*volume.BlockMount, error)
	ResolveRef(ctx context.Context, volID volume.VolumeID, ref string) (volume.Commit, error)
	CreateBranch(ctx context.Context, volID volume.VolumeID, name, fromRef string) (volume.Branch, error)
	DeleteBranch(ctx context.Context, volID volume.VolumeID, name string) error
}

type EgressManager interface {
	Attach(ctx context.Context, opts egress.AttachOptions) (egress.Attachment, error)
	Detach(ctx context.Context, sandboxID string) error
}

type BlockDriver interface {
	Serve(ctx context.Context, socketPath string, backend vhostblk.BlockBackend) (vhostblk.Server, error)
}

type ManagerOptions struct {
	DB                     *pgxpool.Pool
	Volumes                VolumeStore
	Egress                 EgressManager
	Ingress                ingress.RouteStore
	VMM                    vmm.Driver
	BlockDriver            BlockDriver
	Images                 ImageResolver
	WorkDir                string
	LeaseTTL               time.Duration
	IngressRateBytesPerSec int64
	Logger                 *slog.Logger
}

type ListOptions struct {
	IncludeStopped bool
}

type ExecRequest = agentproto.ExecRequest
type ExecResponse = agentproto.ExecResponse

type Manager struct {
	meta                   *metadataStore
	volumes                VolumeStore
	egressMgr              EgressManager
	ingressStore           ingress.RouteStore
	vmmDriver              vmm.Driver
	blockDriver            BlockDriver
	images                 ImageResolver
	workDir                string
	leaseTTL               time.Duration
	ingressRateBytesPerSec int64
	logger                 *slog.Logger
	cids                   cidPool

	mu        sync.RWMutex
	closed    bool
	sandboxes map[ID]*instance
	creating  map[ID]struct{}
}

func NewManager(opts ManagerOptions) (*Manager, error) {
	if opts.Volumes == nil {
		return nil, fmt.Errorf("%w: Volumes must not be nil", ErrInvalidInput)
	}
	if opts.VMM == nil {
		return nil, fmt.Errorf("%w: VMM must not be nil", ErrInvalidInput)
	}
	if opts.BlockDriver == nil {
		return nil, fmt.Errorf("%w: BlockDriver must not be nil", ErrInvalidInput)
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

	meta, err := openMetadataStore(opts.DB)
	if err != nil {
		return nil, err
	}

	logger := opts.Logger
	if logger == nil {
		logger = discardLogger
	}

	return &Manager{
		meta:                   meta,
		volumes:                opts.Volumes,
		egressMgr:              opts.Egress,
		ingressStore:           opts.Ingress,
		vmmDriver:              opts.VMM,
		blockDriver:            opts.BlockDriver,
		images:                 opts.Images,
		workDir:                opts.WorkDir,
		leaseTTL:               leaseTTL,
		ingressRateBytesPerSec: ingressRate,
		logger:                 logger,
		sandboxes:              make(map[ID]*instance),
		creating:               make(map[ID]struct{}),
	}, nil
}

func (m *Manager) ActiveCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.sandboxes)
}

func (m *Manager) log() *slog.Logger {
	if m.logger == nil {
		return discardLogger
	}
	return m.logger
}

func (m *Manager) logOp(ctx context.Context, event string, err error, attrs ...any) {
	logCtx := nonNilContext(ctx)
	attrs = append(attrs, "error", errString(err))
	if err != nil {
		m.log().ErrorContext(logCtx, event, attrs...)
		return
	}
	m.log().InfoContext(logCtx, event, attrs...)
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

func (m *Manager) isClosed() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.closed
}

func (m *Manager) snapshotLiveInstances() ([]*instance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, ErrClosed
	}
	insts := make([]*instance, 0, len(m.sandboxes))
	for _, inst := range m.sandboxes {
		insts = append(insts, inst)
	}
	return insts, nil
}

func (m *Manager) getInstance(ctx context.Context, id ID) (*instance, error) {
	if err := id.Validate(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	inst, ok := m.sandboxes[id]
	_, creating := m.creating[id]
	m.mu.RUnlock()
	if ok {
		return inst, nil
	}
	if creating {
		return nil, ErrNotFound
	}
	return nil, m.lookupPersistedNotRunning(ctx, id)
}

func (m *Manager) Get(ctx context.Context, id ID) (Sandbox, error) {
	if ctx == nil {
		return Sandbox{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	if err := id.Validate(); err != nil {
		return Sandbox{}, err
	}

	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return Sandbox{}, ErrClosed
	}
	inst, ok := m.sandboxes[id]
	_, creating := m.creating[id]
	m.mu.RUnlock()
	if ok {
		return inst.info(), nil
	}
	if creating {
		return Sandbox{}, ErrNotFound
	}
	return m.getPersistedSandbox(ctx, id)
}

func (m *Manager) List(ctx context.Context, opts ListOptions) ([]Sandbox, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !opts.IncludeStopped || !m.hasMetadataStore() {
		insts, err := m.snapshotLiveInstances()
		if err != nil {
			return nil, err
		}
		out := make([]Sandbox, 0, len(insts))
		for _, inst := range insts {
			out = append(out, inst.info())
		}
		sortSandboxesByCreatedDesc(out)
		return out, nil
	}

	if m.isClosed() {
		return nil, ErrClosed
	}

	persisted, err := m.listPersistedSandboxes(ctx)
	if err != nil {
		return nil, err
	}

	insts, err := m.snapshotLiveInstances()
	if err != nil {
		return nil, err
	}
	liveByID := make(map[ID]Sandbox, len(insts))
	for _, inst := range insts {
		liveByID[inst.id] = inst.info()
	}

	out := make([]Sandbox, 0, len(persisted)+len(liveByID))
	for _, sb := range persisted {
		if liveSB, ok := liveByID[sb.ID]; ok {
			out = append(out, liveSB)
			delete(liveByID, sb.ID)
			continue
		}
		out = append(out, sb)
	}
	for _, liveSB := range liveByID {
		out = append(out, liveSB)
	}
	sortSandboxesByCreatedDesc(out)
	return out, nil
}

func (m *Manager) Exec(ctx context.Context, id ID, req ExecRequest) (res ExecResponse, retErr error) {
	start := time.Now()
	defer func() {
		m.logOp(ctx, "sandbox.exec", retErr,
			"sandbox_id", string(id),
			"exit_code", res.ExitCode,
			"duration_ms", time.Since(start).Milliseconds(),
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
		req.Env = mergeExecEnv(inst.baseEnv, req.Env, inst.egressAtt, inst.caCertPath)
	}
	res, err = inst.agent.Exec(ctx, req)
	if err != nil {
		return res, wrapSubpackageErr("exec", err)
	}
	return res, nil
}

func sortSandboxesByCreatedDesc(items []Sandbox) {
	slices.SortFunc(items, func(a, b Sandbox) int {
		return cmp.Or(
			b.CreatedAt.Compare(a.CreatedAt),
			cmp.Compare(a.ID, b.ID),
		)
	})
}
