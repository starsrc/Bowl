package sandbox

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/metadata"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/volume"
)

const pgErrUniqueViolation = "23505"

type metadataStore struct {
	queries *sqlcgen.Queries
}

func newMetadataStore(db sqlcgen.DBTX) *metadataStore {
	return &metadataStore{queries: sqlcgen.New(db)}
}

func openMetadataStore(db *pgxpool.Pool) (*metadataStore, error) {
	if db == nil {
		return nil, nil
	}
	dbCtx, cancel := context.WithTimeout(context.Background(), startupDBTimeout)
	defer cancel()
	if err := Migrate(dbCtx, db); err != nil {
		return nil, err
	}
	store := newMetadataStore(db)
	if _, err := store.queries.ReconcileRunningSandboxes(dbCtx, timeToUnixNano(time.Now())); err != nil {
		return nil, fmt.Errorf("sandbox: reconcile running sandboxes: %w", err)
	}
	return store, nil
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
}

func (m *Manager) hasMetadataStore() bool {
	return m.meta != nil && m.meta.queries != nil
}

func (m *Manager) persistSandbox(ctx context.Context, sb Sandbox) error {
	if !m.hasMetadataStore() {
		return nil
	}
	if err := m.meta.queries.InsertSandbox(ctx, insertSandboxParams(sb)); err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: %s", ErrAlreadyExists, sb.ID)
		}
		return fmt.Errorf("sandbox: persist metadata: %w", err)
	}
	return nil
}

func (m *Manager) deletePersistedSandbox(ctx context.Context, id ID) error {
	if !m.hasMetadataStore() {
		return nil
	}
	_, err := m.meta.queries.DeleteSandbox(ctx, string(id))
	return err
}

func (m *Manager) markPersistedStopped(ctx context.Context, id ID, stoppedAt time.Time) error {
	if !m.hasMetadataStore() {
		return nil
	}
	_, err := m.meta.queries.MarkSandboxStopped(ctx, sqlcgen.MarkSandboxStoppedParams{
		ID:          string(id),
		StoppedAtNs: timeToUnixNano(stoppedAt),
	})
	return err
}

func (m *Manager) getPersistedSandbox(ctx context.Context, id ID) (Sandbox, error) {
	if !m.hasMetadataStore() {
		return Sandbox{}, ErrNotFound
	}
	row, err := m.meta.queries.GetSandbox(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Sandbox{}, ErrNotFound
		}
		return Sandbox{}, err
	}
	return sandboxFromRow(row), nil
}

func (m *Manager) listPersistedSandboxes(ctx context.Context) ([]Sandbox, error) {
	if !m.hasMetadataStore() {
		return nil, nil
	}
	rows, err := m.meta.queries.ListSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Sandbox, len(rows))
	for i, row := range rows {
		out[i] = sandboxFromRow(row)
	}
	return out, nil
}

func (m *Manager) lookupPersistedNotRunning(ctx context.Context, id ID) error {
	if !m.hasMetadataStore() || ctx == nil {
		return ErrNotFound
	}
	row, err := m.meta.queries.GetSandbox(ctx, string(id))
	if err == nil {
		return fmt.Errorf("%w: sandbox %s is %s", ErrNotRunning, id, row.Status)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func timeToUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func timeFromUnixNano(ns int64) time.Time {
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func insertSandboxParams(sb Sandbox) sqlcgen.InsertSandboxParams {
	var (
		ingressPublic         bool
		ingressMaxConns       int32
		ingressMaxBytesPerSec int64
	)
	if sb.Ingress != nil {
		ingressPublic = sb.Ingress.Public
		ingressMaxConns = int32(sb.Ingress.MaxConns)
		ingressMaxBytesPerSec = sb.Ingress.MaxBytesPerSec
	}
	return sqlcgen.InsertSandboxParams{
		ID:                    string(sb.ID),
		Status:                string(sb.Status),
		VolumeID:              string(sb.VolumeID),
		Branch:                sb.Branch,
		BaseCommitID:          string(sb.BaseCommitID),
		BaseLayerID:           string(sb.BaseLayerID),
		MountID:               string(sb.MountID),
		ReadOnly:              sb.ReadOnly,
		VCPUCount:             int32(sb.VCPUCount),
		MemSizeMiB:            int32(sb.MemSizeMiB),
		EgressPolicyID:        string(sb.EgressPolicyID),
		ExposedPorts:          portsToInt32(sb.ExposedPorts),
		IngressPublic:         ingressPublic,
		IngressMaxConns:       ingressMaxConns,
		IngressMaxBytesPerSec: ingressMaxBytesPerSec,
		WorkDir:               sb.WorkDir,
		VhostSocket:           sb.VhostSocket,
		CreatedAtNs:           timeToUnixNano(sb.CreatedAt),
		StoppedAtNs:           timeToUnixNano(sb.StoppedAt),
	}
}

func sandboxFromRow(row sqlcgen.SandboxSandbox) Sandbox {
	var ports []uint16
	if len(row.ExposedPorts) > 0 {
		ports = make([]uint16, 0, len(row.ExposedPorts))
		for _, p := range row.ExposedPorts {
			if p > 0 && p <= math.MaxUint16 {
				ports = append(ports, uint16(p))
			}
		}
	}
	var ingressSummary *IngressSummary
	if row.IngressPublic || row.IngressMaxConns > 0 || row.IngressMaxBytesPerSec > 0 {
		ingressSummary = &IngressSummary{
			Public:         row.IngressPublic,
			MaxConns:       int(row.IngressMaxConns),
			MaxBytesPerSec: row.IngressMaxBytesPerSec,
		}
	}
	var pinnedCommitID volume.CommitID
	if row.Branch == "" && row.BaseCommitID != "" {
		pinnedCommitID = volume.CommitID(row.BaseCommitID)
	}
	return Sandbox{
		ID:             ID(row.ID),
		Status:         Status(row.Status),
		VolumeID:       volume.VolumeID(row.VolumeID),
		Branch:         row.Branch,
		CommitID:       pinnedCommitID,
		BaseCommitID:   volume.CommitID(row.BaseCommitID),
		BaseLayerID:    layer.LayerID(row.BaseLayerID),
		MountID:        volume.MountID(row.MountID),
		ReadOnly:       row.ReadOnly,
		VCPUCount:      int(row.VCPUCount),
		MemSizeMiB:     int(row.MemSizeMiB),
		EgressPolicyID: egress.PolicyID(row.EgressPolicyID),
		WorkDir:        row.WorkDir,
		VhostSocket:    row.VhostSocket,
		ExposedPorts:   ports,
		Ingress:        ingressSummary,
		CreatedAt:      timeFromUnixNano(row.CreatedAtNs),
		StoppedAt:      timeFromUnixNano(row.StoppedAtNs),
	}
}

func portsToInt32(ports []uint16) []int32 {
	out := make([]int32, len(ports))
	for i, p := range ports {
		out[i] = int32(p)
	}
	return out
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgErrUniqueViolation
}
