package e2b

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
)

type PGStore struct {
	queries *sqlcgen.Queries
}

func NewPGStore(pool *pgxpool.Pool) (*PGStore, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: database pool must not be nil", ErrInvalidInput)
	}
	return &PGStore{queries: sqlcgen.New(pool)}, nil
}

func NewPGStoreWithQueries(q *sqlcgen.Queries) (*PGStore, error) {
	if q == nil {
		return nil, fmt.Errorf("%w: queries must not be nil", ErrInvalidInput)
	}
	return &PGStore{queries: q}, nil
}

func (s *PGStore) Upsert(ctx context.Context, rec SandboxRecord) error {
	metaBytes, err := marshalMetadata(rec.Metadata)
	if err != nil {
		return fmt.Errorf("e2b: marshal metadata: %w", err)
	}
	_, err = s.queries.UpsertE2BSandbox(ctx, sqlcgen.UpsertE2BSandboxParams{
		SandboxID:          rec.SandboxID,
		TemplateID:         rec.TemplateID,
		Alias:              rec.Alias,
		Metadata:           metaBytes,
		EnvdAccessToken:    rec.EnvdAccessToken,
		TrafficAccessToken: rec.TrafficAccessToken,
		AllowPublicTraffic: rec.AllowPublicTraffic,
		ExpiresAtNs:        rec.ExpiresAt.UnixNano(),
		EphemeralVolumeID:  rec.EphemeralVolumeID,
		CreatedAtNs:        rec.CreatedAt.UnixNano(),
	})
	if err != nil {
		return fmt.Errorf("e2b: upsert sandbox record: %w", err)
	}
	return nil
}

func (s *PGStore) Get(ctx context.Context, sandboxID string) (SandboxRecord, error) {
	row, err := s.queries.GetE2BSandbox(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return SandboxRecord{}, ErrNotFound
		}
		return SandboxRecord{}, fmt.Errorf("e2b: get sandbox record: %w", err)
	}
	return recordFromFields(
		row.SandboxID,
		row.TemplateID,
		row.Alias,
		row.Metadata,
		row.EnvdAccessToken,
		row.TrafficAccessToken,
		row.AllowPublicTraffic,
		row.ExpiresAtNs,
		row.EphemeralVolumeID,
		row.CreatedAtNs,
		row.Status,
		row.VcpuCount,
		row.MemSizeMib,
	)
}

func (s *PGStore) List(ctx context.Context) ([]SandboxRecord, error) {
	rows, err := s.queries.ListE2BSandboxes(ctx)
	if err != nil {
		return nil, fmt.Errorf("e2b: list sandbox records: %w", err)
	}
	out := make([]SandboxRecord, 0, len(rows))
	for _, row := range rows {
		rec, err := recordFromFields(
			row.SandboxID,
			row.TemplateID,
			row.Alias,
			row.Metadata,
			row.EnvdAccessToken,
			row.TrafficAccessToken,
			row.AllowPublicTraffic,
			row.ExpiresAtNs,
			row.EphemeralVolumeID,
			row.CreatedAtNs,
			row.Status,
			row.VcpuCount,
			row.MemSizeMib,
		)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func (s *PGStore) UpdateExpiry(ctx context.Context, sandboxID string, expiresAt time.Time) (bool, error) {
	rows, err := s.queries.UpdateE2BSandboxExpiry(ctx, sqlcgen.UpdateE2BSandboxExpiryParams{
		SandboxID:   sandboxID,
		ExpiresAtNs: expiresAt.UnixNano(),
	})
	if err != nil {
		return false, fmt.Errorf("e2b: update sandbox expiry: %w", err)
	}
	return rows > 0, nil
}

func (s *PGStore) ListExpired(ctx context.Context, now time.Time) ([]SandboxRecord, error) {
	rows, err := s.queries.ListExpiredE2BSandboxes(ctx, now.UnixNano())
	if err != nil {
		return nil, fmt.Errorf("e2b: list expired sandboxes: %w", err)
	}
	out := make([]SandboxRecord, 0, len(rows))
	for _, row := range rows {
		rec, err := recordFromFields(
			row.SandboxID,
			row.TemplateID,
			row.Alias,
			row.Metadata,
			row.EnvdAccessToken,
			row.TrafficAccessToken,
			row.AllowPublicTraffic,
			row.ExpiresAtNs,
			row.EphemeralVolumeID,
			row.CreatedAtNs,
			row.Status,
			row.VcpuCount,
			row.MemSizeMib,
		)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func (s *PGStore) Delete(ctx context.Context, sandboxID string) (bool, error) {
	rows, err := s.queries.DeleteE2BSandbox(ctx, sandboxID)
	if err != nil {
		return false, fmt.Errorf("e2b: delete sandbox record: %w", err)
	}
	return rows > 0, nil
}

func marshalMetadata(m map[string]string) ([]byte, error) {
	if len(m) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(m)
}

func unmarshalMetadata(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var out map[string]string
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("e2b: unmarshal metadata: %w", err)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func recordFromFields(
	sandboxID string,
	templateID string,
	alias string,
	metaRaw []byte,
	envdAccessToken string,
	trafficAccessToken string,
	allowPublicTraffic bool,
	expiresAtNs int64,
	ephemeralVolumeID string,
	createdAtNs int64,
	status string,
	vcpuCount int32,
	memSizeMib int32,
) (SandboxRecord, error) {
	meta, err := unmarshalMetadata(metaRaw)
	if err != nil {
		return SandboxRecord{}, err
	}
	return SandboxRecord{
		SandboxID:          sandboxID,
		TemplateID:         templateID,
		Alias:              alias,
		Metadata:           meta,
		EnvdAccessToken:    envdAccessToken,
		TrafficAccessToken: trafficAccessToken,
		AllowPublicTraffic: allowPublicTraffic,
		VCPUCount:          int(vcpuCount),
		MemSizeMiB:         int(memSizeMib),
		EphemeralVolumeID:  ephemeralVolumeID,
		CreatedAt:          time.Unix(0, createdAtNs).UTC(),
		ExpiresAt:          time.Unix(0, expiresAtNs).UTC(),
		Running:            status == "running",
	}, nil
}
