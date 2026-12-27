package egress

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/sandbox/egress/metadata"
	"github.com/starsrc/bowl/internal/sandbox/egress/metadata/sqlcgen"
)

const (
	pgCodeUniqueViolation     = "23505"
	pgCodeForeignKeyViolation = "23503"
	rollbackTimeout           = 5 * time.Second
)

type storeOptions struct {
	DB        *pgxpool.Pool
	MasterKey []byte
}

type pgStore struct {
	db      *pgxpool.Pool
	queries *sqlcgen.Queries
	gcm     cipher.AEAD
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

func newPGStore(ctx context.Context, opts storeOptions) (*pgStore, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if len(opts.MasterKey) != MasterKeySize {
		return nil, fmt.Errorf("%w: master key must be %d bytes", ErrInvalidMasterKey, MasterKeySize)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(opts.MasterKey)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidMasterKey, err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidMasterKey, err)
	}
	if err := Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	return &pgStore{
		db:      opts.DB,
		queries: sqlcgen.New(opts.DB),
		gcm:     gcm,
	}, nil
}

func (s *pgStore) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return fmt.Errorf("egress: begin read tx: %w", err)
	}
	defer rollbackTx(ctx, tx)
	return fn(sqlcgen.New(tx))
}

func (s *pgStore) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("egress: begin write tx: %w", err)
	}
	defer rollbackTx(ctx, tx)
	if err := fn(sqlcgen.New(tx)); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("egress: commit write tx: %w", err)
	}
	return nil
}

func rollbackTx(ctx context.Context, tx pgx.Tx) {
	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()
	_ = tx.Rollback(rbCtx)
}

func (s *pgStore) Record(ctx context.Context, ev AuditEvent) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	decision := ev.Decision
	if decision != ActionAllow && decision != ActionDeny {
		decision = ActionDeny
	}
	_, err := s.queries.InsertAuditEvent(ctx, sqlcgen.InsertAuditEventParams{
		SandboxID:      ev.SandboxID,
		PolicyID:       string(ev.PolicyID),
		Protocol:       ev.Protocol,
		Method:         ev.Method,
		Host:           ev.Host,
		Port:           int32(ev.Port),
		ResolvedIP:     ev.ResolvedIP,
		Path:           ev.Path,
		Decision:       string(decision),
		Reason:         ev.Reason,
		StatusCode:     int32(ev.StatusCode),
		SecretInjected: ev.SecretInjected,
		SecretIDs:      secretIDsToStrings(ev.SecretIDs),
		BytesSent:      max(ev.BytesSent, 0),
		BytesReceived:  max(ev.BytesReceived, 0),
		DurationMs:     max(ev.DurationMs, 0),
		CreatedAtNs:    ev.CreatedAt.UTC().UnixNano(),
	})
	if err != nil {
		return fmt.Errorf("egress: insert audit event: %w", err)
	}
	return nil
}

func (s *pgStore) listAuditEvents(ctx context.Context, filter AuditFilter) ([]AuditEvent, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if filter.Decision != "" && filter.Decision != ActionAllow && filter.Decision != ActionDeny {
		return nil, fmt.Errorf("%w: invalid decision filter %q", ErrInvalidInput, filter.Decision)
	}
	if filter.Limit < 0 || filter.Offset < 0 {
		return nil, fmt.Errorf("%w: limit and offset must not be negative", ErrInvalidInput)
	}
	limit := filter.Limit
	if limit == 0 {
		limit = defaultAuditLimit
	}
	rows, err := s.queries.ListAuditEvents(ctx, sqlcgen.ListAuditEventsParams{
		SandboxID: filter.SandboxID,
		Decision:  string(filter.Decision),
		RowLimit:  int32(limit),
		RowOffset: int32(filter.Offset),
	})
	if err != nil {
		return nil, fmt.Errorf("egress: list audit events: %w", err)
	}
	out := make([]AuditEvent, len(rows))
	for i, row := range rows {
		out[i] = auditRowToEvent(row)
	}
	return out, nil
}

func auditRowToEvent(row sqlcgen.EgressAuditEvent) AuditEvent {
	return AuditEvent{
		ID:             row.ID,
		SandboxID:      row.SandboxID,
		PolicyID:       PolicyID(row.PolicyID),
		Protocol:       row.Protocol,
		Method:         row.Method,
		Host:           row.Host,
		Port:           int(row.Port),
		ResolvedIP:     row.ResolvedIP,
		Path:           row.Path,
		Decision:       Action(row.Decision),
		Reason:         row.Reason,
		StatusCode:     int(row.StatusCode),
		SecretInjected: row.SecretInjected,
		SecretIDs:      stringsToSecretIDs(row.SecretIDs),
		BytesSent:      row.BytesSent,
		BytesReceived:  row.BytesReceived,
		DurationMs:     row.DurationMs,
		CreatedAt:      time.Unix(0, row.CreatedAtNs).UTC(),
	}
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgCodeUniqueViolation
}

func isForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgCodeForeignKeyViolation
}

func mapPGNotFound(op string, err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return fmt.Errorf("egress: %s: %w", op, err)
}

func nonNilStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	return slices.Clone(in)
}

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	return slices.Clone(in)
}

func intsToInt32s(in []int) []int32 {
	if len(in) == 0 {
		return []int32{}
	}
	out := make([]int32, len(in))
	for i, v := range in {
		out[i] = int32(v)
	}
	return out
}

func int32sToInts(in []int32) []int {
	if len(in) == 0 {
		return nil
	}
	out := make([]int, len(in))
	for i, v := range in {
		out[i] = int(v)
	}
	return out
}

func stringsToSecretIDs(in []string) []SecretID {
	out := make([]SecretID, len(in))
	for i, id := range in {
		out[i] = SecretID(id)
	}
	return out
}

func secretIDsToStrings(in []SecretID) []string {
	out := make([]string, len(in))
	for i, id := range in {
		out[i] = string(id)
	}
	return out
}
