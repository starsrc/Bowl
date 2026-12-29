package pg

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/pg/pgtest"
)

type fakeTx struct {
	pgx.Tx

	commitErr   error
	rollbackErr error

	commitCalls    int
	commitCtx      context.Context
	rollbackCalls  int
	rollbackCtx    context.Context
	rollbackCtxErr error
}

func (f *fakeTx) Commit(ctx context.Context) error {
	f.commitCalls++
	f.commitCtx = ctx
	return f.commitErr
}

func (f *fakeTx) Rollback(ctx context.Context) error {
	f.rollbackCalls++
	f.rollbackCtx = ctx
	f.rollbackCtxErr = ctx.Err()
	return f.rollbackErr
}

type fakeBeginner struct {
	tx         *fakeTx
	beginErr   error
	beginTxErr error

	beginCalls   int
	beginCtx     context.Context
	beginTxCalls int
	beginTxCtx   context.Context
	beginTxOpts  pgx.TxOptions
}

func (b *fakeBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	b.beginCalls++
	b.beginCtx = ctx
	if b.beginErr != nil {
		return nil, b.beginErr
	}
	return b.tx, nil
}

func (b *fakeBeginner) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	b.beginTxCalls++
	b.beginTxCtx = ctx
	b.beginTxOpts = txOptions
	if b.beginTxErr != nil {
		return nil, b.beginTxErr
	}
	return b.tx, nil
}

func TestReadTx(t *testing.T) {
	t.Run("opens repeatable read-only tx and defers rollback with background context", func(t *testing.T) {
		tx := &fakeTx{}
		db := &fakeBeginner{tx: tx}
		ctx, cancel := context.WithCancel(context.Background())

		var gotTx pgx.Tx
		err := ReadTx(ctx, db, func(active pgx.Tx) error {
			gotTx = active
			cancel()
			return nil
		})
		if err != nil {
			t.Fatalf("ReadTx returned error: %v", err)
		}
		if db.beginTxCalls != 1 {
			t.Fatalf("BeginTx calls = %d, want 1", db.beginTxCalls)
		}
		if db.beginCalls != 0 {
			t.Fatalf("Begin calls = %d, want 0", db.beginCalls)
		}
		if db.beginTxCtx != ctx {
			t.Fatal("BeginTx did not receive caller context")
		}
		if db.beginTxOpts.IsoLevel != pgx.RepeatableRead || db.beginTxOpts.AccessMode != pgx.ReadOnly {
			t.Fatalf("BeginTx options = %+v, want RepeatableRead + ReadOnly", db.beginTxOpts)
		}
		if gotTx != tx {
			t.Fatal("callback did not receive opened tx")
		}
		if tx.commitCalls != 0 {
			t.Fatalf("Commit calls = %d, want 0", tx.commitCalls)
		}
		if tx.rollbackCalls != 1 {
			t.Fatalf("Rollback calls = %d, want 1", tx.rollbackCalls)
		}
		if tx.rollbackCtxErr != nil {
			t.Fatalf("Rollback context err = %v, want non-canceled background context", tx.rollbackCtxErr)
		}
	})

	t.Run("propagates BeginTx error without invoking callback", func(t *testing.T) {
		beginErr := errors.New("begin failed")
		db := &fakeBeginner{beginTxErr: beginErr}
		called := false

		err := ReadTx(context.Background(), db, func(pgx.Tx) error {
			called = true
			return nil
		})
		if !errors.Is(err, beginErr) {
			t.Fatalf("ReadTx = %v, want %v", err, beginErr)
		}
		if called {
			t.Fatal("callback was invoked after BeginTx error")
		}
	})

	t.Run("propagates callback error and rolls back", func(t *testing.T) {
		tx := &fakeTx{}
		db := &fakeBeginner{tx: tx}
		fnErr := errors.New("query failed")

		err := ReadTx(context.Background(), db, func(pgx.Tx) error {
			return fnErr
		})
		if !errors.Is(err, fnErr) {
			t.Fatalf("ReadTx = %v, want %v", err, fnErr)
		}
		if tx.commitCalls != 0 {
			t.Fatalf("Commit calls = %d, want 0", tx.commitCalls)
		}
		if tx.rollbackCalls != 1 {
			t.Fatalf("Rollback calls = %d, want 1", tx.rollbackCalls)
		}
	})
}

func TestWriteTx(t *testing.T) {
	t.Run("commits on nil error and defers rollback with background context", func(t *testing.T) {
		tx := &fakeTx{}
		db := &fakeBeginner{tx: tx}
		ctx := context.Background()

		var gotTx pgx.Tx
		err := WriteTx(ctx, db, func(active pgx.Tx) error {
			gotTx = active
			return nil
		})
		if err != nil {
			t.Fatalf("WriteTx returned error: %v", err)
		}
		if db.beginCalls != 1 {
			t.Fatalf("Begin calls = %d, want 1", db.beginCalls)
		}
		if db.beginTxCalls != 0 {
			t.Fatalf("BeginTx calls = %d, want 0", db.beginTxCalls)
		}
		if db.beginCtx != ctx {
			t.Fatal("Begin did not receive caller context")
		}
		if gotTx != tx {
			t.Fatal("callback did not receive opened tx")
		}
		if tx.commitCalls != 1 {
			t.Fatalf("Commit calls = %d, want 1", tx.commitCalls)
		}
		if tx.commitCtx != ctx {
			t.Fatal("Commit did not receive caller context")
		}
		if tx.rollbackCalls != 1 {
			t.Fatalf("Rollback calls = %d, want 1", tx.rollbackCalls)
		}
		if tx.rollbackCtxErr != nil {
			t.Fatalf("Rollback context err = %v, want nil", tx.rollbackCtxErr)
		}
	})

	t.Run("propagates Begin error without invoking callback", func(t *testing.T) {
		beginErr := errors.New("begin failed")
		db := &fakeBeginner{beginErr: beginErr}
		called := false

		err := WriteTx(context.Background(), db, func(pgx.Tx) error {
			called = true
			return nil
		})
		if !errors.Is(err, beginErr) {
			t.Fatalf("WriteTx = %v, want %v", err, beginErr)
		}
		if called {
			t.Fatal("callback was invoked after Begin error")
		}
	})

	t.Run("rolls back without commit on callback error", func(t *testing.T) {
		tx := &fakeTx{}
		db := &fakeBeginner{tx: tx}
		ctx, cancel := context.WithCancel(context.Background())
		fnErr := errors.New("exec failed")

		err := WriteTx(ctx, db, func(pgx.Tx) error {
			cancel()
			return fnErr
		})
		if !errors.Is(err, fnErr) {
			t.Fatalf("WriteTx = %v, want %v", err, fnErr)
		}
		if tx.commitCalls != 0 {
			t.Fatalf("Commit calls = %d, want 0", tx.commitCalls)
		}
		if tx.rollbackCalls != 1 {
			t.Fatalf("Rollback calls = %d, want 1", tx.rollbackCalls)
		}
		if tx.rollbackCtxErr != nil {
			t.Fatalf("Rollback context err = %v, want non-canceled background context", tx.rollbackCtxErr)
		}
	})

	t.Run("propagates Commit error", func(t *testing.T) {
		commitErr := errors.New("commit failed")
		tx := &fakeTx{commitErr: commitErr}
		db := &fakeBeginner{tx: tx}

		err := WriteTx(context.Background(), db, func(pgx.Tx) error {
			return nil
		})
		if !errors.Is(err, commitErr) {
			t.Fatalf("WriteTx = %v, want %v", err, commitErr)
		}
		if tx.commitCalls != 1 {
			t.Fatalf("Commit calls = %d, want 1", tx.commitCalls)
		}
		if tx.rollbackCalls != 1 {
			t.Fatalf("Rollback calls = %d, want 1", tx.rollbackCalls)
		}
	})
}

func TestReadWriteTxIntegration(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	if _, err := pool.Exec(ctx, `CREATE TABLE pg_tx_items (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	if err := WriteTx(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO pg_tx_items (id) VALUES (1)`)
		return err
	}); err != nil {
		t.Fatalf("WriteTx commit failed: %v", err)
	}

	wantErr := errors.New("abort write")
	if err := WriteTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO pg_tx_items (id) VALUES (2)`); err != nil {
			return err
		}
		return wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("WriteTx rollback err = %v, want %v", err, wantErr)
	}

	var (
		count    int
		isoLevel string
		readOnly string
	)
	if err := ReadTx(ctx, pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SHOW transaction_isolation`).Scan(&isoLevel); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SHOW transaction_read_only`).Scan(&readOnly); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT COUNT(*) FROM pg_tx_items`).Scan(&count)
	}); err != nil {
		t.Fatalf("ReadTx failed: %v", err)
	}
	if isoLevel != "repeatable read" {
		t.Fatalf("transaction_isolation = %q, want %q", isoLevel, "repeatable read")
	}
	if readOnly != "on" {
		t.Fatalf("transaction_read_only = %q, want %q", readOnly, "on")
	}
	if count != 1 {
		t.Fatalf("pg_tx_items count = %d, want 1", count)
	}
}
