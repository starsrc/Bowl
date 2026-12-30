package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	envDatabaseURL  = "BOWL_TEST_DATABASE_URL"
	defaultMaxConns = 8
	opTimeout       = 15 * time.Second
)

func OpenPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := strings.TrimSpace(os.Getenv(envDatabaseURL))
	if dsn == "" {
		t.Skip("skipping PostgreSQL test: set BOWL_TEST_DATABASE_URL")
	}

	var buf [8]byte
	_, _ = rand.Read(buf[:])
	dbName := "bowl_test_" + hex.EncodeToString(buf[:])

	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()

	adminConn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgtest: connect admin db: %v", err)
	}
	defer adminConn.Close(ctx)
	if _, err := adminConn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{dbName}.Sanitize()); err != nil {
		t.Fatalf("pgtest: create database %s: %v", dbName, err)
	}

	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), opTimeout)
		defer dropCancel()
		conn, err := pgx.Connect(dropCtx, dsn)
		if err != nil {
			t.Errorf("pgtest: connect admin db for cleanup: %v", err)
			return
		}
		defer conn.Close(dropCtx)
		if _, err := conn.Exec(dropCtx, "DROP DATABASE IF EXISTS "+pgx.Identifier{dbName}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Errorf("pgtest: drop database %s: %v", dbName, err)
		}
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("pgtest: parse database url: %v", err)
	}
	cfg.ConnConfig.Database = dbName
	cfg.MaxConns = defaultMaxConns

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pgtest: open pool for %s: %v", dbName, err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("pgtest: ping database %s: %v", dbName, err)
	}
	return pool
}
