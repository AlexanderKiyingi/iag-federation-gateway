// Package testdb gives integration tests their own migrated, empty database.
//
// go test runs packages in parallel, and every package's integration tests
// TRUNCATE the federation tables, so packages must not share a database. Each
// caller names a suffix; the tests get <TEST_DATABASE_URL's db>_<suffix>,
// created on first use. LISTEN/NOTIFY is per database too, so one package's
// pushes do not wake another package's listeners.
//
// Only test code imports this package.
package testdb

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	fgpool "github.com/iag/federation-gateway/internal/db"

	fgdb "github.com/iag/federation-gateway/db"
	"github.com/iag/federation-gateway/internal/migrate"
)

// URL returns the URL of the per-package database, creating it if needed. It
// skips the test when TEST_DATABASE_URL is not set.
func URL(t *testing.T, suffix string) string {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL not set — skipping database integration tests")
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("parse TEST_DATABASE_URL: %v", err)
	}
	name := strings.TrimPrefix(u.Path, "/") + "_" + suffix
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	var exists bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, name).Scan(&exists); err != nil {
		t.Fatalf("check database: %v", err)
	}
	if !exists {
		if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil &&
			!strings.Contains(err.Error(), "already exists") {
			t.Fatalf("create database %s: %v", name, err)
		}
	}
	u.Path = "/" + name
	return u.String()
}

// Pool opens the per-package database, migrates it and empties every table.
func Pool(t *testing.T, suffix string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	cfg, err := fgpool.PoolConfig(URL(t, suffix))
	if err != nil {
		t.Fatalf("pool config: %v", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := migrate.Up(ctx, pool, fgdb.Migrations()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`TRUNCATE %s RESTART IDENTITY CASCADE`, strings.Join(Tables, ", "))); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return pool
}

// Tables are the tables Pool empties.
var Tables = []string{
	"federation_conflicts", "federation_changes", "federation_log",
	"federation_resources", "federation_node_scope", "federation_nodes",
	"federation_event_outbox",
}
