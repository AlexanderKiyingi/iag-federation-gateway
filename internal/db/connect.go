// Package db opens the Postgres connection pool for the federation gateway.
package db

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Schema is the Postgres schema this service owns on the shared database.
//
// Every connection pins search_path to "federation, public", so the service's
// tables, and its migration ledger, never land in public. public is shared by
// other services, and public.schema_migrations belongs to them: when this
// service used it, every boot with AUTO_MIGRATE on failed before applying
// anything ("auto-migrate failed; refusing to serve").
const Schema = "federation"

// SearchPath is the search_path every connection uses.
const SearchPath = Schema + ", public"

// PoolConfig parses url and pins the connection search_path to SearchPath,
// overriding any search_path in the URL.
func PoolConfig(url string) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = SearchPath
	return cfg, nil
}

// Connect opens and pings a pgx pool for the supplied DATABASE_URL.
func Connect(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := PoolConfig(url)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping: %w", err)
	}
	return pool, nil
}
