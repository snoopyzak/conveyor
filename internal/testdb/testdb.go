// Package testdb gives each test its own freshly migrated PostgreSQL schema,
// so integration tests can run in parallel against one database.
package testdb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/snoopyzak/conveyor/internal/migrate"
)

// EnvVar names the connection string used by integration tests.
const EnvVar = "CONVEYOR_TEST_DATABASE_URL"

// New returns a pool whose search_path points at a new, migrated schema.
// The schema is dropped when the test ends. Skips if EnvVar is not set.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv(EnvVar)
	if url == "" {
		t.Skipf("set %s to run integration tests against PostgreSQL", EnvVar)
	}
	ctx := context.Background()
	schema := fmt.Sprintf("test_%d_%d", time.Now().UnixNano(), rand.IntN(1e6))

	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("create schema: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}

	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 20
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migrate.Up(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	return pool
}
