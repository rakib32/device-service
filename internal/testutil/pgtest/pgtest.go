//go:build integration

// Package pgtest starts a disposable PostgreSQL container for integration
// tests and applies the service migrations.
package pgtest

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/rakib/device-service/internal/db"
)

// Image is the PostgreSQL image used by integration tests (matches compose).
const Image = "postgres:17-alpine"

// Postgres is a running, migrated test database.
type Postgres struct {
	URL       string
	container *postgres.PostgresContainer
}

// Start runs a PostgreSQL container and applies all migrations.
func Start(ctx context.Context) (*Postgres, error) {
	c, err := postgres.Run(ctx, Image,
		postgres.WithDatabase("devices"),
		postgres.WithUsername("devices"),
		postgres.WithPassword("devices"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, errors.Wrap(err, "failed to start postgres container")
	}
	url, err := c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, errors.Wrap(err, "failed to get connection string")
	}
	if err := db.Migrate(url); err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, err
	}
	return &Postgres{URL: url, container: c}, nil
}

// Stop terminates the container.
func (p *Postgres) Stop() {
	_ = testcontainers.TerminateContainer(p.container)
}

// Reset truncates all application tables.
func (p *Postgres) Reset(t testing.TB) {
	t.Helper()
	p.Exec(t, `TRUNCATE devices, device_state_outbox RESTART IDENTITY`)
}

// Exec runs raw SQL on a fresh connection, failing the test on error.
func (p *Postgres) Exec(t testing.TB, sql string, args ...any) {
	t.Helper()
	if err := p.TryExec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// TryExec runs raw SQL on a fresh connection and returns the error.
func (p *Postgres) TryExec(ctx context.Context, sql string, args ...any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, p.URL)
	if err != nil {
		return err
	}
	defer pool.Close()
	_, err = pool.Exec(ctx, sql, args...)
	return err
}
