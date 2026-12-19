//go:build integration

package db_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/db"
	"github.com/rakib/device-service/internal/db/sqlc"
	"github.com/rakib/device-service/internal/testutil/pgtest"
)

var (
	pg       *pgtest.Postgres
	database *db.DB
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	if pg, err = pgtest.Start(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if database, err = db.New(ctx, pg.URL, db.Options{MaxConns: 4}); err != nil {
		pg.Stop()
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	database.Close()
	pg.Stop()
	os.Exit(code)
}

func insert(ctx context.Context, t *testing.T) uuid.UUID {
	t.Helper()
	id := uuid.New()
	if _, err := database.Queries(ctx).CreateDevice(ctx, sqlc.CreateDeviceParams{
		ID: id, Name: "n", Brand: "b", State: sqlc.DeviceStateAvailable,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	return id
}

func exists(t *testing.T, id uuid.UUID) bool {
	t.Helper()
	_, err := database.Queries(context.Background()).GetDevice(context.Background(), id)
	return err == nil
}

func TestMigrate_Idempotent(t *testing.T) {
	if err := db.Migrate(pg.URL); err != nil {
		t.Fatalf("second migrate run should be a no-op, got %v", err)
	}
}

func TestPing(t *testing.T) {
	if err := database.Ping(context.Background()); err != nil {
		t.Fatalf("ping: %v", err)
	}
}

func TestWithinTx_Commit(t *testing.T) {
	pg.Reset(t)
	var id uuid.UUID
	err := database.WithinTx(context.Background(), func(ctx context.Context) error {
		if !db.InTx(ctx) {
			t.Fatal("context inside WithinTx must carry the transaction")
		}
		id = insert(ctx, t)
		return nil
	})
	if err != nil {
		t.Fatalf("WithinTx: %v", err)
	}
	if !exists(t, id) {
		t.Fatal("row should be committed")
	}
}

func TestWithinTx_RollbackOnError(t *testing.T) {
	pg.Reset(t)
	boom := errors.New("boom")
	var id uuid.UUID
	err := database.WithinTx(context.Background(), func(ctx context.Context) error {
		id = insert(ctx, t)
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if exists(t, id) {
		t.Fatal("row should be rolled back")
	}
}

func TestWithinTx_RollbackOnPanic(t *testing.T) {
	pg.Reset(t)
	var id uuid.UUID
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic should be re-raised")
			}
		}()
		_ = database.WithinTx(context.Background(), func(ctx context.Context) error {
			id = insert(ctx, t)
			panic("kaboom")
		})
	}()
	if exists(t, id) {
		t.Fatal("row should be rolled back after panic")
	}
}

func TestWithinTx_NestedJoinsOuter(t *testing.T) {
	pg.Reset(t)
	boom := errors.New("outer fails")
	var inner uuid.UUID
	err := database.WithinTx(context.Background(), func(ctx context.Context) error {
		if err := database.WithinTx(ctx, func(ctx context.Context) error {
			inner = insert(ctx, t)
			return nil
		}); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if exists(t, inner) {
		t.Fatal("nested work must roll back with the outer transaction")
	}
}

func TestWithinTx_CancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := database.WithinTx(ctx, func(context.Context) error { return nil }); err == nil {
		t.Fatal("expected error when beginning a transaction on a cancelled context")
	}
}

func TestNew_Unreachable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.New(ctx, pg.URL, db.Options{}); err == nil {
		t.Fatal("expected ping error")
	}
}
