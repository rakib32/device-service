//go:build integration

package repository_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/rakib/device-service/internal/db"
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
	if database, err = db.New(ctx, pg.URL, db.Options{MaxConns: 8}); err != nil {
		pg.Stop()
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	database.Close()
	pg.Stop()
	os.Exit(code)
}
