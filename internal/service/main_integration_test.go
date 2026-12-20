//go:build integration

package service_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/rakib/device-service/internal/db"
	"github.com/rakib/device-service/internal/testutil/pgtest"
	"github.com/rakib/device-service/internal/testutil/redistest"
)

var (
	pg        *pgtest.Postgres
	database  *db.DB
	redisAddr string
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	var err error
	if pg, err = pgtest.Start(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer pg.Stop()

	r, err := redistest.Start(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer r.Stop()
	redisAddr = r.Addr

	if database, err = db.New(ctx, pg.URL, db.Options{MaxConns: 16}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer database.Close()

	return m.Run()
}
