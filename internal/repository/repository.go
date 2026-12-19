// Package repository implements persistence for the service layer on top of
// PostgreSQL (sqlc + pgx). Types here satisfy the interfaces declared by
// their callers structurally; this package does not import those interfaces.
package repository

import (
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/attribute"

	"github.com/rakib/device-service/internal/domain"
)

const tracerScope = "github.com/rakib/device-service/internal/repository"

// errNotInTx guards operations that are only correct inside a transaction.
var errNotInTx = errors.New("operation must run within a transaction")

var dbSystem = attribute.String("db.system", "postgresql")

// Postgres error codes we translate into domain errors.
const pgCheckViolation = "23514"

// mapError converts driver errors to domain errors, keeping context via wrap.
func mapError(err error, msg string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return errors.Wrap(domain.ErrNotFound, msg)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgCheckViolation {
		return errors.Wrap(&domain.ValidationError{Field: pgErr.ColumnName, Reason: pgErr.Message}, msg)
	}
	return errors.Wrap(err, msg)
}

// toInt32 converts a positive count to int32, saturating instead of overflowing.
func toInt32(n int) int32 {
	switch {
	case n < 0:
		return 0
	case n > math.MaxInt32:
		return math.MaxInt32
	default:
		return int32(n)
	}
}
