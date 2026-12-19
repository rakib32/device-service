package repository

import (
	"errors"
	"math"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/rakib/device-service/internal/domain"
)

func TestMapError(t *testing.T) {
	if mapError(nil, "x") != nil {
		t.Fatal("nil must stay nil")
	}
	if err := mapError(pgx.ErrNoRows, "get"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("ErrNoRows -> %v, want ErrNotFound", err)
	}

	err := mapError(&pgconn.PgError{Code: "23514", ColumnName: "name", Message: "too long"}, "insert")
	var ve *domain.ValidationError
	if !errors.As(err, &ve) || ve.Field != "name" || !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("check violation -> %v, want ValidationError on name", err)
	}

	other := errors.New("connection reset")
	if err := mapError(other, "x"); !errors.Is(err, other) || errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("other -> %v, want wrapped original", err)
	}
}

func TestToInt32(t *testing.T) {
	tests := map[int]int32{-5: 0, 0: 0, 51: 51, math.MaxInt32 + 10: math.MaxInt32}
	for in, want := range tests {
		if got := toInt32(in); got != want {
			t.Errorf("toInt32(%d) = %d, want %d", in, got, want)
		}
	}
}
