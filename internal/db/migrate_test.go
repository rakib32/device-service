package db

import (
	"context"
	"testing"
)

func TestToMigrateURL(t *testing.T) {
	tests := map[string]string{
		"postgres://u:p@h:5432/d?sslmode=disable":   "pgx5://u:p@h:5432/d?sslmode=disable",
		"postgresql://u:p@h:5432/d?sslmode=disable": "pgx5://u:p@h:5432/d?sslmode=disable",
		"pgx5://u:p@h/d": "pgx5://u:p@h/d",
	}
	for in, want := range tests {
		if got := toMigrateURL(in); got != want {
			t.Errorf("toMigrateURL(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNew_InvalidURL(t *testing.T) {
	if _, err := New(context.Background(), "::not a url::", Options{}); err == nil {
		t.Fatal("expected error for invalid url")
	}
}

func TestInTx_EmptyContext(t *testing.T) {
	if InTx(context.Background()) {
		t.Fatal("background context must not report a transaction")
	}
}
