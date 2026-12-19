package domain_test

import (
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
)

func TestCursor_RoundTrip(t *testing.T) {
	// Postgres timestamptz has microsecond precision; make sure it survives.
	created := time.Date(2026, 12, 19, 10, 11, 12, 123456000, time.FixedZone("CET", 3600))
	want := domain.CursorAfter(domain.Device{ID: uuid.New(), CreatedAt: created})

	got, err := domain.DecodeCursor(want.Encode())
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !got.CreatedAt.Equal(want.CreatedAt) || got.ID != want.ID {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}
}

func TestDecodeCursor_Invalid(t *testing.T) {
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	tests := map[string]string{
		"not base64":   "%%%",
		"not json":     enc("nope"),
		"missing id":   enc(`{"t":"2026-01-01T00:00:00Z"}`),
		"bad time":     enc(`{"t":"yesterday","id":"` + uuid.NewString() + `"}`),
		"bad uuid":     enc(`{"t":"2026-01-01T00:00:00Z","id":"xyz"}`),
		"empty string": "",
	}
	for name, token := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := domain.DecodeCursor(token)
			var ve *domain.ValidationError
			if !errors.As(err, &ve) || ve.Field != "cursor" {
				t.Fatalf("err = %v, want cursor validation error", err)
			}
		})
	}
}

func TestListFilter_Normalize(t *testing.T) {
	tests := []struct {
		name      string
		in        domain.ListFilter
		wantLimit int
		wantBrand *string
		wantErr   string
	}{
		{name: "defaults limit", in: domain.ListFilter{}, wantLimit: domain.DefaultPageSize},
		{name: "keeps limit", in: domain.ListFilter{Limit: 10}, wantLimit: 10},
		{name: "max limit", in: domain.ListFilter{Limit: domain.MaxPageSize}, wantLimit: domain.MaxPageSize},
		{name: "trims brand", in: domain.ListFilter{Brand: ptr(" Apple ")}, wantLimit: 50, wantBrand: ptr("Apple")},
		{name: "blank brand ignored", in: domain.ListFilter{Brand: ptr("  ")}, wantLimit: 50},
		{name: "limit too big", in: domain.ListFilter{Limit: domain.MaxPageSize + 1}, wantErr: "limit"},
		{name: "negative limit", in: domain.ListFilter{Limit: -1}, wantErr: "limit"},
		{name: "invalid state", in: domain.ListFilter{State: ptr(domain.State("nope"))}, wantErr: "state"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := tc.in
			err := f.Normalize()
			if tc.wantErr != "" {
				var ve *domain.ValidationError
				if !errors.As(err, &ve) || ve.Field != tc.wantErr {
					t.Fatalf("err = %v, want validation error on %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if f.Limit != tc.wantLimit {
				t.Errorf("Limit = %d, want %d", f.Limit, tc.wantLimit)
			}
			switch {
			case tc.wantBrand == nil && f.Brand != nil:
				t.Errorf("Brand = %q, want nil", *f.Brand)
			case tc.wantBrand != nil && (f.Brand == nil || *f.Brand != *tc.wantBrand):
				t.Errorf("Brand = %v, want %q", f.Brand, *tc.wantBrand)
			}
		})
	}
}
