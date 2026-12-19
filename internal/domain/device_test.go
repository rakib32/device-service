package domain_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
)

func ptr[T any](v T) *T { return &v }

func TestParseState(t *testing.T) {
	tests := []struct {
		in      string
		want    domain.State
		wantErr bool
	}{
		{in: "available", want: domain.StateAvailable},
		{in: "in-use", want: domain.StateInUse},
		{in: " INACTIVE ", want: domain.StateInactive},
		{in: "in_use", wantErr: true},
		{in: "", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			got, err := domain.ParseState(tc.in)
			if tc.wantErr {
				if !errors.Is(err, domain.ErrValidation) {
					t.Fatalf("err = %v, want ErrValidation", err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("ParseState(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
			}
			if got.String() != string(tc.want) {
				t.Fatalf("String() = %q", got.String())
			}
		})
	}
}

func TestNewDevice(t *testing.T) {
	long := strings.Repeat("é", domain.MaxTextLength+1)
	tests := []struct {
		name, devName, brand string
		state                domain.State
		wantState            domain.State
		wantErrField         string
	}{
		{name: "defaults to available", devName: "iPhone", brand: "Apple", wantState: domain.StateAvailable},
		{name: "explicit state", devName: "Pixel", brand: "Google", state: domain.StateInUse, wantState: domain.StateInUse},
		{name: "trims", devName: "  Galaxy ", brand: " Samsung ", wantState: domain.StateAvailable},
		{name: "max length ok", devName: strings.Repeat("é", domain.MaxTextLength), brand: "b", wantState: domain.StateAvailable},
		{name: "blank name", devName: "   ", brand: "Apple", wantErrField: "name"},
		{name: "blank brand", devName: "x", brand: "", wantErrField: "brand"},
		{name: "too long", devName: long, brand: "Apple", wantErrField: "name"},
		{name: "invalid utf8", devName: "a\xffb", brand: "Apple", wantErrField: "name"},
		{name: "bad state", devName: "x", brand: "y", state: "broken", wantErrField: "state"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d, err := domain.NewDevice(tc.devName, tc.brand, tc.state)
			if tc.wantErrField != "" {
				var ve *domain.ValidationError
				if !errors.As(err, &ve) || ve.Field != tc.wantErrField {
					t.Fatalf("err = %v, want validation error on %q", err, tc.wantErrField)
				}
				if !errors.Is(err, domain.ErrValidation) {
					t.Fatal("validation error must match ErrValidation")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if d.ID == uuid.Nil || d.ID.Version() != 7 {
				t.Errorf("ID = %s, want a UUIDv7", d.ID)
			}
			if d.Name != strings.TrimSpace(tc.devName) || d.Brand != strings.TrimSpace(tc.brand) {
				t.Errorf("got name=%q brand=%q, want trimmed input", d.Name, d.Brand)
			}
			if d.State != tc.wantState {
				t.Errorf("State = %q, want %q", d.State, tc.wantState)
			}
			if !d.CreatedAt.IsZero() {
				t.Error("CreatedAt must be left for the database to assign")
			}
		})
	}
}

func TestDevice_ApplyUpdate(t *testing.T) {
	tests := []struct {
		name      string
		current   domain.State
		update    domain.DeviceUpdate
		wantErr   error
		wantName  string
		wantBrand string
		wantState domain.State
		changed   bool
	}{
		{
			name: "partial name update", current: domain.StateAvailable,
			update:   domain.DeviceUpdate{Name: ptr("New")},
			wantName: "New", wantBrand: "Brand", wantState: domain.StateAvailable,
		},
		{
			name: "full update when available", current: domain.StateAvailable,
			update:   domain.DeviceUpdate{Name: ptr(" N "), Brand: ptr("B2"), State: ptr(domain.StateInUse)},
			wantName: "N", wantBrand: "B2", wantState: domain.StateInUse, changed: true,
		},
		{
			name: "state change while in use", current: domain.StateInUse,
			update:   domain.DeviceUpdate{State: ptr(domain.StateAvailable)},
			wantName: "Name", wantBrand: "Brand", wantState: domain.StateAvailable, changed: true,
		},
		{
			name: "same state is not a change", current: domain.StateInactive,
			update:   domain.DeviceUpdate{State: ptr(domain.StateInactive)},
			wantName: "Name", wantBrand: "Brand", wantState: domain.StateInactive,
		},
		{
			name: "in use: echoing name and brand is allowed", current: domain.StateInUse,
			update:   domain.DeviceUpdate{Name: ptr("Name"), Brand: ptr(" Brand "), State: ptr(domain.StateInUse)},
			wantName: "Name", wantBrand: "Brand", wantState: domain.StateInUse,
		},
		{
			name: "in use: name change rejected", current: domain.StateInUse,
			update: domain.DeviceUpdate{Name: ptr("Other")}, wantErr: domain.ErrDeviceInUse,
		},
		{
			name: "in use: brand change rejected", current: domain.StateInUse,
			update: domain.DeviceUpdate{Brand: ptr("Other")}, wantErr: domain.ErrDeviceInUse,
		},
		{
			name: "in use: leaving in-use does not unlock name in the same request", current: domain.StateInUse,
			update:  domain.DeviceUpdate{Name: ptr("Other"), State: ptr(domain.StateAvailable)},
			wantErr: domain.ErrDeviceInUse,
		},
		{
			name: "entering in-use may still change name", current: domain.StateAvailable,
			update:   domain.DeviceUpdate{Name: ptr("Other"), State: ptr(domain.StateInUse)},
			wantName: "Other", wantBrand: "Brand", wantState: domain.StateInUse, changed: true,
		},
		{
			name: "empty update", current: domain.StateAvailable,
			update: domain.DeviceUpdate{}, wantErr: domain.ErrValidation,
		},
		{
			name: "blank name", current: domain.StateAvailable,
			update: domain.DeviceUpdate{Name: ptr(" ")}, wantErr: domain.ErrValidation,
		},
		{
			name: "blank brand", current: domain.StateAvailable,
			update: domain.DeviceUpdate{Brand: ptr("")}, wantErr: domain.ErrValidation,
		},
		{
			name: "invalid state", current: domain.StateAvailable,
			update: domain.DeviceUpdate{State: ptr(domain.State("gone"))}, wantErr: domain.ErrValidation,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := &domain.Device{ID: uuid.New(), Name: "Name", Brand: "Brand", State: tc.current}
			before := *d

			tr, err := d.ApplyUpdate(tc.update)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				if *d != before {
					t.Fatalf("device mutated on error: %+v", d)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if d.Name != tc.wantName || d.Brand != tc.wantBrand || d.State != tc.wantState {
				t.Fatalf("got %q/%q/%q, want %q/%q/%q", d.Name, d.Brand, d.State, tc.wantName, tc.wantBrand, tc.wantState)
			}
			if tr.From != tc.current || tr.To != tc.wantState || tr.Changed() != tc.changed {
				t.Fatalf("transition = %+v (changed=%v), want %s->%s changed=%v", tr, tr.Changed(), tc.current, tc.wantState, tc.changed)
			}
		})
	}
}

func TestDevice_CanDelete(t *testing.T) {
	for _, s := range domain.States() {
		d := &domain.Device{State: s}
		err := d.CanDelete()
		if s == domain.StateInUse {
			if !errors.Is(err, domain.ErrDeviceInUse) {
				t.Errorf("state %s: err = %v, want ErrDeviceInUse", s, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("state %s: unexpected error %v", s, err)
		}
	}
}

func TestNewStateChangedEvent(t *testing.T) {
	id := uuid.New()
	evt := domain.NewStateChangedEvent(id, domain.Transition{From: domain.StateAvailable, To: domain.StateInUse})
	if evt.DeviceID != id || evt.PreviousState != domain.StateAvailable || evt.NewState != domain.StateInUse {
		t.Fatalf("unexpected event %+v", evt)
	}
}

func TestValidationError_Message(t *testing.T) {
	_, err := domain.ParseState("x")
	if !strings.HasPrefix(err.Error(), "state: must be one of available, in-use, inactive") {
		t.Fatalf("unexpected message %q", err.Error())
	}
	d := &domain.Device{}
	if _, err := d.ApplyUpdate(domain.DeviceUpdate{}); !strings.HasPrefix(err.Error(), "at least one of") {
		t.Fatalf("unexpected message %q", err.Error())
	}
}
