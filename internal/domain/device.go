package domain

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// MaxTextLength bounds the length (in characters) of name and brand.
const MaxTextLength = 255

// State is the lifecycle state of a device.
type State string

// Supported device states.
const (
	StateAvailable State = "available"
	StateInUse     State = "in-use"
	StateInactive  State = "inactive"
)

// States lists every valid state, in display order.
func States() []State {
	return []State{StateAvailable, StateInUse, StateInactive}
}

// String returns the string representation of the state.
func (s State) String() string { return string(s) }

// Valid reports whether s is a supported state.
func (s State) Valid() bool {
	switch s {
	case StateAvailable, StateInUse, StateInactive:
		return true
	default:
		return false
	}
}

// ParseState converts user input (case-insensitive, surrounding spaces
// ignored) into a State.
func ParseState(raw string) (State, error) {
	s := State(strings.ToLower(strings.TrimSpace(raw)))
	if !s.Valid() {
		return "", invalid("state", fmt.Sprintf("must be one of %s", joinStates()))
	}
	return s, nil
}

func joinStates() string {
	parts := make([]string, 0, len(States()))
	for _, s := range States() {
		parts = append(parts, string(s))
	}
	return strings.Join(parts, ", ")
}

// Device is the device aggregate.
//
// CreatedAt is assigned by the database on insert and never changes afterwards.
// The domain exposes no way to modify it.
type Device struct {
	ID        uuid.UUID
	Name      string
	Brand     string
	State     State
	CreatedAt time.Time
	UpdatedAt time.Time
}

// NewDevice validates input and builds a device ready to be persisted.
// An empty state defaults to StateAvailable. The ID is a UUIDv7, so new rows
// are appended in time order (good B-tree locality).
func NewDevice(name, brand string, state State) (*Device, error) {
	name, err := normalizeText("name", name)
	if err != nil {
		return nil, err
	}
	brand, err = normalizeText("brand", brand)
	if err != nil {
		return nil, err
	}
	if state == "" {
		state = StateAvailable
	}
	if !state.Valid() {
		return nil, invalid("state", fmt.Sprintf("must be one of %s", joinStates()))
	}

	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("generate device id: %w", err)
	}
	return &Device{ID: id, Name: name, Brand: brand, State: state}, nil
}

// DeviceUpdate is a full or partial update. Nil fields are left unchanged.
// A full replacement (PUT) sets every field.
type DeviceUpdate struct {
	Name  *string
	Brand *string
	State *State
}

// IsEmpty reports whether the update changes nothing.
func (u DeviceUpdate) IsEmpty() bool {
	return u.Name == nil && u.Brand == nil && u.State == nil
}

// Transition describes the state before and after an update.
type Transition struct {
	From State
	To   State
}

// Changed reports whether the state actually changed.
func (t Transition) Changed() bool { return t.From != t.To }

// ApplyUpdate validates u against the device's current (persisted) state and
// applies it in place. It does nothing to d when it returns an error.
//
// Rules:
//   - at least one field must be provided;
//   - name/brand must be non-blank and at most MaxTextLength characters;
//   - while the device is in use, name and brand cannot change. Sending the
//     current value again is allowed, so a full PUT that echoes them works.
//     The check uses the state before the update, so a request that moves a
//     device out of in-use cannot change name/brand in the same call;
//   - any state may move to any other state; setting the same state is a no-op.
func (d *Device) ApplyUpdate(u DeviceUpdate) (Transition, error) {
	tr := Transition{From: d.State, To: d.State}
	if u.IsEmpty() {
		return tr, invalid("", "at least one of name, brand or state must be provided")
	}

	name, brand, state := d.Name, d.Brand, d.State
	var err error
	if u.Name != nil {
		if name, err = normalizeText("name", *u.Name); err != nil {
			return tr, err
		}
	}
	if u.Brand != nil {
		if brand, err = normalizeText("brand", *u.Brand); err != nil {
			return tr, err
		}
	}
	if u.State != nil {
		if !u.State.Valid() {
			return tr, invalid("state", fmt.Sprintf("must be one of %s", joinStates()))
		}
		state = *u.State
	}

	if d.State == StateInUse && (name != d.Name || brand != d.Brand) {
		return tr, fmt.Errorf("%w: name and brand cannot be updated while the device is in use", ErrDeviceInUse)
	}

	d.Name, d.Brand, d.State = name, brand, state
	tr.To = state
	return tr, nil
}

// CanDelete returns ErrDeviceInUse if the device must not be deleted.
func (d *Device) CanDelete() error {
	if d.State == StateInUse {
		return fmt.Errorf("%w: in-use devices cannot be deleted", ErrDeviceInUse)
	}
	return nil
}

func normalizeText(field, value string) (string, error) {
	v := strings.TrimSpace(value)
	switch {
	case v == "":
		return "", invalid(field, "must not be empty")
	case !utf8.ValidString(v):
		return "", invalid(field, "must be valid UTF-8")
	case utf8.RuneCountInString(v) > MaxTextLength:
		return "", invalid(field, fmt.Sprintf("must be at most %d characters", MaxTextLength))
	}
	return v, nil
}
