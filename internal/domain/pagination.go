package domain

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Page size bounds for list queries.
const (
	DefaultPageSize = 50
	MaxPageSize     = 200
)

// Cursor is a keyset position in the (created_at DESC, id DESC) ordering.
// The next page holds the rows strictly after this position.
type Cursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

type cursorWire struct {
	T  string    `json:"t"`
	ID uuid.UUID `json:"id"`
}

// CursorAfter returns the cursor that points just past d.
func CursorAfter(d Device) Cursor {
	return Cursor{CreatedAt: d.CreatedAt, ID: d.ID}
}

// Encode returns an opaque, URL-safe token. Clients must treat it as opaque.
func (c Cursor) Encode() string {
	// Marshaling a struct of a string and a UUID cannot fail.
	b, _ := json.Marshal(cursorWire{T: c.CreatedAt.UTC().Format(time.RFC3339Nano), ID: c.ID})
	return base64.RawURLEncoding.EncodeToString(b)
}

// DecodeCursor parses a token produced by Encode.
func DecodeCursor(token string) (Cursor, error) {
	bad := invalid("cursor", "is malformed")
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return Cursor{}, bad
	}
	var w cursorWire
	if err := json.Unmarshal(raw, &w); err != nil || w.ID == uuid.Nil {
		return Cursor{}, bad
	}
	t, err := time.Parse(time.RFC3339Nano, w.T)
	if err != nil {
		return Cursor{}, bad
	}
	return Cursor{CreatedAt: t, ID: w.ID}, nil
}

// ListFilter selects and paginates devices. Brand matches case-insensitively.
type ListFilter struct {
	Brand *string
	State *State
	Limit int
	After *Cursor
}

// Normalize applies defaults and validates the filter in place:
// a zero Limit becomes DefaultPageSize, a blank brand means "any brand".
func (f *ListFilter) Normalize() error {
	if f.Limit == 0 {
		f.Limit = DefaultPageSize
	}
	if f.Limit < 1 || f.Limit > MaxPageSize {
		return invalid("limit", fmt.Sprintf("must be between 1 and %d", MaxPageSize))
	}
	if f.Brand != nil {
		b := strings.TrimSpace(*f.Brand)
		if b == "" {
			f.Brand = nil
		} else {
			f.Brand = &b
		}
	}
	if f.State != nil && !f.State.Valid() {
		return invalid("state", fmt.Sprintf("must be one of %s", joinStates()))
	}
	return nil
}

// Page is one page of devices. Next is nil on the last page.
type Page struct {
	Items []Device
	Next  *Cursor
}
