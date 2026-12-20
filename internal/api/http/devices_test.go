package http_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	pkgerrors "github.com/pkg/errors"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/service"
)

type deviceJSON struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Brand     string    `json:"brand"`
	State     string    `json:"state"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type pageJSON struct {
	Items      []deviceJSON `json:"items"`
	NextCursor *string      `json:"next_cursor"`
}

func sampleDevice(state domain.State) *domain.Device {
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("X", 3600))
	return &domain.Device{
		ID:        uuid.New(),
		Name:      "Pixel 9",
		Brand:     "Google",
		State:     state,
		CreatedAt: created,
		UpdatedAt: created.Add(time.Minute),
	}
}

func TestCreateDevice(t *testing.T) {
	t.Run("created", func(t *testing.T) {
		h := newHarness(t, nil)
		d := sampleDevice(domain.StateInUse)
		h.svc.CreateFunc = func(context.Context, service.CreateDeviceInput) (*domain.Device, error) { return d, nil }

		rec := h.do(http.MethodPost, "/v1/devices", `{"name":"Pixel 9","brand":"Google","state":" IN-USE "}`)
		expectStatus(t, rec, http.StatusCreated)
		if loc := rec.Header().Get("Location"); loc != "/v1/devices/"+d.ID.String() {
			t.Errorf("Location = %q", loc)
		}
		got := decode[deviceJSON](t, rec)
		if got.ID != d.ID || got.Name != "Pixel 9" || got.State != "in-use" || !got.CreatedAt.Equal(d.CreatedAt) ||
			got.CreatedAt.Location() != time.UTC {
			t.Errorf("body = %+v", got)
		}
		if in := h.svc.CreateCalls()[0].In; in.Name != "Pixel 9" || in.Brand != "Google" || in.State != domain.StateInUse {
			t.Errorf("service input = %+v", in)
		}
	})

	t.Run("state is optional", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.CreateFunc = func(context.Context, service.CreateDeviceInput) (*domain.Device, error) {
			return sampleDevice(domain.StateAvailable), nil
		}
		expectStatus(t, h.do(http.MethodPost, "/v1/devices", `{"name":"a","brand":"b"}`), http.StatusCreated)
		if in := h.svc.CreateCalls()[0].In; in.State != "" {
			t.Errorf("state = %q, want empty (service default)", in.State)
		}
	})

	t.Run("service validation error", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.CreateFunc = func(context.Context, service.CreateDeviceInput) (*domain.Device, error) {
			return nil, pkgerrors.Wrap(&domain.ValidationError{Field: "name", Reason: "must not be empty"}, "failed to create device")
		}
		e := expectError(t, h.do(http.MethodPost, "/v1/devices", `{"name":"","brand":"b"}`), http.StatusBadRequest, "validation_failed", "name")
		if e.Message != "name: must not be empty" {
			t.Errorf("message = %q", e.Message)
		}
	})

	t.Run("internal errors are not leaked", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.CreateFunc = func(context.Context, service.CreateDeviceInput) (*domain.Device, error) {
			return nil, errors.New("pq: password authentication failed")
		}
		e := expectError(t, h.do(http.MethodPost, "/v1/devices", `{"name":"a","brand":"b"}`), http.StatusInternalServerError, "internal_error", "")
		if strings.Contains(e.Message, "password") {
			t.Errorf("internal error leaked: %q", e.Message)
		}
		if !strings.Contains(h.logs.String(), "password authentication failed") {
			t.Error("internal error not logged")
		}
	})
}

// TestRequestBodies covers strict body decoding, shared by POST, PUT and PATCH.
func TestRequestBodies(t *testing.T) {
	id := uuid.NewString()
	tests := []struct {
		name   string
		body   string
		status int
		code   string
		field  string
	}{
		{"read-only created_at", `{"name":"a","brand":"b","created_at":"2020-01-01T00:00:00Z"}`, 400, "validation_failed", "created_at"},
		{"read-only id", `{"id":"` + id + `","name":"a","brand":"b"}`, 400, "validation_failed", "id"},
		{"read-only updated_at", `{"name":"a","brand":"b","updated_at":"2020-01-01T00:00:00Z"}`, 400, "validation_failed", "updated_at"},
		{"unknown field", `{"name":"a","brand":"b","colour":"red"}`, 400, "validation_failed", "colour"},
		{"wrong type", `{"name":5,"brand":"b"}`, 400, "validation_failed", "name"},
		{"not an object", `["a"]`, 400, "validation_failed", ""},
		{"malformed", `{"name":`, 400, "validation_failed", ""},
		{"syntax error", `{"name" "a"}`, 400, "validation_failed", ""},
		{"empty", ``, 400, "validation_failed", ""},
		{"trailing data", `{"name":"a","brand":"b"} {}`, 400, "validation_failed", ""},
		{"invalid state", `{"name":"a","brand":"b","state":"broken"}`, 400, "validation_failed", "state"},
		{"too large", `{"name":"` + strings.Repeat("a", 1<<20) + `","brand":"b"}`, 413, "payload_too_large", ""},
	}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch} {
		for _, tc := range tests {
			t.Run(method+" "+tc.name, func(t *testing.T) {
				h := newHarness(t, nil)
				target := "/v1/devices"
				if method != http.MethodPost {
					target += "/" + id
				}
				e := expectError(t, h.do(method, target, tc.body), tc.status, tc.code, tc.field)
				if tc.field == "created_at" && !strings.Contains(e.Message, "read-only") {
					t.Errorf("message = %q, want it to say read-only", e.Message)
				}
				if len(h.svc.CreateCalls())+len(h.svc.UpdateCalls()) != 0 {
					t.Error("service called for an invalid body")
				}
			})
		}
	}
}

func TestGetDevice(t *testing.T) {
	h := newHarness(t, nil)
	d := sampleDevice(domain.StateAvailable)
	h.svc.GetFunc = func(_ context.Context, id uuid.UUID) (*domain.Device, error) {
		if id == d.ID {
			return d, nil
		}
		return nil, pkgerrors.Wrap(domain.ErrNotFound, "failed to get device")
	}

	rec := h.do(http.MethodGet, "/v1/devices/"+d.ID.String(), "")
	expectStatus(t, rec, http.StatusOK)
	if got := decode[deviceJSON](t, rec); got.ID != d.ID || got.Brand != "Google" || !got.UpdatedAt.Equal(d.UpdatedAt) {
		t.Errorf("body = %+v", got)
	}

	expectError(t, h.do(http.MethodGet, "/v1/devices/"+uuid.NewString(), ""), http.StatusNotFound, "not_found", "")
	expectError(t, h.do(http.MethodGet, "/v1/devices/not-a-uuid", ""), http.StatusBadRequest, "validation_failed", "id")
}

func TestListDevices(t *testing.T) {
	t.Run("filters and next page link", func(t *testing.T) {
		h := newHarness(t, nil)
		d := sampleDevice(domain.StateInUse)
		next := domain.CursorAfter(*d)
		h.svc.ListFunc = func(context.Context, domain.ListFilter) (domain.Page, error) {
			return domain.Page{Items: []domain.Device{*d}, Next: &next}, nil
		}
		after := domain.Cursor{CreatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), ID: uuid.New()}

		rec := h.do(http.MethodGet, "/v1/devices?brand=Google&state=In-Use&limit=1&cursor="+after.Encode(), "")
		expectStatus(t, rec, http.StatusOK)

		f := h.svc.ListCalls()[0].F
		if *f.Brand != "Google" || *f.State != domain.StateInUse || f.Limit != 1 || f.After == nil || f.After.ID != after.ID {
			t.Errorf("filter = %+v", f)
		}

		page := decode[pageJSON](t, rec)
		if len(page.Items) != 1 || page.Items[0].ID != d.ID || page.NextCursor == nil || *page.NextCursor != next.Encode() {
			t.Fatalf("page = %+v", page)
		}
		link := rec.Header().Get("Link")
		if !strings.HasPrefix(link, "</v1/devices?") || !strings.HasSuffix(link, `>; rel="next"`) {
			t.Fatalf("Link = %q", link)
		}
		u, err := url.Parse(strings.TrimSuffix(strings.TrimPrefix(link, "<"), `>; rel="next"`))
		if err != nil {
			t.Fatal(err)
		}
		if q := u.Query(); q.Get("brand") != "Google" || q.Get("state") != "In-Use" || q.Get("limit") != "1" || q.Get("cursor") != next.Encode() {
			t.Errorf("Link query = %v", q)
		}
	})

	t.Run("last page", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.ListFunc = func(context.Context, domain.ListFilter) (domain.Page, error) { return domain.Page{}, nil }
		rec := h.do(http.MethodGet, "/v1/devices", "")
		expectStatus(t, rec, http.StatusOK)
		if body := strings.TrimSpace(rec.Body.String()); body != `{"items":[],"next_cursor":null}` {
			t.Errorf("body = %s", body)
		}
		if rec.Header().Get("Link") != "" {
			t.Error("Link header on the last page")
		}
		if f := h.svc.ListCalls()[0].F; f.Brand != nil || f.State != nil || f.Limit != 0 || f.After != nil {
			t.Errorf("filter = %+v, want zero (service applies defaults)", f)
		}
	})

	t.Run("service failure", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.ListFunc = func(context.Context, domain.ListFilter) (domain.Page, error) {
			return domain.Page{}, errors.New("db down")
		}
		expectError(t, h.do(http.MethodGet, "/v1/devices", ""), http.StatusInternalServerError, "internal_error", "")
	})

	for name, tc := range map[string]struct{ query, code, field string }{
		"limit zero":     {"limit=0", "validation_failed", "limit"},
		"limit too big":  {fmt.Sprintf("limit=%d", domain.MaxPageSize+1), "validation_failed", "limit"},
		"limit not int":  {"limit=ten", "validation_failed", "limit"},
		"invalid state":  {"state=broken", "validation_failed", "state"},
		"invalid cursor": {"cursor=%25%25%25", "invalid_cursor", "cursor"},
		"garbage cursor": {"cursor=bm90LWpzb24", "invalid_cursor", "cursor"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, nil)
			expectError(t, h.do(http.MethodGet, "/v1/devices?"+tc.query, ""), http.StatusBadRequest, tc.code, tc.field)
			if len(h.svc.ListCalls()) != 0 {
				t.Error("service called for invalid query")
			}
		})
	}
}

func TestReplaceDevice(t *testing.T) {
	t.Run("replaced", func(t *testing.T) {
		h := newHarness(t, nil)
		d := sampleDevice(domain.StateInactive)
		h.svc.UpdateFunc = func(context.Context, uuid.UUID, domain.DeviceUpdate) (*domain.Device, error) { return d, nil }

		rec := h.do(http.MethodPut, "/v1/devices/"+d.ID.String(), `{"name":"Pixel 9","brand":"Google","state":"inactive"}`)
		expectStatus(t, rec, http.StatusOK)
		if got := decode[deviceJSON](t, rec); got.State != "inactive" {
			t.Errorf("body = %+v", got)
		}
		c := h.svc.UpdateCalls()[0]
		if c.ID != d.ID || *c.U.Name != "Pixel 9" || *c.U.Brand != "Google" || *c.U.State != domain.StateInactive {
			t.Errorf("update = %+v", c)
		}
	})

	for _, missing := range []string{"name", "brand", "state"} {
		t.Run("requires "+missing, func(t *testing.T) {
			h := newHarness(t, nil)
			fields := map[string]string{"name": `"name":"a"`, "brand": `"brand":"b"`, "state": `"state":"available"`}
			delete(fields, missing)
			var parts []string
			for _, f := range []string{"name", "brand", "state"} {
				if v, ok := fields[f]; ok {
					parts = append(parts, v)
				}
			}
			body := "{" + strings.Join(parts, ",") + "}"
			expectError(t, h.do(http.MethodPut, "/v1/devices/"+uuid.NewString(), body), http.StatusBadRequest, "validation_failed", missing)
			if len(h.svc.UpdateCalls()) != 0 {
				t.Error("service called")
			}
		})
	}

	t.Run("in use", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.UpdateFunc = func(context.Context, uuid.UUID, domain.DeviceUpdate) (*domain.Device, error) {
			cause := fmt.Errorf("%w: name and brand cannot be updated while the device is in use", domain.ErrDeviceInUse)
			return nil, pkgerrors.Wrap(cause, "failed to update device")
		}
		e := expectError(t, h.do(http.MethodPut, "/v1/devices/"+uuid.NewString(), `{"name":"x","brand":"y","state":"in-use"}`),
			http.StatusConflict, "device_in_use", "")
		if e.Message != "device is in use: name and brand cannot be updated while the device is in use" {
			t.Errorf("message = %q", e.Message)
		}
	})

	t.Run("not found and bad id", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.UpdateFunc = func(context.Context, uuid.UUID, domain.DeviceUpdate) (*domain.Device, error) {
			return nil, domain.ErrNotFound
		}
		body := `{"name":"x","brand":"y","state":"in-use"}`
		expectError(t, h.do(http.MethodPut, "/v1/devices/"+uuid.NewString(), body), http.StatusNotFound, "not_found", "")
		expectError(t, h.do(http.MethodPut, "/v1/devices/123", body), http.StatusBadRequest, "validation_failed", "id")
	})
}

func TestPatchDevice(t *testing.T) {
	t.Run("only supplied fields", func(t *testing.T) {
		h := newHarness(t, nil)
		d := sampleDevice(domain.StateInUse)
		h.svc.UpdateFunc = func(context.Context, uuid.UUID, domain.DeviceUpdate) (*domain.Device, error) { return d, nil }

		expectStatus(t, h.do(http.MethodPatch, "/v1/devices/"+d.ID.String(), `{"state":"in-use"}`), http.StatusOK)
		u := h.svc.UpdateCalls()[0].U
		if u.Name != nil || u.Brand != nil || u.State == nil || *u.State != domain.StateInUse {
			t.Errorf("update = %+v", u)
		}

		expectStatus(t, h.do(http.MethodPatch, "/v1/devices/"+d.ID.String(), `{"brand":"Acme"}`), http.StatusOK)
		u = h.svc.UpdateCalls()[1].U
		if u.Name != nil || u.State != nil || *u.Brand != "Acme" {
			t.Errorf("update = %+v", u)
		}
	})

	t.Run("empty patch is rejected by the domain", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.UpdateFunc = func(_ context.Context, _ uuid.UUID, u domain.DeviceUpdate) (*domain.Device, error) {
			if u.IsEmpty() {
				return nil, &domain.ValidationError{Reason: "at least one of name, brand or state must be provided"}
			}
			return nil, errors.New("unexpected")
		}
		expectError(t, h.do(http.MethodPatch, "/v1/devices/"+uuid.NewString(), `{}`), http.StatusBadRequest, "validation_failed", "")
	})

	t.Run("in use", func(t *testing.T) {
		h := newHarness(t, nil)
		h.svc.UpdateFunc = func(context.Context, uuid.UUID, domain.DeviceUpdate) (*domain.Device, error) {
			return nil, domain.ErrDeviceInUse
		}
		e := expectError(t, h.do(http.MethodPatch, "/v1/devices/"+uuid.NewString(), `{"name":"x"}`), http.StatusConflict, "device_in_use", "")
		if e.Message != domain.ErrDeviceInUse.Error() {
			t.Errorf("message = %q", e.Message)
		}
	})

	t.Run("malformed id", func(t *testing.T) {
		h := newHarness(t, nil)
		expectError(t, h.do(http.MethodPatch, "/v1/devices/abc", `{"name":"x"}`), http.StatusBadRequest, "validation_failed", "id")
	})
}

func TestDeleteDevice(t *testing.T) {
	h := newHarness(t, nil)
	inUse, missing := uuid.New(), uuid.New()
	h.svc.DeleteFunc = func(_ context.Context, id uuid.UUID) error {
		switch id {
		case inUse:
			return pkgerrors.Wrap(fmt.Errorf("%w: in-use devices cannot be deleted", domain.ErrDeviceInUse), "failed to delete device")
		case missing:
			return domain.ErrNotFound
		}
		return nil
	}

	rec := h.do(http.MethodDelete, "/v1/devices/"+uuid.NewString(), "")
	expectStatus(t, rec, http.StatusNoContent)
	if rec.Body.Len() != 0 {
		t.Errorf("body = %q, want empty", rec.Body)
	}
	e := expectError(t, h.do(http.MethodDelete, "/v1/devices/"+inUse.String(), ""), http.StatusConflict, "device_in_use", "")
	if e.Message != "device is in use: in-use devices cannot be deleted" {
		t.Errorf("message = %q", e.Message)
	}
	expectError(t, h.do(http.MethodDelete, "/v1/devices/"+missing.String(), ""), http.StatusNotFound, "not_found", "")
	expectError(t, h.do(http.MethodDelete, "/v1/devices/x", ""), http.StatusBadRequest, "validation_failed", "id")
}

func TestClientCancellationIsNotLoggedAsError(t *testing.T) {
	h := newHarness(t, nil)
	h.svc.GetFunc = func(ctx context.Context, _ uuid.UUID) (*domain.Device, error) { return nil, ctx.Err() }

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "/v1/devices/"+uuid.NewString(), nil)
	rec := httptest.NewRecorder()
	h.h.ServeHTTP(rec, req)

	expectError(t, rec, http.StatusInternalServerError, "internal_error", "")
	if strings.Contains(h.logs.String(), `"level":"ERROR"`) {
		t.Errorf("client cancellation logged as error: %s", h.logs)
	}
}

func TestBareValidationSentinel(t *testing.T) {
	h := newHarness(t, nil)
	h.svc.GetFunc = func(context.Context, uuid.UUID) (*domain.Device, error) {
		return nil, pkgerrors.Wrap(domain.ErrValidation, "constraint")
	}
	expectError(t, h.do(http.MethodGet, "/v1/devices/"+uuid.NewString(), ""), http.StatusBadRequest, "validation_failed", "")
}
