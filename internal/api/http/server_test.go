package http_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	api "github.com/rakib/device-service/internal/api/http"
	"github.com/rakib/device-service/internal/api/http/mocks"
	"github.com/rakib/device-service/internal/domain"
)

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Field   string `json:"field"`
}

type harness struct {
	t    *testing.T
	svc  *mocks.MockDevicesService
	h    http.Handler
	logs *bytes.Buffer
}

func newHarness(t *testing.T, checks map[string]api.Checker) *harness {
	t.Helper()
	logs := &bytes.Buffer{}
	svc := &mocks.MockDevicesService{}
	srv := api.NewServer(api.ServerDeps{
		Logger:          slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Devices:         svc,
		ReadinessChecks: checks,
	})
	return &harness{t: t, svc: svc, h: srv.Handler(), logs: logs}
}

func (h *harness) do(method, target, body string, headers ...string) *httptest.ResponseRecorder {
	h.t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rd)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.h.ServeHTTP(rec, req)
	return rec
}

func expectStatus(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, want, rec.Body)
	}
}

func expectError(t *testing.T, rec *httptest.ResponseRecorder, status int, code, field string) errorBody {
	t.Helper()
	expectStatus(t, rec, status)
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var body struct {
		Error errorBody `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body, err)
	}
	if body.Error.Code != code || body.Error.Field != field {
		t.Fatalf("error = %+v, want code %q field %q", body.Error, code, field)
	}
	if body.Error.Message == "" {
		t.Error("empty error message")
	}
	return body.Error
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %q: %v", rec.Body, err)
	}
	return v
}

type checkFunc func(ctx context.Context) error

func (f checkFunc) Ping(ctx context.Context) error { return f(ctx) }

func TestHealthz(t *testing.T) {
	h := newHarness(t, nil)
	rec := h.do(http.MethodGet, "/healthz", "")
	expectStatus(t, rec, http.StatusOK)
	if got := decode[map[string]any](t, rec); got["status"] != "ok" {
		t.Fatalf("body = %v", got)
	}
}

func TestReadyz(t *testing.T) {
	ok := checkFunc(func(context.Context) error { return nil })
	down := checkFunc(func(context.Context) error { return errors.New("connection refused") })

	t.Run("all dependencies up", func(t *testing.T) {
		rec := newHarness(t, map[string]api.Checker{"postgres": ok, "notify": ok}).do(http.MethodGet, "/readyz", "")
		expectStatus(t, rec, http.StatusOK)
		got := decode[struct {
			Status string            `json:"status"`
			Checks map[string]string `json:"checks"`
		}](t, rec)
		if got.Status != "ok" || got.Checks["postgres"] != "ok" || got.Checks["notify"] != "ok" {
			t.Fatalf("body = %+v", got)
		}
	})

	t.Run("a dependency down", func(t *testing.T) {
		h := newHarness(t, map[string]api.Checker{"postgres": ok, "notify": down})
		rec := h.do(http.MethodGet, "/readyz", "")
		expectStatus(t, rec, http.StatusServiceUnavailable)
		got := decode[struct {
			Status string            `json:"status"`
			Checks map[string]string `json:"checks"`
		}](t, rec)
		if got.Status != "unavailable" || got.Checks["postgres"] != "ok" || got.Checks["notify"] != "unavailable" {
			t.Fatalf("body = %+v", got)
		}
		if strings.Contains(rec.Body.String(), "refused") {
			t.Error("readiness leaks error details")
		}
		if !strings.Contains(h.logs.String(), "connection refused") {
			t.Error("failed check not logged")
		}
	})

	t.Run("checks are bounded by a deadline", func(t *testing.T) {
		var hasDeadline bool
		check := checkFunc(func(ctx context.Context) error {
			_, hasDeadline = ctx.Deadline()
			return nil
		})
		expectStatus(t, newHarness(t, map[string]api.Checker{"x": check}).do(http.MethodGet, "/readyz", ""), http.StatusOK)
		if !hasDeadline {
			t.Error("readiness check without deadline")
		}
	})
}

func TestSwagger(t *testing.T) {
	h := newHarness(t, nil)
	rec := h.do(http.MethodGet, "/swagger/doc.json", "")
	expectStatus(t, rec, http.StatusOK)
	doc := decode[struct {
		Info  struct{ Title string } `json:"info"`
		Paths map[string]any         `json:"paths"`
	}](t, rec)
	if doc.Info.Title != "Device Service API" {
		t.Errorf("title = %q", doc.Info.Title)
	}
	for _, p := range []string{"/v1/devices", "/v1/devices/{id}", "/healthz", "/readyz"} {
		if _, ok := doc.Paths[p]; !ok {
			t.Errorf("spec misses path %s", p)
		}
	}
	expectStatus(t, h.do(http.MethodGet, "/swagger/index.html", ""), http.StatusOK)
}

func TestRouting(t *testing.T) {
	h := newHarness(t, nil)
	expectStatus(t, h.do(http.MethodPost, "/healthz", ""), http.StatusMethodNotAllowed)
	expectStatus(t, h.do(http.MethodGet, "/nope", ""), http.StatusNotFound)
}

func TestRequestID(t *testing.T) {
	h := newHarness(t, nil)

	rec := h.do(http.MethodGet, "/healthz", "")
	if _, err := uuid.Parse(rec.Header().Get(api.RequestIDHeader)); err != nil {
		t.Errorf("generated request id %q is not a UUID", rec.Header().Get(api.RequestIDHeader))
	}

	rec = h.do(http.MethodGet, "/healthz", "", api.RequestIDHeader, "abc-123")
	if got := rec.Header().Get(api.RequestIDHeader); got != "abc-123" {
		t.Errorf("request id = %q, want the caller's", got)
	}

	for _, bad := range []string{"has space", strings.Repeat("x", 129), "tab\tchar"} {
		rec = h.do(http.MethodGet, "/healthz", "", api.RequestIDHeader, bad)
		if got := rec.Header().Get(api.RequestIDHeader); got == bad {
			t.Errorf("unsafe request id %q echoed", bad)
		}
	}
}

func TestAccessLog(t *testing.T) {
	h := newHarness(t, nil)
	h.svc.GetFunc = func(context.Context, uuid.UUID) (*domain.Device, error) { return nil, domain.ErrNotFound }
	h.do(http.MethodGet, "/v1/devices/"+uuid.NewString(), "", api.RequestIDHeader, "req-1")

	var line map[string]any
	for l := range strings.SplitSeq(strings.TrimSpace(h.logs.String()), "\n") {
		if strings.Contains(l, `"http request"`) {
			_ = json.Unmarshal([]byte(l), &line)
		}
	}
	if line["status"] != float64(404) || line["request_id"] != "req-1" || line["method"] != "GET" || line["level"] != "INFO" {
		t.Fatalf("access log = %v", line)
	}
}

func TestPanicRecovery(t *testing.T) {
	h := newHarness(t, nil)
	h.svc.GetFunc = func(context.Context, uuid.UUID) (*domain.Device, error) { panic("kaboom") }
	expectError(t, h.do(http.MethodGet, "/v1/devices/"+uuid.NewString(), ""), http.StatusInternalServerError, "internal_error", "")
	if !strings.Contains(h.logs.String(), "kaboom") {
		t.Error("panic not logged")
	}

	h.svc.GetFunc = func(context.Context, uuid.UUID) (*domain.Device, error) { panic(http.ErrAbortHandler) }
	defer func() {
		if p := recover(); p != http.ErrAbortHandler { //nolint:errorlint // panic value
			t.Fatalf("recovered %v, want http.ErrAbortHandler re-raised", p)
		}
	}()
	h.do(http.MethodGet, "/v1/devices/"+uuid.NewString(), "")
}

func TestTracingNamesSpansByRoute(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	h := newHarness(t, nil)
	h.svc.GetFunc = func(context.Context, uuid.UUID) (*domain.Device, error) { return nil, domain.ErrNotFound }
	h.do(http.MethodGet, "/v1/devices/"+uuid.NewString(), "")
	h.do(http.MethodGet, "/healthz", "") // probes are not traced

	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	if spans[0].Name() != "GET /v1/devices/{id}" {
		t.Errorf("span name = %q", spans[0].Name())
	}
	var route string
	for _, a := range spans[0].Attributes() {
		if a.Key == "http.route" {
			route = a.Value.AsString()
		}
	}
	if route != "/v1/devices/{id}" {
		t.Errorf("http.route = %q", route)
	}
}
