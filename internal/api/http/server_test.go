package http_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	api "github.com/rakib/device-service/internal/api/http"
)

func TestHealthz(t *testing.T) {
	srv := api.NewServer(api.ServerDeps{})

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Body.String(); got != `{"status":"ok"}` {
		t.Fatalf("body = %s", got)
	}
}
