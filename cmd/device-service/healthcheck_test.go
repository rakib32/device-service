package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestHealthcheck(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(u.Host)
	t.Setenv("HTTP_PORT", port)

	if code := healthcheck(); code != 0 {
		t.Fatalf("healthy server: exit code %d, want 0", code)
	}
	status = http.StatusServiceUnavailable
	if code := healthcheck(); code != 1 {
		t.Fatalf("unready server: exit code %d, want 1", code)
	}
	srv.Close()
	if code := healthcheck(); code != 1 {
		t.Fatalf("server down: exit code %d, want 1", code)
	}
	t.Setenv("HTTP_PORT", "not-a-port")
	if code := healthcheck(); code != 1 {
		t.Fatalf("invalid port: exit code %d, want 1", code)
	}
	if err := probe(context.Background(), "::bad url::"); err == nil {
		t.Fatal("expected error for a malformed URL")
	}
}
