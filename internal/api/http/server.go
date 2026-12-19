// Package http exposes the device REST API over HTTP.
package http

import (
	"log/slog"
	"net/http"
)

// ServerDeps holds the dependencies of the HTTP API.
type ServerDeps struct {
	Logger *slog.Logger
}

// Server exposes the HTTP API.
type Server struct {
	logger *slog.Logger
}

// NewServer creates a new HTTP API server.
func NewServer(deps ServerDeps) *Server {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{logger: logger}
}

// Handler builds the HTTP routes (Go 1.22+ method + path patterns).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.healthz)
	return mux
}

// healthz is the liveness probe: the process is up and serving HTTP.
func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}
