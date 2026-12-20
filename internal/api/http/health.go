package http

import (
	"context"
	"net/http"
	"sort"
	"sync"
	"time"
)

// readinessTimeout bounds all readiness checks together.
const readinessTimeout = 2 * time.Second

// healthResponse is the body of the probe endpoints.
type healthResponse struct {
	Status string `json:"status" enums:"ok,unavailable" example:"ok"`
	// Per-dependency status (readiness only).
	Checks map[string]string `json:"checks,omitempty"`
}

// healthz godoc
//
//	@Summary		Liveness probe
//	@Description	Reports that the process is up and serving HTTP.
//	@Tags			health
//	@Produce		json
//	@Success		200	{object}	healthResponse
//	@Router			/healthz [get]
func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok"})
}

// readyz godoc
//
//	@Summary		Readiness probe
//	@Description	Checks that the database and the notification backend are reachable.
//	@Tags			health
//	@Produce		json
//	@Success		200	{object}	healthResponse
//	@Failure		503	{object}	healthResponse
//	@Router			/readyz [get]
func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
	defer cancel()

	names := make([]string, 0, len(s.checks))
	for name := range s.checks {
		names = append(names, name)
	}
	sort.Strings(names)

	results := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Go(func() { results[i] = s.checks[name].Ping(ctx) })
	}
	wg.Wait()

	resp := healthResponse{Status: "ok", Checks: make(map[string]string, len(names))}
	status := http.StatusOK
	for i, name := range names {
		if err := results[i]; err != nil {
			s.logger.WarnContext(r.Context(), "readiness check failed", "check", name, "err", err)
			resp.Checks[name] = "unavailable"
			resp.Status = "unavailable"
			status = http.StatusServiceUnavailable
			continue
		}
		resp.Checks[name] = "ok"
	}
	writeJSON(w, status, resp)
}
