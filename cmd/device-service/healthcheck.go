package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"
)

// healthcheckTimeout bounds the container health probe.
const healthcheckTimeout = 3 * time.Second

// healthcheck implements `device-service healthcheck`: it probes the local
// readiness endpoint and returns the process exit code. The runtime image is
// distroless (no shell or curl), so container health checks call the binary.
func healthcheck() int {
	port := os.Getenv("HTTP_PORT")
	if port == "" {
		port = "8080"
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		fmt.Fprintln(os.Stderr, "unhealthy: invalid HTTP_PORT:", port)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), healthcheckTimeout)
	defer cancel()
	if err := probe(ctx, "http://"+net.JoinHostPort("127.0.0.1", port)+"/readyz"); err != nil {
		fmt.Fprintln(os.Stderr, "unhealthy:", err)
		return 1
	}
	return 0
}

// probe GETs url and expects 200. url always targets the loopback interface
// (built by healthcheck from a validated port), hence the gosec exemptions.
func probe(ctx context.Context, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil) //nolint:gosec // G704: loopback only
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // G704: loopback only
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %d", url, resp.StatusCode)
	}
	return nil
}
