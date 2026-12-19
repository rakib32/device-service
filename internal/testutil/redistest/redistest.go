//go:build integration

// Package redistest starts a disposable Redis container for integration tests.
package redistest

import (
	"context"
	"net"

	"github.com/pkg/errors"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Image is the Redis image used by integration tests (matches compose).
const Image = "redis:7-alpine"

// Redis is a running Redis server.
type Redis struct {
	Addr      string
	container testcontainers.Container
}

// Start runs a Redis container and waits until it accepts connections.
func Start(ctx context.Context) (*Redis, error) {
	c, err := testcontainers.Run(ctx, Image,
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithCmd("redis-server", "--save", "", "--appendonly", "no"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp")),
	)
	if err != nil {
		return nil, errors.Wrap(err, "failed to start redis container")
	}
	host, err := c.Host(ctx)
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, errors.Wrap(err, "failed to get redis host")
	}
	port, err := c.MappedPort(ctx, "6379/tcp")
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, errors.Wrap(err, "failed to get redis port")
	}
	return &Redis{Addr: net.JoinHostPort(host, port.Port()), container: c}, nil
}

// Stop terminates the container.
func (r *Redis) Stop() {
	_ = testcontainers.TerminateContainer(r.container)
}
