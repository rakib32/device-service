// Package config loads the service configuration from environment variables.
package config

import (
	"time"

	env "github.com/Netflix/go-env"
	"github.com/pkg/errors"
)

// Config contains all configuration for the application.
type Config struct {
	ServiceName     string        `env:"SERVICE_NAME,default=device-service"`
	LogLevel        string        `env:"LOG_LEVEL,default=info"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT,default=15s"`

	HTTP     HTTPConfig
	Database DatabaseConfig
	Redis    RedisConfig
	Outbox   OutboxConfig
	SSE      SSEConfig
}

// HTTPConfig configures the HTTP server.
type HTTPConfig struct {
	Port              int           `env:"HTTP_PORT,default=8080"`
	ReadHeaderTimeout time.Duration `env:"HTTP_READ_HEADER_TIMEOUT,default=5s"`
	ReadTimeout       time.Duration `env:"HTTP_READ_TIMEOUT,default=15s"`
	// WriteTimeout bounds regular responses. Long-lived SSE streams extend
	// their own deadline per write via http.ResponseController.
	WriteTimeout time.Duration `env:"HTTP_WRITE_TIMEOUT,default=30s"`
	IdleTimeout  time.Duration `env:"HTTP_IDLE_TIMEOUT,default=120s"`
}

// DatabaseConfig configures PostgreSQL.
type DatabaseConfig struct {
	URL            string `env:"DATABASE_URL,required=true"`
	MaxConns       int32  `env:"DB_MAX_CONNS,default=10"`
	MigrateOnStart bool   `env:"MIGRATE_ON_START,default=true"`
}

// RedisConfig configures the Redis pub/sub backend.
type RedisConfig struct {
	Addr     string `env:"REDIS_ADDR,required=true"`
	Password string `env:"REDIS_PASSWORD"`
	DB       int    `env:"REDIS_DB,default=0"`
	TLS      bool   `env:"REDIS_TLS,default=false"`
}

// OutboxConfig configures the transactional outbox relay.
type OutboxConfig struct {
	PollInterval time.Duration `env:"OUTBOX_POLL_INTERVAL,default=500ms"`
	BatchSize    int           `env:"OUTBOX_BATCH_SIZE,default=100"`
	Retention    time.Duration `env:"OUTBOX_RETENTION,default=24h"`
}

// SSEConfig configures server-sent event streams.
type SSEConfig struct {
	HeartbeatInterval time.Duration `env:"SSE_HEARTBEAT_INTERVAL,default=15s"`
	ClientBuffer      int           `env:"SSE_CLIENT_BUFFER,default=16"`
}

// LoadConfig loads and validates configuration from the environment.
func LoadConfig() (*Config, error) {
	var cfg Config
	if _, err := env.UnmarshalFromEnviron(&cfg); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal config from environment")
	}
	if err := cfg.Validate(); err != nil {
		return nil, errors.Wrap(err, "invalid config")
	}
	return &cfg, nil
}

// Validate checks that configuration values are within sane bounds.
func (c *Config) Validate() error {
	switch {
	case c.Database.URL == "":
		return errors.New("DATABASE_URL must not be empty")
	case c.Redis.Addr == "":
		return errors.New("REDIS_ADDR must not be empty")
	case c.HTTP.Port < 1 || c.HTTP.Port > 65535:
		return errors.Errorf("HTTP_PORT must be in [1, 65535], got %d", c.HTTP.Port)
	case c.Database.MaxConns < 1:
		return errors.Errorf("DB_MAX_CONNS must be >= 1, got %d", c.Database.MaxConns)
	case c.Redis.DB < 0:
		return errors.Errorf("REDIS_DB must be >= 0, got %d", c.Redis.DB)
	case c.Outbox.PollInterval <= 0:
		return errors.New("OUTBOX_POLL_INTERVAL must be > 0")
	case c.Outbox.BatchSize < 1:
		return errors.Errorf("OUTBOX_BATCH_SIZE must be >= 1, got %d", c.Outbox.BatchSize)
	case c.Outbox.Retention <= 0:
		return errors.New("OUTBOX_RETENTION must be > 0")
	case c.SSE.HeartbeatInterval <= 0:
		return errors.New("SSE_HEARTBEAT_INTERVAL must be > 0")
	case c.SSE.ClientBuffer < 1:
		return errors.Errorf("SSE_CLIENT_BUFFER must be >= 1, got %d", c.SSE.ClientBuffer)
	case c.ShutdownTimeout <= 0:
		return errors.New("SHUTDOWN_TIMEOUT must be > 0")
	}
	return nil
}
