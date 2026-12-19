package config_test

import (
	"os"
	"testing"
	"time"

	"github.com/rakib/device-service/internal/config"
)

func setRequired(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://u:p@localhost:5432/db?sslmode=disable")
	t.Setenv("REDIS_ADDR", "localhost:6379")
}

func TestLoadConfig_Defaults(t *testing.T) {
	setRequired(t)

	cfg, err := config.LoadConfig()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.HTTP.Port != 8080 {
		t.Errorf("HTTP.Port = %d, want 8080", cfg.HTTP.Port)
	}
	if cfg.Outbox.PollInterval != 500*time.Millisecond {
		t.Errorf("Outbox.PollInterval = %s, want 500ms", cfg.Outbox.PollInterval)
	}
	if cfg.Outbox.Retention != 24*time.Hour {
		t.Errorf("Outbox.Retention = %s, want 24h", cfg.Outbox.Retention)
	}
	if !cfg.Database.MigrateOnStart {
		t.Error("Database.MigrateOnStart = false, want true")
	}
	if cfg.SSE.ClientBuffer != 16 {
		t.Errorf("SSE.ClientBuffer = %d, want 16", cfg.SSE.ClientBuffer)
	}
}

func TestLoadConfig_Overrides(t *testing.T) {
	setRequired(t)
	t.Setenv("HTTP_PORT", "9090")
	t.Setenv("OUTBOX_POLL_INTERVAL", "2s")
	t.Setenv("REDIS_TLS", "true")

	cfg, err := config.LoadConfig()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HTTP.Port != 9090 {
		t.Errorf("HTTP.Port = %d, want 9090", cfg.HTTP.Port)
	}
	if cfg.Outbox.PollInterval != 2*time.Second {
		t.Errorf("Outbox.PollInterval = %s, want 2s", cfg.Outbox.PollInterval)
	}
	if !cfg.Redis.TLS {
		t.Error("Redis.TLS = false, want true")
	}
}

func TestLoadConfig_MissingRequired(t *testing.T) {
	for _, key := range []string{"DATABASE_URL", "REDIS_ADDR"} {
		t.Run(key+" unset", func(t *testing.T) {
			setRequired(t)
			t.Setenv(key, "") // registers restore of the original value
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
			if _, err := config.LoadConfig(); err == nil {
				t.Fatalf("expected error for unset %s", key)
			}
		})
		t.Run(key+" empty", func(t *testing.T) {
			setRequired(t)
			t.Setenv(key, "")
			if _, err := config.LoadConfig(); err == nil {
				t.Fatalf("expected error for empty %s", key)
			}
		})
	}
}

func TestLoadConfig_Invalid(t *testing.T) {
	tests := []struct {
		name, key, value string
	}{
		{"port too high", "HTTP_PORT", "70000"},
		{"zero batch", "OUTBOX_BATCH_SIZE", "0"},
		{"zero buffer", "SSE_CLIENT_BUFFER", "0"},
		{"negative poll", "OUTBOX_POLL_INTERVAL", "-1s"},
		{"bad duration", "SHUTDOWN_TIMEOUT", "soon"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			setRequired(t)
			t.Setenv(tc.key, tc.value)
			if _, err := config.LoadConfig(); err == nil {
				t.Fatalf("expected error for %s=%s", tc.key, tc.value)
			}
		})
	}
}
