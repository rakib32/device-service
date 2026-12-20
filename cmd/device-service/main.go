// Command device-service runs the device management REST API.
//
//	@title						Device Service API
//	@version					1.0
//	@description				Manage devices and subscribe to their state changes.
//	@description				Errors use the body {"error": {"code", "message", "field"}}.
//	@BasePath					/
//	@schemes					http https
//	@tag.name					devices
//	@tag.description			Device management
//	@tag.name					health
//	@tag.description			Liveness and readiness probes
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	nethttp "net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"golang.org/x/sync/errgroup"

	api "github.com/rakib/device-service/internal/api/http"
	"github.com/rakib/device-service/internal/config"
	"github.com/rakib/device-service/internal/db"
	"github.com/rakib/device-service/internal/notify"
	notifyredis "github.com/rakib/device-service/internal/notify/redis"
	"github.com/rakib/device-service/internal/outbox"
	"github.com/rakib/device-service/internal/repository"
	"github.com/rakib/device-service/internal/service"
	"github.com/rakib/device-service/internal/telemetry"
)

// version is injected at build time via -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	if err := run(); err != nil {
		slog.Error("application error", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.LoadConfig()
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	logger := telemetry.NewLogger(os.Stdout, cfg.LogLevel).With("service", cfg.ServiceName, "version", version)
	slog.SetDefault(logger)

	shutdownTelemetry, err := telemetry.Setup(ctx, cfg.ServiceName, version)
	if err != nil {
		return fmt.Errorf("failed to set up telemetry: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := shutdownTelemetry(shutdownCtx); err != nil {
			logger.Error("failed to shut down telemetry", "err", err)
		}
	}()

	if cfg.Database.MigrateOnStart {
		if err := db.Migrate(cfg.Database.URL); err != nil {
			return fmt.Errorf("failed to run migrations: %w", err)
		}
		logger.Info("database migrations applied")
	}

	database, err := db.New(ctx, cfg.Database.URL, db.Options{MaxConns: cfg.Database.MaxConns})
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer database.Close()

	backend, err := newNotifyBackend(ctx, cfg)
	if err != nil {
		return fmt.Errorf("failed to connect to notification backend: %w", err)
	}
	defer func() {
		if err := backend.Close(); err != nil {
			logger.Error("failed to close notification backend", "err", err)
		}
	}()

	hub := notify.NewHub(notify.HubDeps{
		Subscriber:   backend,
		Logger:       logger,
		ClientBuffer: cfg.SSE.ClientBuffer,
	})

	// The relay publishes committed outbox events; the devices service wakes
	// it after each committed state change.
	outboxRepo := repository.NewOutbox(database)
	relay := outbox.NewRelay(outbox.RelayDeps{
		Store:        outboxRepo,
		Txr:          database,
		Publisher:    backend,
		Logger:       logger,
		PollInterval: cfg.Outbox.PollInterval,
		BatchSize:    cfg.Outbox.BatchSize,
		Retention:    cfg.Outbox.Retention,
	})
	devicesSvc := service.NewDevices(service.DevicesDeps{
		DevicesRepo: repository.NewDevices(database),
		Outbox:      outboxRepo,
		Txr:         database,
		Dispatcher:  relay,
	})

	apiServer := api.NewServer(api.ServerDeps{
		Logger:  logger,
		Devices: devicesSvc,
		Events:  hub,
		ReadinessChecks: map[string]api.Checker{
			"postgres": database,
			"notify":   backend,
		},
		SSEHeartbeat:    cfg.SSE.HeartbeatInterval,
		SSEWriteTimeout: cfg.HTTP.WriteTimeout,
	})

	httpServer := &nethttp.Server{
		Addr:              net.JoinHostPort("", strconv.Itoa(cfg.HTTP.Port)),
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
		// No BaseContext: request contexts must not inherit the signal context,
		// or SIGTERM would cancel in-flight requests instead of letting
		// Shutdown drain them (and SSE streams end via hub.Close instead).
	}

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return relay.Run(gctx) })
	g.Go(func() error {
		if err := hub.Run(gctx); err != nil {
			return fmt.Errorf("notification hub failed: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		logger.Info("http server starting", "addr", httpServer.Addr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, nethttp.ErrServerClosed) {
			return fmt.Errorf("http server failed: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		<-gctx.Done()
		// End notification streams first so long-lived connections do not
		// hold up the HTTP drain.
		hub.Close()
		logger.Info("shutting down http server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("http server shutdown failed: %w", err)
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		return err
	}
	logger.Info("service stopped")
	return nil
}

// notifyBackend is the pub/sub backend used for state change notifications.
type notifyBackend interface {
	notify.Publisher
	notify.Subscriber
	Ping(ctx context.Context) error
	Close() error
}

// newNotifyBackend builds the notification backend. To move off Redis, add an
// adapter that passes notify/notifytest and construct it here.
func newNotifyBackend(ctx context.Context, cfg *config.Config) (notifyBackend, error) {
	return notifyredis.New(ctx, notifyredis.Options{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
		TLS:      cfg.Redis.TLS,
	})
}
