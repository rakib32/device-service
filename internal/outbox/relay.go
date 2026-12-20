// Package outbox relays committed state change events from the transactional
// outbox table to the notification backend.
package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/attribute"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
	"github.com/rakib/device-service/internal/telemetry"
)

const tracerScope = "github.com/rakib/device-service/internal/outbox"

// Relay defaults.
const (
	DefaultPollInterval    = 500 * time.Millisecond
	DefaultBatchSize       = 100
	DefaultRetention       = 24 * time.Hour
	DefaultCleanupInterval = time.Minute
	DefaultMaxBackoff      = 30 * time.Second
)

//go:generate moq -pkg mocks -rm -stub -skip-ensure -out ./mocks/store.go . Store:MockStore
//go:generate moq -pkg mocks -rm -stub -skip-ensure -out ./mocks/transactioner.go . Transactioner:MockTransactioner

// Store is the outbox table.
type Store interface {
	// TryLock takes the transaction-scoped relay lock without waiting and
	// reports whether it was acquired.
	TryLock(ctx context.Context) (bool, error)
	// ListUnpublished returns up to limit unpublished events in id order.
	// The relay calls it only while holding the lock, so it needs no row locks.
	ListUnpublished(ctx context.Context, limit int) ([]domain.StateChangedEvent, error)
	MarkPublished(ctx context.Context, ids []int64) error
	DeletePublishedBefore(ctx context.Context, cutoff time.Time) (int64, error)
}

// Transactioner runs fn in a database transaction carried by its context.
type Transactioner interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}

// RelayDeps holds the dependencies and settings of a Relay. Zero settings
// use the defaults above.
type RelayDeps struct {
	Store     Store
	Txr       Transactioner
	Publisher notify.Publisher
	Logger    *slog.Logger

	PollInterval    time.Duration
	BatchSize       int
	Retention       time.Duration
	CleanupInterval time.Duration
	MaxBackoff      time.Duration
	Now             func() time.Time
}

// Relay publishes outbox events at least once, in outbox id order.
//
// Each cycle runs in one transaction: take the advisory relay lock, read a
// batch of unpublished events, publish it, mark it published, commit. The lock makes at most one
// replica publish at a time, which keeps per-device order: a device's events
// are inserted while its row is locked, so their ids follow commit order. If
// publishing or marking fails the transaction rolls back and the batch is
// retried with exponential backoff; subscribers drop the resulting duplicates
// by event id.
type Relay struct {
	store     Store
	txr       Transactioner
	publisher notify.Publisher
	logger    *slog.Logger

	pollInterval    time.Duration
	batchSize       int
	retention       time.Duration
	cleanupInterval time.Duration
	maxBackoff      time.Duration
	now             func() time.Time

	wake chan struct{}
}

// NewRelay creates a Relay. Call Run to start it.
func NewRelay(deps RelayDeps) *Relay {
	r := &Relay{
		store:           deps.Store,
		txr:             deps.Txr,
		publisher:       deps.Publisher,
		logger:          deps.Logger,
		pollInterval:    orDefault(deps.PollInterval, DefaultPollInterval),
		batchSize:       deps.BatchSize,
		retention:       orDefault(deps.Retention, DefaultRetention),
		cleanupInterval: orDefault(deps.CleanupInterval, DefaultCleanupInterval),
		maxBackoff:      orDefault(deps.MaxBackoff, DefaultMaxBackoff),
		now:             deps.Now,
		wake:            make(chan struct{}, 1),
	}
	if r.logger == nil {
		r.logger = slog.Default()
	}
	if r.batchSize <= 0 {
		r.batchSize = DefaultBatchSize
	}
	if r.now == nil {
		r.now = time.Now
	}
	return r
}

// Wake asks the relay to run a cycle now instead of at the next poll. It never
// blocks.
func (r *Relay) Wake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run relays events until ctx is cancelled. A cycle in progress finishes its
// current batch first; Run always returns nil.
func (r *Relay) Run(ctx context.Context) error {
	timer := time.NewTimer(time.Hour)
	timer.Stop()

	var (
		backoff     time.Duration
		nextCleanup = r.now()
	)
	for {
		// A cycle stops at a batch boundary: shield it from cancellation so
		// that a published batch is also marked.
		n, err := r.RelayOnce(context.WithoutCancel(ctx))
		if ctx.Err() != nil {
			return nil
		}

		wait := r.pollInterval
		switch {
		case err != nil:
			backoff = min(max(2*backoff, r.pollInterval), r.maxBackoff)
			wait = backoff
			r.logger.Error("outbox relay cycle failed", "err", err, "retry_in", backoff)
		case n == r.batchSize:
			backoff = 0
			wait = 0 // more is probably pending
		default:
			backoff = 0
		}

		if !r.now().Before(nextCleanup) {
			r.cleanup(ctx)
			nextCleanup = r.now().Add(r.cleanupInterval)
		}

		if wait > 0 && !r.sleep(ctx, timer, wait, err != nil) {
			return nil
		}
	}
}

// sleep waits for d, or less if woken (unless backing off, where wake-ups are
// ignored so they cannot turn into a retry storm). It reports false when ctx
// is cancelled. Go >= 1.23 timers need no draining around Stop/Reset.
func (r *Relay) sleep(ctx context.Context, timer *time.Timer, d time.Duration, backingOff bool) bool {
	timer.Reset(d)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		case <-r.wake:
			if !backingOff {
				return true
			}
		}
	}
}

// RelayOnce runs a single cycle and returns the number of events published.
// It publishes nothing, without error, when another replica holds the lock.
func (r *Relay) RelayOnce(ctx context.Context) (n int, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "OutboxRelay.RelayOnce")
	defer telemetry.EndSpan(span, &err)

	err = r.txr.WithinTx(ctx, func(ctx context.Context) error {
		locked, err := r.store.TryLock(ctx)
		if err != nil {
			return err
		}
		if !locked {
			span.SetAttributes(attribute.Bool("outbox.locked_elsewhere", true))
			return nil
		}

		events, err := r.store.ListUnpublished(ctx, r.batchSize)
		if err != nil || len(events) == 0 {
			return err
		}

		msgs := make([]notify.Message, len(events))
		ids := make([]int64, len(events))
		for i, e := range events {
			if msgs[i], err = notify.NewStateChangedMessage(e); err != nil {
				return err
			}
			ids[i] = e.ID
		}
		if err := r.publisher.Publish(ctx, msgs...); err != nil {
			return err
		}
		if err := r.store.MarkPublished(ctx, ids); err != nil {
			return err
		}
		n = len(events)
		return nil
	})
	if err != nil {
		return 0, errors.Wrap(err, "failed to relay outbox events")
	}
	span.SetAttributes(attribute.Int("outbox.published", n))
	return n, nil
}

func (r *Relay) cleanup(ctx context.Context) {
	deleted, err := r.store.DeletePublishedBefore(ctx, r.now().Add(-r.retention))
	if err != nil {
		r.logger.Warn("outbox cleanup failed", "err", err)
		return
	}
	if deleted > 0 {
		r.logger.Debug("outbox cleanup", "deleted", deleted)
	}
}

func orDefault(d, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}
