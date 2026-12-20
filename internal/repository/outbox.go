package repository

import (
	"context"
	"time"

	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/attribute"

	"github.com/rakib/device-service/internal/db"
	"github.com/rakib/device-service/internal/db/sqlc"
	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/telemetry"
)

// OutboxRelayLockKey is the Postgres advisory lock key that serializes outbox
// relays across replicas ("devices" in ASCII), preserving per-device order.
const OutboxRelayLockKey int64 = 0x64657669636573

// Outbox handles the device state-change transactional outbox.
type Outbox struct {
	db *db.DB
}

// NewOutbox creates a new outbox repository.
func NewOutbox(database *db.DB) *Outbox {
	return &Outbox{db: database}
}

// Insert records evt. It must run in the same transaction as the device
// update that produced it, so the event exists if and only if the change
// commits. The returned event carries the assigned ID and OccurredAt.
func (r *Outbox) Insert(ctx context.Context, evt domain.StateChangedEvent) (out domain.StateChangedEvent, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "OutboxRepository.Insert",
		dbSystem, attribute.String("device.id", evt.DeviceID.String()))
	defer telemetry.EndSpan(span, &err)

	if !db.InTx(ctx) {
		return domain.StateChangedEvent{}, errors.Wrap(errNotInTx, "failed to insert outbox event")
	}
	row, err := r.db.Queries(ctx).InsertOutboxEvent(ctx, sqlc.InsertOutboxEventParams{
		DeviceID:      evt.DeviceID,
		PreviousState: sqlc.DeviceState(evt.PreviousState),
		NewState:      sqlc.DeviceState(evt.NewState),
	})
	if err != nil {
		return domain.StateChangedEvent{}, mapError(err, "failed to insert outbox event")
	}
	return toDomainEvent(row), nil
}

// TryLock attempts to take the transaction-scoped relay lock. It returns
// false if another relay holds it. Must be called within db.WithinTx.
func (r *Outbox) TryLock(ctx context.Context) (acquired bool, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "OutboxRepository.TryLock", dbSystem)
	defer telemetry.EndSpan(span, &err)

	if !db.InTx(ctx) {
		return false, errors.Wrap(errNotInTx, "failed to take outbox relay lock")
	}
	acquired, err = r.db.Queries(ctx).TryOutboxRelayLock(ctx, OutboxRelayLockKey)
	if err != nil {
		return false, mapError(err, "failed to take outbox relay lock")
	}
	return acquired, nil
}

// ListUnpublished returns up to limit unpublished events, oldest first. It
// takes no row locks: callers must hold the relay lock (TryLock) in the same
// transaction, which is why it must be called within db.WithinTx.
func (r *Outbox) ListUnpublished(ctx context.Context, limit int) (events []domain.StateChangedEvent, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "OutboxRepository.ListUnpublished",
		dbSystem, attribute.Int("limit", limit))
	defer telemetry.EndSpan(span, &err)

	if !db.InTx(ctx) {
		return nil, errors.Wrap(errNotInTx, "failed to list unpublished outbox events")
	}
	rows, err := r.db.Queries(ctx).ListUnpublishedOutboxEvents(ctx, toInt32(limit))
	if err != nil {
		return nil, mapError(err, "failed to list unpublished outbox events")
	}
	events = make([]domain.StateChangedEvent, 0, len(rows))
	for _, row := range rows {
		events = append(events, toDomainEvent(row))
	}
	span.SetAttributes(attribute.Int("listed", len(events)))
	return events, nil
}

// MarkPublished flags events as published.
func (r *Outbox) MarkPublished(ctx context.Context, ids []int64) (err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "OutboxRepository.MarkPublished",
		dbSystem, attribute.Int("count", len(ids)))
	defer telemetry.EndSpan(span, &err)

	if len(ids) == 0 {
		return nil
	}
	if _, err = r.db.Queries(ctx).MarkOutboxEventsPublished(ctx, ids); err != nil {
		return mapError(err, "failed to mark outbox events published")
	}
	return nil
}

// DeletePublishedBefore removes events published before cutoff and returns
// how many were deleted.
func (r *Outbox) DeletePublishedBefore(ctx context.Context, cutoff time.Time) (deleted int64, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "OutboxRepository.DeletePublishedBefore", dbSystem)
	defer telemetry.EndSpan(span, &err)

	deleted, err = r.db.Queries(ctx).DeletePublishedOutboxEventsBefore(ctx, cutoff)
	if err != nil {
		return 0, mapError(err, "failed to delete published outbox events")
	}
	span.SetAttributes(attribute.Int64("deleted", deleted))
	return deleted, nil
}

func toDomainEvent(row sqlc.DeviceStateOutbox) domain.StateChangedEvent {
	return domain.StateChangedEvent{
		ID:            row.ID,
		DeviceID:      row.DeviceID,
		PreviousState: domain.State(row.PreviousState),
		NewState:      domain.State(row.NewState),
		OccurredAt:    row.OccurredAt,
	}
}
