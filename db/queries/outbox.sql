-- name: InsertOutboxEvent :one
INSERT INTO device_state_outbox (device_id, previous_state, new_state)
VALUES (@device_id, @previous_state, @new_state)
RETURNING id, device_id, previous_state, new_state, occurred_at, published_at;

-- name: TryOutboxRelayLock :one
-- Transaction-scoped: released automatically on commit/rollback.
SELECT pg_try_advisory_xact_lock(@lock_key::bigint) AS acquired;

-- name: ClaimUnpublishedOutboxEvents :many
SELECT id, device_id, previous_state, new_state, occurred_at, published_at
FROM device_state_outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT @batch_size
FOR UPDATE SKIP LOCKED;

-- name: MarkOutboxEventsPublished :execrows
UPDATE device_state_outbox
SET published_at = now()
WHERE id = ANY(@ids::bigint[]);

-- name: DeletePublishedOutboxEventsBefore :execrows
DELETE FROM device_state_outbox
WHERE published_at IS NOT NULL
  AND published_at < @before::timestamptz;
