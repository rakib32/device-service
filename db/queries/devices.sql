-- name: CreateDevice :one
INSERT INTO devices (id, name, brand, state)
VALUES (@id, @name, @brand, @state)
RETURNING id, name, brand, state, created_at, updated_at;

-- name: GetDevice :one
SELECT id, name, brand, state, created_at, updated_at
FROM devices
WHERE id = @id;

-- name: GetDeviceForUpdate :one
-- Row lock for read-check-write use cases; must run inside a transaction.
SELECT id, name, brand, state, created_at, updated_at
FROM devices
WHERE id = @id
FOR UPDATE;

-- name: UpdateDevice :one
-- created_at is intentionally not settable; updated_at is maintained by trigger.
UPDATE devices
SET name = @name, brand = @brand, state = @state
WHERE id = @id
RETURNING id, name, brand, state, created_at, updated_at;

-- name: DeleteDevice :execrows
DELETE FROM devices
WHERE id = @id;

-- Keyset pagination. One query per filter shape so each uses its own
-- composite index. The first page passes a sentinel cursor that sorts after
-- every row, so there is no "IS NULL OR" branch to spoil the plan.

-- name: ListDevices :many
SELECT id, name, brand, state, created_at, updated_at
FROM devices
WHERE (created_at, id) < (@cursor_created_at::timestamptz, @cursor_id::uuid)
ORDER BY created_at DESC, id DESC
LIMIT @row_limit;

-- name: ListDevicesByBrand :many
SELECT id, name, brand, state, created_at, updated_at
FROM devices
WHERE lower(brand) = lower(@brand::text)
  AND (created_at, id) < (@cursor_created_at::timestamptz, @cursor_id::uuid)
ORDER BY created_at DESC, id DESC
LIMIT @row_limit;

-- name: ListDevicesByState :many
SELECT id, name, brand, state, created_at, updated_at
FROM devices
WHERE state = @state
  AND (created_at, id) < (@cursor_created_at::timestamptz, @cursor_id::uuid)
ORDER BY created_at DESC, id DESC
LIMIT @row_limit;

-- name: ListDevicesByBrandAndState :many
SELECT id, name, brand, state, created_at, updated_at
FROM devices
WHERE lower(brand) = lower(@brand::text)
  AND state = @state
  AND (created_at, id) < (@cursor_created_at::timestamptz, @cursor_id::uuid)
ORDER BY created_at DESC, id DESC
LIMIT @row_limit;
