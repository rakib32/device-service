-- Device lifecycle states.
CREATE TYPE device_state AS ENUM ('available', 'in-use', 'inactive');

CREATE TABLE devices (
    id         UUID         PRIMARY KEY,
    name       TEXT         NOT NULL CHECK (char_length(name) BETWEEN 1 AND 255),
    brand      TEXT         NOT NULL CHECK (char_length(brand) BETWEEN 1 AND 255),
    state      device_state NOT NULL DEFAULT 'available',
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- Keyset pagination: every list query orders by (created_at DESC, id DESC)
-- and seeks with a row comparison, so each filter shape has a matching index.
CREATE INDEX devices_created_at_id_idx       ON devices (created_at DESC, id DESC);
CREATE INDEX devices_brand_created_at_id_idx ON devices (lower(brand), created_at DESC, id DESC);
CREATE INDEX devices_state_created_at_id_idx ON devices (state, created_at DESC, id DESC);

-- Defence in depth: creation time can never change, whatever the caller does.
-- Also keeps updated_at current on every update.
CREATE FUNCTION devices_before_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'created_at is immutable'
            USING ERRCODE = 'check_violation', COLUMN = 'created_at';
    END IF;
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

CREATE TRIGGER devices_before_update
    BEFORE UPDATE ON devices
    FOR EACH ROW EXECUTE FUNCTION devices_before_update();

-- Transactional outbox of committed state changes. Rows are written in the
-- same transaction as the device update and published by the relay.
-- No foreign key: events stay valid after the device is deleted.
CREATE TABLE device_state_outbox (
    id             BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id      UUID         NOT NULL,
    previous_state device_state NOT NULL,
    new_state      device_state NOT NULL,
    occurred_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ
);

-- Relay claim: oldest unpublished first.
CREATE INDEX device_state_outbox_unpublished_idx
    ON device_state_outbox (id) WHERE published_at IS NULL;

-- Retention cleanup of published rows.
CREATE INDEX device_state_outbox_published_at_idx
    ON device_state_outbox (published_at) WHERE published_at IS NOT NULL;
