BEGIN;

CREATE SCHEMA IF NOT EXISTS whales;

CREATE TABLE IF NOT EXISTS whales.observations (
    id text PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL,
    body jsonb NOT NULL CHECK (jsonb_typeof(body) = 'object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS observations_symbol_time
    ON whales.observations ((body -> 'payload' -> 'data' ->> 'symbol'), occurred_at DESC, id);

CREATE TABLE IF NOT EXISTS whales.outbox (
    event_id text PRIMARY KEY,
    observation_id text NOT NULL REFERENCES whales.observations(id),
    snapshot jsonb NOT NULL CHECK (jsonb_typeof(snapshot) = 'object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    first_attempt_at timestamptz,
    prepared_payload bytea,
    sent_at timestamptz,
    CHECK ((first_attempt_at IS NULL) = (prepared_payload IS NULL)),
    CHECK (sent_at IS NULL OR prepared_payload IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS outbox_pending
    ON whales.outbox (created_at, event_id) WHERE sent_at IS NULL;

CREATE OR REPLACE FUNCTION whales.protect_outbox_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.event_id IS DISTINCT FROM NEW.event_id
        OR OLD.observation_id IS DISTINCT FROM NEW.observation_id
        OR OLD.snapshot IS DISTINCT FROM NEW.snapshot
        OR OLD.created_at IS DISTINCT FROM NEW.created_at
        OR (OLD.prepared_payload IS NOT NULL AND (
            OLD.prepared_payload IS DISTINCT FROM NEW.prepared_payload
            OR OLD.first_attempt_at IS DISTINCT FROM NEW.first_attempt_at))
        OR (OLD.sent_at IS NOT NULL AND OLD.sent_at IS DISTINCT FROM NEW.sent_at)
    THEN
        RAISE EXCEPTION 'immutable outbox fields';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS protect_outbox_update ON whales.outbox;
CREATE TRIGGER protect_outbox_update BEFORE UPDATE ON whales.outbox
    FOR EACH ROW EXECUTE FUNCTION whales.protect_outbox_update();

COMMIT;
