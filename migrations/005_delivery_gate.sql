BEGIN;

ALTER TABLE whales.outbox ADD COLUMN IF NOT EXISTS suppressed_at timestamptz;
ALTER TABLE whales.outbox ADD COLUMN IF NOT EXISTS suppression_reason text;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='whales.outbox'::regclass AND conname='outbox_suppression_pair') THEN
        ALTER TABLE whales.outbox ADD CONSTRAINT outbox_suppression_pair
            CHECK ((suppressed_at IS NULL) = (suppression_reason IS NULL) AND
              (suppression_reason IS NULL OR suppression_reason IN
              ('subscription_not_current','declaration_mismatch','context_missing','quality','source_quality','stale','clock','expiry_exceeds_max_age')));
    END IF;
END;
$$;

CREATE INDEX IF NOT EXISTS outbox_unsuppressed_pending
    ON whales.outbox (created_at,event_id) WHERE sent_at IS NULL AND suppressed_at IS NULL;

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
        OR (OLD.suppressed_at IS NOT NULL AND (
            OLD.suppressed_at IS DISTINCT FROM NEW.suppressed_at
            OR OLD.suppression_reason IS DISTINCT FROM NEW.suppression_reason
            OR OLD.prepared_payload IS DISTINCT FROM NEW.prepared_payload
            OR OLD.first_attempt_at IS DISTINCT FROM NEW.first_attempt_at))
    THEN
        RAISE EXCEPTION 'immutable outbox fields';
    END IF;
    RETURN NEW;
END;
$$;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='whales_app') THEN
        GRANT UPDATE (suppressed_at,suppression_reason) ON whales.outbox TO whales_app;
    END IF;
END;
$$;

COMMIT;
