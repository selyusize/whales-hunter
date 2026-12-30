BEGIN;

CREATE INDEX IF NOT EXISTS outbox_history_selection
    ON whales.outbox (observation_id, event_id)
    WHERE prepared_payload IS NOT NULL AND snapshot ? 'explanation';

CREATE INDEX IF NOT EXISTS observations_history_page
    ON whales.observations ((body -> 'payload' -> 'data' ->> 'symbol'), occurred_at DESC, id DESC)
    WHERE body ? 'explanation';

COMMIT;
