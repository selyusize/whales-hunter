BEGIN;
ALTER TABLE whales.outbox DROP CONSTRAINT IF EXISTS outbox_suppression_pair;
ALTER TABLE whales.outbox ADD CONSTRAINT outbox_suppression_pair
    CHECK ((suppressed_at IS NULL)=(suppression_reason IS NULL) AND
       (suppression_reason IS NULL OR suppression_reason IN
       ('subscription_not_current','declaration_mismatch','context_missing','quality','source_quality','stale','clock','expiry_exceeds_max_age',
        'source_generation_missing','source_watermark_unsupported','source_watermark_missing','source_generation_mismatch','source_not_ready','source_watermark_stale')));
COMMIT;
