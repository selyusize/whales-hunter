BEGIN;

CREATE TABLE IF NOT EXISTS whales.subscriptions (
    id text PRIMARY KEY CHECK (length(id) BETWEEN 1 AND 128 AND id ~ '^[A-Za-z0-9_-]+$'),
    owner text NOT NULL CHECK (length(owner) BETWEEN 1 AND 128 AND owner ~ '^[A-Za-z0-9_-]+$'),
    desired_revision bigint NOT NULL CHECK (desired_revision > 0),
    applied_revision bigint CHECK (applied_revision > 0 AND applied_revision <= desired_revision),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS whales.subscription_revisions (
    id text NOT NULL REFERENCES whales.subscriptions(id),
    revision bigint NOT NULL CHECK (revision > 0),
    spec jsonb NOT NULL CHECK (jsonb_typeof(spec) = 'object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (id, revision)
);

-- The head and its new immutable revision are inserted in the same transaction.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'whales.subscriptions'::regclass
                   AND conname = 'subscriptions_desired_fk') THEN
        ALTER TABLE whales.subscriptions ADD CONSTRAINT subscriptions_desired_fk
            FOREIGN KEY (id, desired_revision) REFERENCES whales.subscription_revisions(id, revision)
            DEFERRABLE INITIALLY DEFERRED;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'whales.subscriptions'::regclass
                   AND conname = 'subscriptions_applied_fk') THEN
        ALTER TABLE whales.subscriptions ADD CONSTRAINT subscriptions_applied_fk
            FOREIGN KEY (id, applied_revision) REFERENCES whales.subscription_revisions(id, revision)
            DEFERRABLE INITIALLY DEFERRED;
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION whales.protect_subscription_head() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.desired_revision <> 1 OR NEW.applied_revision IS NOT NULL THEN
            RAISE EXCEPTION 'new subscription must start at unapplied revision 1';
        END IF;
    ELSE
        IF OLD.id IS DISTINCT FROM NEW.id OR OLD.owner IS DISTINCT FROM NEW.owner
            OR OLD.created_at IS DISTINCT FROM NEW.created_at
            OR NEW.desired_revision < OLD.desired_revision
            OR NEW.desired_revision - OLD.desired_revision > 1
            OR (OLD.applied_revision IS NOT NULL AND (
                NEW.applied_revision IS NULL OR NEW.applied_revision < OLD.applied_revision))
        THEN
            RAISE EXCEPTION 'immutable subscription identity or nonsequential revision';
        END IF;
        IF NEW.desired_revision > OLD.desired_revision AND NOT EXISTS (
            SELECT 1 FROM whales.subscription_revisions
            WHERE id = OLD.id AND revision = OLD.desired_revision
        ) THEN
            RAISE EXCEPTION 'previous desired revision must exist before advancing';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS protect_subscription_head ON whales.subscriptions;
CREATE TRIGGER protect_subscription_head BEFORE INSERT OR UPDATE ON whales.subscriptions
    FOR EACH ROW EXECUTE FUNCTION whales.protect_subscription_head();

CREATE OR REPLACE FUNCTION whales.protect_subscription_revision() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'immutable subscription revision';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM whales.subscriptions
                   WHERE id = NEW.id AND desired_revision = NEW.revision FOR UPDATE) THEN
        RAISE EXCEPTION 'new revision must match desired head';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS protect_subscription_revision ON whales.subscription_revisions;
CREATE TRIGGER protect_subscription_revision BEFORE INSERT OR UPDATE OR DELETE ON whales.subscription_revisions
    FOR EACH ROW EXECUTE FUNCTION whales.protect_subscription_revision();

-- Existing 001 installations already have this role; fresh installations grant
-- the same permissions in the entrypoint after both migrations.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'whales_app') THEN
        GRANT SELECT ON whales.subscriptions, whales.subscription_revisions TO whales_app;
        GRANT INSERT (id, owner, desired_revision) ON whales.subscriptions TO whales_app;
        GRANT INSERT (id, revision, spec) ON whales.subscription_revisions TO whales_app;
        GRANT UPDATE (desired_revision) ON whales.subscriptions TO whales_app;
    END IF;
END;
$$;

COMMIT;
