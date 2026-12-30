BEGIN;

CREATE OR REPLACE FUNCTION whales.confirm_current_subscription_revision(p_id text, p_revision bigint)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    UPDATE whales.subscriptions
       SET applied_revision = p_revision
     WHERE id = p_id AND desired_revision = p_revision;
    RETURN FOUND;
END;
$$;

REVOKE ALL ON FUNCTION whales.confirm_current_subscription_revision(text, bigint) FROM PUBLIC;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'whales_apply') THEN
        EXECUTE format('GRANT CONNECT ON DATABASE %I TO whales_apply', current_database());
        GRANT USAGE ON SCHEMA whales TO whales_apply;
        GRANT SELECT ON whales.subscriptions, whales.subscription_revisions TO whales_apply;
        GRANT EXECUTE ON FUNCTION whales.confirm_current_subscription_revision(text, bigint) TO whales_apply;
    END IF;
END;
$$;

COMMIT;
