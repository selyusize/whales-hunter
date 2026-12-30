BEGIN;
CREATE TABLE IF NOT EXISTS whales.runtime_sessions (session_id uuid PRIMARY KEY CHECK(session_id<>'00000000-0000-0000-0000-000000000000'), claimed_at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE TABLE IF NOT EXISTS whales.runtime_watermark (
    venue text PRIMARY KEY CHECK (venue='bybit'),
    session_id uuid NOT NULL CHECK (session_id <> '00000000-0000-0000-0000-000000000000'),
    sequence bigint NOT NULL CHECK(sequence>=0),
    captured_at timestamptz NOT NULL,
    lease_until timestamptz NOT NULL,
    rows jsonb NOT NULL CHECK(jsonb_typeof(rows)='array' AND jsonb_array_length(rows)<=4096)
);
CREATE OR REPLACE FUNCTION whales.claim_bybit_watermark(p_session text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    INSERT INTO whales.runtime_sessions(session_id) VALUES (p_session::uuid) ON CONFLICT DO NOTHING;
    IF NOT FOUND THEN RETURN false; END IF;
    INSERT INTO whales.runtime_watermark AS w(venue,session_id,sequence,captured_at,lease_until,rows)
    VALUES ('bybit',p_session::uuid,0,clock_timestamp(),clock_timestamp()+interval '4 seconds','[]'::jsonb)
    ON CONFLICT(venue) DO UPDATE SET session_id=excluded.session_id,sequence=0,captured_at=excluded.captured_at,
        lease_until=excluded.lease_until,rows='[]'::jsonb
    WHERE w.lease_until<=clock_timestamp() AND w.session_id<>excluded.session_id;
    RETURN FOUND;
END;
$$;
CREATE OR REPLACE FUNCTION whales.replace_bybit_watermark(p_session text,p_sequence bigint,p_at timestamptz,p_rows jsonb)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE whales.runtime_watermark SET sequence=p_sequence,captured_at=p_at,
        lease_until=least(p_at+interval '4 seconds',clock_timestamp()+interval '4 seconds'),rows=p_rows
    WHERE venue='bybit' AND session_id=p_session::uuid AND sequence<p_sequence AND lease_until>clock_timestamp()
      AND (sequence=0 OR captured_at<=p_at)
      AND p_at>clock_timestamp()-interval '2 seconds' AND p_at<=clock_timestamp()+interval '250 milliseconds'
      AND pg_column_size(p_rows)<=1048576;
    RETURN FOUND;
END;
$$;
CREATE OR REPLACE FUNCTION whales.release_bybit_watermark(p_session text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE whales.runtime_watermark SET lease_until=clock_timestamp(),rows='[]'::jsonb
    WHERE venue='bybit' AND session_id=p_session::uuid;
    RETURN FOUND;
END;
$$;
REVOKE ALL ON FUNCTION whales.claim_bybit_watermark(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION whales.replace_bybit_watermark(text,bigint,timestamptz,jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION whales.release_bybit_watermark(text) FROM PUBLIC;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='whales_app') THEN
        GRANT SELECT ON whales.runtime_watermark TO whales_app;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='whales_apply') THEN
        GRANT EXECUTE ON FUNCTION whales.claim_bybit_watermark(text),whales.replace_bybit_watermark(text,bigint,timestamptz,jsonb),whales.release_bybit_watermark(text) TO whales_apply;
    END IF;
END;
$$;
COMMIT;
