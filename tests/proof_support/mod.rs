use whales::delivery::{Signal, SourceGeneration};

pub fn generation() -> SourceGeneration {
    SourceGeneration {
        session: uuid::Uuid::from_u128(101),
        generation: uuid::Uuid::from_u128(102),
        activation: uuid::Uuid::from_u128(103),
    }
}
pub fn bound(signal: Signal) -> Signal {
    signal.with_source_generation(generation()).unwrap()
}
pub async fn refresh(db: &deadpool_postgres::Client) -> Result<(), tokio_postgres::Error> {
    let proof = generation();
    db.execute(
        "WITH t AS (SELECT clock_timestamp() AS at), rows AS (
            SELECT coalesce(jsonb_agg(jsonb_build_object('id',s.id,'revision',s.desired_revision,'symbol',symbol,'generation',$2::text,'activation',$3::text,
                'state',CASE WHEN r.spec->>'required_quality'='degraded' THEN 'degraded' ELSE 'complete' END,
                'last_successful_frame',to_char((t.at-interval '100 milliseconds') AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))),'[]'::jsonb) AS body
            FROM whales.subscriptions s JOIN whales.subscription_revisions r ON r.id=s.id AND r.revision=s.desired_revision
            CROSS JOIN LATERAL jsonb_array_elements_text(r.spec->'symbols') symbol CROSS JOIN t
            WHERE s.applied_revision=s.desired_revision AND r.spec->>'enabled'='true' AND r.spec->>'venue'='bybit'
        )
        INSERT INTO whales.runtime_watermark AS w(venue,session_id,sequence,captured_at,lease_until,rows)
        SELECT 'bybit',$1::text::uuid,1,t.at,t.at+interval '4 seconds',rows.body FROM t,rows
        ON CONFLICT(venue) DO UPDATE SET session_id=excluded.session_id,sequence=w.sequence+1,captured_at=excluded.captured_at,lease_until=excluded.lease_until,rows=excluded.rows",
        &[&proof.session.to_string(),&proof.generation.to_string(),&proof.activation.to_string()],
    ).await?;
    Ok(())
}
