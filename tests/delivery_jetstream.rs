use async_nats::{
    ConnectOptions,
    header::NATS_MESSAGE_ID,
    jetstream::{self, stream},
};
use std::time::Duration;
use time::OffsetDateTime;
use whales::delivery::{
    Audience, DeliveryError, Event, JetStreamPublisher, Mode, OPERATIONAL_STREAM, Payload,
    Publisher, SHADOW_STREAM, Signal,
};

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000 + seconds).unwrap()
}

fn event(shadow: bool) -> Event {
    let extra = if shadow {
        serde_json::json!({
            "subscription_id": "shadow-watch", "applied_revision": 1, "profile": "position-v1",
            "venue":"hyperliquid","market":"perpetual","symbol":"BTC",
            "expires_at":"2027-01-15T08:00:02Z","account_ref":"acct-1",
            "before_qty":"2","after_qty":"3","change_kind":"increased",
            "observed_at":"2027-01-15T08:00:00Z","available_at":"2027-01-15T08:00:01Z",
            "evidence_refs":["fill-1"],"quality":"reconciled"
        })
    } else {
        serde_json::json!({
            "subscription_id":"risk-watch","applied_revision":1,"profile":"flow-1s-v1",
            "venue":"bybit","market":"linear","symbol":"BTCUSDT","expires_at":"2027-01-15T08:00:02Z",
            "baseline_id":"b","episode_id":"ep","window_ms":1000,"taker_side":"Buy",
            "buy_usdt":"20","sell_usdt":"2","net_usdt":"18","threshold_usdt":"10",
            "trade_count":2,"quality":"complete","evidence_ref":"range/1-2"
        })
    };
    let kind = if shadow {
        "position_change"
    } else {
        "flow_burst"
    };
    let payload: Payload = serde_json::from_value(
        serde_json::json!({"type":format!("observation.{kind}.v1"),"data":extra}),
    )
    .unwrap();
    Signal::new(
        Mode::Live,
        if shadow {
            Audience::Shadow
        } else {
            Audience::Operational
        },
        "trace-id".into(),
        at(0),
        at(1),
        payload,
    )
    .unwrap()
    .event_at(at(1))
    .unwrap()
}

async fn context(
    url: &str,
    user: &str,
    password_var: &str,
) -> Result<jetstream::Context, Box<dyn std::error::Error>> {
    assert!(
        url.strip_prefix("nats://127.0.0.1:")
            .is_some_and(|port| port.parse::<u16>().is_ok())
    );
    let password = std::env::var(password_var)?;
    let client = ConnectOptions::new()
        .user_and_password(user.into(), password)
        .connect(url)
        .await?;
    Ok(jetstream::new(client))
}

#[tokio::test]
#[ignore = "requires explicitly configured disposable local NATS accounts"]
async fn broker_ack_dedup_window_and_shadow_isolation() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("WHALES_TEST_NATS_URL")?;
    let op_admin = context(&url, "whales_op_admin", "WHALES_NATS_OP_ADMIN_PASSWORD").await?;
    let shadow_admin = context(
        &url,
        "whales_shadow_admin",
        "WHALES_NATS_SHADOW_ADMIN_PASSWORD",
    )
    .await?;
    let op = context(
        &url,
        "whales_op_publisher",
        "WHALES_NATS_OP_PUBLISH_PASSWORD",
    )
    .await?;
    let shadow = context(
        &url,
        "whales_shadow_publisher",
        "WHALES_NATS_SHADOW_PUBLISH_PASSWORD",
    )
    .await?;
    let publisher = JetStreamPublisher::new(op.clone(), shadow);
    let primary = event(false);
    assert!(
        publisher
            .publish(Audience::Operational, &primary.subject(), &primary)
            .await
            .is_err()
    );
    let mut op_stream = op_admin
        .create_stream(stream::Config {
            name: OPERATIONAL_STREAM.into(),
            subjects: vec!["whales.v1.>".into()],
            duplicate_window: Duration::from_secs(1),
            max_bytes: 16 * 1024 * 1024,
            discard: stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await?;
    let mut shadow_stream = shadow_admin
        .create_stream(stream::Config {
            name: SHADOW_STREAM.into(),
            subjects: vec!["whales.v1.>".into()],
            duplicate_window: Duration::from_secs(1),
            max_bytes: 16 * 1024 * 1024,
            discard: stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await?;
    publisher
        .publish(Audience::Operational, &primary.subject(), &primary)
        .await?;
    publisher
        .publish(Audience::Operational, &primary.subject(), &primary)
        .await?;
    assert_eq!(op_stream.info().await?.state.messages, 1);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    publisher
        .publish(Audience::Operational, &primary.subject(), &primary)
        .await?;
    assert_eq!(op_stream.info().await?.state.messages, 2);
    let first = op_stream.get_raw_message(1).await?;
    let second = op_stream.get_raw_message(2).await?;
    assert_eq!(first.payload, second.payload);
    assert_eq!(
        first.headers.get(NATS_MESSAGE_ID).unwrap().as_str(),
        primary.id()
    );
    assert_eq!(Event::decode(&second.payload)?, primary);
    assert!(Event::decode(&second.payload)?.expired_at(at(3600)));
    let position = event(true);
    assert!(matches!(
        publisher
            .publish(Audience::Operational, &position.subject(), &position)
            .await,
        Err(DeliveryError::ShadowOnly)
    ));
    let misconfigured = JetStreamPublisher::new(op.clone(), op);
    assert!(
        misconfigured
            .publish(Audience::Shadow, &position.subject(), &position)
            .await
            .is_err()
    );
    assert!(
        publisher
            .publish(
                Audience::Shadow,
                "whales.v1.unexpected.BTC.position_change",
                &position
            )
            .await
            .is_err()
    );
    publisher
        .publish(Audience::Shadow, &position.subject(), &position)
        .await?;
    assert_eq!(op_stream.info().await?.state.messages, 2);
    assert_eq!(shadow_stream.info().await?.state.messages, 1);
    Ok(())
}
