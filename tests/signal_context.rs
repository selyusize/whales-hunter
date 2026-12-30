use std::collections::BTreeMap;
use time::{Duration, OffsetDateTime};
use whales::MarketVenue;
use whales::delivery::{
    Audience, Channel, DataQuality, Explanation, HistoricalSource, Market, Mode, Payload, Signal,
};

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000 + seconds).unwrap()
}

fn signal() -> Signal {
    let payload: Payload = serde_json::from_value(serde_json::json!({
        "type":"observation.flow_burst.v1","data":{
            "subscription_id":"risk-watch","applied_revision":1,"profile":"flow-1s-v1",
            "baseline_id":"baseline-1","episode_id":"episode-1","venue":"bybit",
            "market":"linear","symbol":"BTCUSDT","window_ms":1000,"taker_side":"Buy",
            "buy_usdt":"2600000","sell_usdt":"200000","net_usdt":"2400000",
            "threshold_usdt":"2235934.2233","trade_count":184,"quality":"complete",
            "evidence_ref":"segment/830-1060","expires_at":(at(0)+Duration::seconds(2)).format(&time::format_description::well_known::Rfc3339).unwrap()
        }
    })).unwrap();
    Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace-42".into(),
        at(0),
        at(1),
        payload,
    )
    .unwrap()
}

fn explanation() -> Explanation {
    Explanation {
        calculation_parameters: BTreeMap::from([("window_ms".into(), "1000".into())]),
        source_states: vec![HistoricalSource {
            venue: MarketVenue::Bybit,
            market: Market::Linear,
            symbol: "BTCUSDT".into(),
            channel: Channel::Trades,
            quality: DataQuality::Complete,
            last_successful_frame: Some(at(1)),
            reason: None,
        }],
    }
}

#[test]
fn captures_context_without_changing_event_identity_or_wire_payload() {
    let bare = signal();
    let captured = bare.clone().with_explanation(explanation()).unwrap();
    assert_eq!(bare.id(), captured.id());
    assert_eq!(bare.observation_id(), captured.observation_id());
    assert_eq!(
        bare.event_at(at(2)).unwrap(),
        captured.event_at(at(2)).unwrap()
    );
    assert_eq!(captured.explanation(), Some(&explanation()));
    assert_eq!(captured.evidence_refs(), vec!["segment/830-1060"]);
    assert!(captured.with_explanation(explanation()).is_err());
}

#[test]
fn rejects_empty_duplicate_future_or_unrelated_source_context() {
    let mut invalid = explanation();
    invalid.source_states.clear();
    assert!(signal().with_explanation(invalid).is_err());
    let mut invalid = explanation();
    invalid.source_states.push(invalid.source_states[0].clone());
    assert!(signal().with_explanation(invalid).is_err());
    let mut invalid = explanation();
    invalid.source_states[0].last_successful_frame = Some(at(2));
    assert!(signal().with_explanation(invalid).is_err());
    let mut invalid = explanation();
    invalid.source_states[0].symbol = "ETHUSDT".into();
    assert!(signal().with_explanation(invalid).is_err());
    let mut invalid = explanation();
    invalid.calculation_parameters.clear();
    assert!(signal().with_explanation(invalid).is_err());
}
