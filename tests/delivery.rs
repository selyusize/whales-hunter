use async_trait::async_trait;
use std::{
    collections::{BTreeMap, HashSet},
    sync::Mutex,
};
use time::{Duration, OffsetDateTime};
use whales::delivery::{
    Audience, DeliveryError, Event, Mode, Payload, PreparedEvent, PublishCommand, PublishHandler,
    Publisher, Repository, RepositoryError, SaveCommand, SaveHandler, Signal,
};

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000 + seconds).unwrap()
}

fn signal(revision: u64, mode: Mode) -> Signal {
    let payload: Payload = serde_json::from_value(serde_json::json!({
        "type":"observation.flow_burst.v1",
        "data": {
            "subscription_id":"risk-watch", "applied_revision":revision, "profile":"flow-1s-v1",
            "baseline_id":"baseline-1", "episode_id":"episode-1", "venue":"bybit",
            "market":"linear", "symbol":"BTCUSDT", "window_ms":1000, "taker_side":"Buy",
            "buy_usdt":"2600000","sell_usdt":"200000","net_usdt":"2400000",
            "threshold_usdt":"2235934.2233","trade_count":184,"quality":"complete",
            "evidence_ref":"segment/830-1060","expires_at":(at(0)+Duration::seconds(2)).format(&time::format_description::well_known::Rfc3339).unwrap()
        }
    })).unwrap();
    Signal::new(
        mode,
        Audience::Operational,
        "trace-42".into(),
        at(0),
        at(1),
        payload,
    )
    .unwrap()
}

#[derive(Default)]
struct State {
    signals: BTreeMap<String, Signal>,
    outbox: BTreeMap<String, Option<PreparedEvent>>,
    sent: HashSet<String>,
    fail_save: bool,
    fail_mark: bool,
}
#[derive(Default)]
struct Store(Mutex<State>);

#[async_trait]
impl Repository for Store {
    async fn save_with_outbox(&self, signal: &Signal) -> Result<(), RepositoryError> {
        let mut state = self.0.lock().unwrap();
        if state.fail_save {
            return Err(RepositoryError::Unavailable("rollback".into()));
        }
        let id = signal.id().to_owned();
        if let Some(old) = state.signals.get(&id) {
            if old != signal {
                return Err(RepositoryError::Conflict);
            }
            return Ok(());
        }
        state.signals.insert(id.clone(), signal.clone());
        state.outbox.insert(id, None);
        Ok(())
    }
    async fn pending_ids(&self, limit: usize) -> Result<Vec<String>, RepositoryError> {
        let state = self.0.lock().unwrap();
        Ok(state
            .outbox
            .keys()
            .filter(|id| !state.sent.contains(*id))
            .take(limit)
            .cloned()
            .collect())
    }
    async fn prepare(
        &self,
        id: &str,
        now: OffsetDateTime,
    ) -> Result<Option<PreparedEvent>, RepositoryError> {
        let mut state = self.0.lock().unwrap();
        if state.sent.contains(id) {
            return Ok(None);
        }
        if let Some(Some(event)) = state.outbox.get(id) {
            return Ok(Some(event.clone()));
        }
        let signal = state.signals.get(id).ok_or(RepositoryError::NotFound)?;
        let event = PreparedEvent {
            audience: signal.audience(),
            event: signal
                .event_at(now)
                .map_err(|e| RepositoryError::Unavailable(e.to_string()))?,
        };
        state.outbox.insert(id.into(), Some(event.clone()));
        Ok(Some(event))
    }
    async fn mark_sent(&self, id: &str) -> Result<(), RepositoryError> {
        let mut state = self.0.lock().unwrap();
        if state.fail_mark {
            return Err(RepositoryError::Unavailable("crash after ack".into()));
        }
        state.sent.insert(id.into());
        Ok(())
    }
}

#[derive(Default)]
struct Consumer {
    seen: HashSet<(String, String, String)>,
    effect_count: usize,
}

#[derive(Default)]
struct Broker {
    delivered: Mutex<Vec<(Audience, String, Event)>>,
    consumer: Mutex<Consumer>,
    unavailable: Mutex<bool>,
}
#[async_trait]
impl Publisher for Broker {
    async fn publish(
        &self,
        audience: Audience,
        subject: &str,
        event: &Event,
    ) -> Result<(), DeliveryError> {
        if *self.unavailable.lock().unwrap() {
            return Err(DeliveryError::Broker("offline".into()));
        }
        self.delivered
            .lock()
            .unwrap()
            .push((audience, subject.into(), event.clone()));
        let mut consumer = self.consumer.lock().unwrap();
        if consumer
            .seen
            .insert(("test-consumer".into(), "whales".into(), event.id().into()))
        {
            consumer.effect_count += 1;
        }
        Ok(())
    }
}

#[tokio::test]
async fn rollback_has_no_event() {
    let store = Store::default();
    store.0.lock().unwrap().fail_save = true;
    let broker = Broker::default();
    assert!(
        SaveHandler::new(&store)
            .handle(SaveCommand {
                signal: signal(1, Mode::Live)
            })
            .await
            .is_err()
    );
    assert!(store.0.lock().unwrap().signals.is_empty());
    assert_eq!(
        PublishHandler::new(&store, &broker)
            .handle(PublishCommand {
                mode: Mode::Live,
                limit: 10,
                now: at(1)
            })
            .await
            .unwrap(),
        0
    );
    assert!(broker.delivered.lock().unwrap().is_empty());
}

#[tokio::test]
async fn publish_then_crash_keeps_id() {
    let store = Store::default();
    let broker = Broker::default();
    let signal = signal(1, Mode::Live);
    let id = signal.id().to_owned();
    SaveHandler::new(&store)
        .handle(SaveCommand { signal })
        .await
        .unwrap();
    *broker.unavailable.lock().unwrap() = true;
    assert!(
        PublishHandler::new(&store, &broker)
            .handle(PublishCommand {
                mode: Mode::Live,
                limit: 10,
                now: at(1)
            })
            .await
            .is_err()
    );
    *broker.unavailable.lock().unwrap() = false;
    store.0.lock().unwrap().fail_mark = true;
    assert!(
        PublishHandler::new(&store, &broker)
            .handle(PublishCommand {
                mode: Mode::Live,
                limit: 10,
                now: at(2)
            })
            .await
            .is_err()
    );
    store.0.lock().unwrap().fail_mark = false;
    assert_eq!(
        PublishHandler::new(&store, &broker)
            .handle(PublishCommand {
                mode: Mode::Live,
                limit: 10,
                now: at(3600)
            })
            .await
            .unwrap(),
        1
    );
    {
        let delivered = broker.delivered.lock().unwrap();
        assert_eq!(delivered.len(), 2);
        assert_eq!(delivered[0], delivered[1]);
        assert_eq!(delivered[0].1, "whales.v1.risk-watch.BTCUSDT.flow_burst");
        assert_eq!(delivered[0].2.id(), id);
        assert_eq!(delivered[0].2.published_at(), at(1));
        assert!(delivered[1].2.expired_at(at(3600)));
    }
    assert_eq!(broker.consumer.lock().unwrap().effect_count, 1);
    assert_eq!(
        PublishHandler::new(&store, &broker)
            .handle(PublishCommand {
                mode: Mode::Live,
                limit: 10,
                now: at(3601)
            })
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn replay_cannot_publish() {
    let store = Store::default();
    let broker = Broker::default();
    assert!(matches!(
        SaveHandler::new(&store)
            .handle(SaveCommand {
                signal: signal(1, Mode::Replay)
            })
            .await,
        Err(DeliveryError::Replay)
    ));
    SaveHandler::new(&store)
        .handle(SaveCommand {
            signal: signal(1, Mode::Live),
        })
        .await
        .unwrap();
    assert!(matches!(
        PublishHandler::new(&store, &broker)
            .handle(PublishCommand {
                mode: Mode::Replay,
                limit: 10,
                now: at(1)
            })
            .await,
        Err(DeliveryError::Replay)
    ));
    assert!(broker.delivered.lock().unwrap().is_empty());
}

#[test]
fn rejects_incompatible_version_and_unknown_fields() {
    let wire = serde_json::to_value(signal(1, Mode::Live).event_at(at(1)).unwrap()).unwrap();
    let mut invalid = wire.clone();
    invalid["type"] = "observation.flow_burst.v2".into();
    assert!(Event::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
    invalid = wire.clone();
    invalid["data"]["unexpected"] = true.into();
    assert!(Event::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
    invalid = wire.clone();
    invalid["data"]["buy_usdt"] = 123.into();
    assert!(Event::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
    invalid = wire.clone();
    invalid["occurred_at"] = "2027-01-15T08:00:00+00:00".into();
    assert!(Event::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
    assert_eq!(
        Event::decode(&serde_json::to_vec(&wire).unwrap())
            .unwrap()
            .id(),
        wire["event_id"].as_str().unwrap()
    );
}

#[test]
fn identity_is_stable_and_revision_specific() {
    assert_eq!(signal(1, Mode::Live).id(), signal(1, Mode::Live).id());
    assert_ne!(signal(1, Mode::Live).id(), signal(2, Mode::Live).id());
    assert_eq!(
        signal(1, Mode::Live).observation_id(),
        signal(2, Mode::Live).observation_id()
    );
}

#[test]
fn root_examples_decode_with_exact_wire_contracts() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../shared/contracts/whales/v1/examples");
    if !dir.is_dir() {
        eprintln!("Корневые схемы отсутствуют в отдельном checkout сервиса");
        return;
    }
    for name in [
        "flow-burst",
        "large-trade",
        "stream-status",
        "cross-market",
        "position-change",
    ] {
        let bytes = std::fs::read(dir.join(format!("{name}.json"))).unwrap();
        let event = Event::decode(&bytes).unwrap();
        assert_eq!(
            event.shadow_only(),
            matches!(name, "cross-market" | "position-change")
        );
        let original: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let rendered = serde_json::to_value(&event).unwrap();
        assert_eq!(rendered["type"], original["type"]);
        assert_eq!(rendered["data"]["quality"], original["data"]["quality"]);
        assert_eq!(
            event,
            Event::decode(&serde_json::to_vec(&rendered).unwrap()).unwrap()
        );
        for field in original["data"].as_object().unwrap().keys() {
            let mut invalid = original.clone();
            invalid["data"].as_object_mut().unwrap().remove(field);
            assert!(
                Event::decode(&serde_json::to_vec(&invalid).unwrap()).is_err(),
                "{name}: {field}"
            );
        }
        let mut invalid = original.clone();
        invalid["unexpected"] = true.into();
        assert!(Event::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
    }
}

fn example_payload(name: &str) -> (Payload, OffsetDateTime, OffsetDateTime) {
    let occurred = at(0);
    let received = at(1);
    let format_time = |time: OffsetDateTime| {
        time.format(&time::format_description::well_known::Rfc3339)
            .unwrap()
    };
    let mut data = serde_json::json!({
        "subscription_id":"shadow-watch", "applied_revision":1, "profile":"pilot-v1",
        "venue":"bybit", "market":"linear", "symbol":"BTCUSDT", "expires_at":format_time(at(2))
    });
    let extra = match name {
        "cross-market" => serde_json::json!({
            "base":"BTC", "target_id":"episode-1", "kind":"insufficient_data", "cutoff":format_time(occurred),
            "independent_confirmations":0,"quality":"degraded","evidence_ref":"range/1-2",
            "sources":[{"venue":"coinbase","provider":null,"market":null,"quote":null,"quality":"missing",
                "age_ms":null,"lag_exchange_ms":null,"lead_available_ms":null,"full_preceding_coverage":false,
                "duplicate_providers":0,"preceding_250ms":false,"preceding_1s":false,"preceding_5s":false,
                "taker_side":null,"ordering_uncertain":true,"clock_uncertainty_ms":null,
                "impulse_id":null,"percentile":null,"mid_move_bps":null,"dominance":null}]
        }),
        "position-change" => serde_json::json!({
            "account_ref":"acct-1","before_qty":"2","after_qty":"3","change_kind":"increased",
            "observed_at":format_time(occurred),"available_at":format_time(received),
            "evidence_refs":["fill-1"],"quality":"reconciled"
        }),
        "stream-status" => serde_json::json!({
            "quality":"gap","channel":"trades","session_id":"session-1",
            "last_received_at":null,"reason":"sequence-gap"
        }),
        _ => unreachable!(),
    };
    data.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let payload = serde_json::from_value(serde_json::json!({
        "type":format!("observation.{}.v1",name.replace('-', "_")),"data":data
    }))
    .unwrap();
    (payload, occurred, received)
}

#[tokio::test]
async fn shadow_only_and_degraded_status_are_routed_separately() {
    let store = Store::default();
    let broker = Broker::default();
    for name in ["cross-market", "position-change", "stream-status"] {
        let (payload, occurred, received) = example_payload(name);
        let audience = if name == "stream-status" {
            Audience::Operational
        } else {
            Audience::Shadow
        };
        if audience == Audience::Shadow {
            assert!(matches!(
                Signal::new(
                    Mode::Live,
                    Audience::Operational,
                    "trace".into(),
                    occurred,
                    received,
                    payload.clone()
                ),
                Err(DeliveryError::ShadowOnly)
            ));
        }
        let signal = Signal::new(
            Mode::Live,
            audience,
            "trace".into(),
            occurred,
            received,
            payload,
        )
        .unwrap();
        SaveHandler::new(&store)
            .handle(SaveCommand { signal })
            .await
            .unwrap();
        assert_eq!(
            PublishHandler::new(&store, &broker)
                .handle(PublishCommand {
                    mode: Mode::Live,
                    limit: 1,
                    now: received
                })
                .await
                .unwrap(),
            1
        );
        let sent = broker.delivered.lock().unwrap();
        assert_eq!(sent.last().unwrap().0, audience);
        assert!(sent.last().unwrap().1.ends_with(&name.replace('-', "_")));
    }
}

#[tokio::test]
async fn repeated_save_is_idempotent_and_changed_contents_conflict() {
    let store = Store::default();
    let original = signal(1, Mode::Live);
    let save = SaveHandler::new(&store);
    save.handle(SaveCommand {
        signal: original.clone(),
    })
    .await
    .unwrap();
    save.handle(SaveCommand {
        signal: original.clone(),
    })
    .await
    .unwrap();
    let wire = serde_json::to_value(original.event_at(at(1)).unwrap()).unwrap();
    let mut data = wire["data"].clone();
    data["evidence_ref"] = "different".into();
    let payload =
        serde_json::from_value(serde_json::json!({"type":wire["type"],"data":data})).unwrap();
    let conflicting = Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace-42".into(),
        at(0),
        at(1),
        payload,
    )
    .unwrap();
    assert_eq!(original.id(), conflicting.id());
    assert!(matches!(
        save.handle(SaveCommand {
            signal: conflicting
        })
        .await,
        Err(DeliveryError::Repository(RepositoryError::Conflict))
    ));
    assert_eq!(store.0.lock().unwrap().outbox.len(), 1);
}

#[test]
fn large_trade_identity_uses_trade_id_not_window_time() {
    let make = |occurred, trade_id: &str| {
        let payload = serde_json::from_value(serde_json::json!({
            "type":"observation.large_trade.v1",
            "data":{"subscription_id":"risk-watch","applied_revision":1,"profile":"single-v1",
                "venue":"bybit","market":"linear","symbol":"BTCUSDT","expires_at":"2027-01-15T08:03:00Z",
                "baseline_id":"b","episode_id":"ep","trade_id":trade_id,"taker_side":"Buy",
                "price":"100","qty":"10","notional_usdt":"1000","threshold_usdt":"900",
                "quality":"complete","evidence_ref":"segment/2-2"}
        })).unwrap();
        Signal::new(
            Mode::Live,
            Audience::Operational,
            "trace".into(),
            occurred,
            at(1),
            payload,
        )
        .unwrap()
    };
    assert_eq!(make(at(0), "t1").id(), make(at(1), "t1").id());
    assert_ne!(make(at(0), "t1").id(), make(at(0), "t2").id());
}

#[test]
fn decision_time_does_not_replace_original_receipt_time_or_allow_early_publish()
-> Result<(), Box<dyn std::error::Error>> {
    use whales::delivery::{Channel, DataQuality, Explanation, HistoricalSource, Market};
    let wire = serde_json::to_value(signal(1, Mode::Live).event_at(at(1))?)?;
    let payload: Payload =
        serde_json::from_value(serde_json::json!({"type":wire["type"],"data":wire["data"]}))?;
    let received = at(0) - Duration::milliseconds(200) + Duration::nanoseconds(123456);
    let decision = at(0) + Duration::milliseconds(750);
    let original = Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace-42".into(),
        at(0),
        received,
        payload.clone(),
    )?;
    assert!(original.event_at(at(1)).is_err());
    assert!(
        original
            .clone()
            .with_decision_available_at(received)
            .is_err()
    );
    assert!(
        original
            .clone()
            .with_decision_available_at(at(0) - Duration::nanoseconds(1))
            .is_err()
    );
    let explanation = Explanation {
        calculation_parameters: BTreeMap::from([("window_ms".into(), "1000".into())]),
        source_states: vec![HistoricalSource {
            venue: whales::MarketVenue::Bybit,
            market: Market::Linear,
            symbol: "BTCUSDT".into(),
            channel: Channel::Trades,
            quality: DataQuality::Complete,
            last_successful_frame: Some(at(0) + Duration::milliseconds(100)),
            reason: None,
        }],
    };
    assert!(
        original
            .clone()
            .with_explanation(explanation.clone())
            .is_err()
    );
    let timed = original
        .with_decision_available_at(decision)?
        .with_explanation(explanation)?;
    assert!(timed.event_at(decision - Duration::nanoseconds(1)).is_err());
    let event = timed.event_at(decision)?;
    let wire = serde_json::to_value(&event)?;
    assert_eq!(
        wire["received_at"],
        received.format(&time::format_description::well_known::Rfc3339)?
    );
    assert_eq!(
        wire["occurred_at"],
        at(0).format(&time::format_description::well_known::Rfc3339)?
    );
    assert_eq!(
        wire["published_at"],
        decision.format(&time::format_description::well_known::Rfc3339)?
    );
    assert!(wire.get("decision_available_at").is_none());
    assert_eq!(Event::decode(&serde_json::to_vec(&event)?)?, event);
    let invalid = Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace".into(),
        at(0),
        at(-2),
        payload,
    )?;
    assert!(invalid.with_decision_available_at(decision).is_err());
    Ok(())
}
