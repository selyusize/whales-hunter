use rust_decimal::Decimal;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use time::OffsetDateTime;
use uuid::Uuid;
use whales::{
    Execution, FeedInput, FlowProfile, IngestHandler, IngestListener, InstrumentKey, JournalWriter,
    MarketData, MarketEvent, MarketKind, MarketVenue, ResearchProfile, Side, SourceChannel, Trade,
    journal_input, replay_research,
};

fn profile() -> ResearchProfile {
    ResearchProfile {
        flow: FlowProfile {
            key: InstrumentKey {
                venue: MarketVenue::Bybit,
                market: MarketKind::LinearPerpetual,
                symbol: "BTCUSDT".into(),
            },
            duration_ms: 1000,
            step_ms: 1000,
            trained_until_ms: 0,
            available_at_ms: 0,
            single: Some(Decimal::from(100)),
            net: Some(Decimal::from(100)),
        },
        tick_size: Some(Decimal::ONE),
    }
}
fn event(
    session_id: Uuid,
    origin: Instant,
    at: i64,
    executed_ms: i64,
    id: u64,
    side: Side,
    price: u64,
) -> FeedInput {
    FeedInput::TimedEvent {
        event: Box::new(MarketEvent {
            venue: MarketVenue::Bybit,
            provider_id: MarketVenue::Bybit,
            market: MarketKind::LinearPerpetual,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            session_id,
            frame_sequence: id,
            event_index: 0,
            adapter_version: "fixture".into(),
            received_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(at)),
            exchange_at: None,
            exchange_time_ms: Some(executed_ms),
            exchange_sequence: Some(id),
            data: MarketData::Trade(Trade {
                execution: Execution::Individual,
                id: id.to_string(),
                side,
                price: Decimal::from(price),
                qty: Decimal::ONE,
                executed_at_ms: executed_ms,
                block_trade: Some(false),
            }),
        }),
        at: origin + Duration::from_millis(at as u64),
    }
}
#[test]
fn journal_replays_controls_profile_and_exact_observation() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("research.ndjson");
    let profile = profile();
    let key = profile.flow.key.clone();
    let origin = Instant::now();
    let session = Uuid::nil();
    let listener = IngestListener::new(Arc::new(IngestHandler::new(
        [(key.clone(), profile.clone())].into(),
    )));
    let mut journal = JournalWriter::create(&path, vec![profile], 1_000_000, origin)?;
    let inputs = vec![
        FeedInput::Begin {
            key: key.clone(),
            session_id: session,
        },
        FeedInput::SubscribedAt {
            key: key.clone(),
            session_id: session,
            at: origin,
        },
        event(session, origin, 500, 500, 1, Side::Buy, 50),
        event(session, origin, 1100, 1100, 2, Side::Buy, 200),
        FeedInput::Tick {
            key: key.clone(),
            session_id: session,
            at: origin + Duration::from_millis(2800),
        },
        event(session, origin, 2900, 1500, 3, Side::Sell, 500),
        FeedInput::Gap {
            key: key.clone(),
            session_id: session,
            channel: SourceChannel::Book,
        },
        FeedInput::End {
            key,
            session_id: session,
        },
    ];
    let mut live = Vec::new();
    for input in inputs {
        let result = journal_input(&mut journal, &listener, input)?;
        live.extend(result.research_observations);
    }
    assert_eq!(live.len(), 1);
    assert!(!live[0].id.is_empty());
    assert_eq!(live[0].signals[0].available_at_ms, 2800);
    journal.finish()?;
    let facts = serde_json::to_value(&live[0])?["facts"].clone();
    assert_eq!(
        facts["window"]["last_included_received_at"],
        serde_json::to_value(OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(1100))?
    );
    assert_eq!(facts["window"]["buy_notional"], "200");
    let replay = replay_research(path.clone())?;
    assert_eq!(replay.records, 8);
    assert!(replay.transitions.iter().any(|entry| entry.late_trade));
    assert!(
        replay
            .transitions
            .iter()
            .any(|entry| entry.book_quality == whales::Quality::Degraded)
    );
    assert_eq!(
        serde_json::to_value(&replay.observations)?,
        serde_json::to_value(&live)?
    );
    let command = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .arg("replay-research")
        .arg(&path)
        .output()?;
    assert!(
        command.status.success(),
        "{}",
        String::from_utf8_lossy(&command.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&command.stdout)?["observations"],
        serde_json::to_value(&live)?
    );
    Ok(())
}
#[test]
fn journal_rejects_truncation_tampering_and_old_raw() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("capture.ndjson");
    let profile = profile();
    let key = profile.flow.key.clone();
    let origin = Instant::now();
    let listener = IngestListener::new(Arc::new(IngestHandler::new(
        [(key.clone(), profile.clone())].into(),
    )));
    let mut journal = JournalWriter::create(&path, vec![profile], 1_000_000, origin)?;
    journal_input(
        &mut journal,
        &listener,
        FeedInput::Begin {
            key,
            session_id: Uuid::nil(),
        },
    )?;
    assert!(replay_research(path.clone()).is_err());
    journal.finish()?;
    let original = std::fs::read_to_string(&path)?;
    std::fs::write(&path, original.replace("BTCUSDT", "ETHUSDT"))?;
    assert!(replay_research(path.clone()).is_err());
    std::fs::write(&path, "{\"payload\":\"old raw\"}\n")?;
    assert!(replay_research(path).is_err());
    Ok(())
}

#[test]
fn valid_chain_but_wrong_ingest_result_is_rejected() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("wrong.ndjson");
    let profile = profile();
    let key = profile.flow.key.clone();
    let origin = Instant::now();
    let mut journal = JournalWriter::create(&path, vec![profile], 1_000_000, origin)?;
    let captured = journal.capture(&FeedInput::Begin {
        key,
        session_id: Uuid::nil(),
    })?;
    journal.append(captured, &"not the result")?;
    journal.finish()?;
    assert!(replay_research(path).is_err());
    Ok(())
}

#[test]
fn capacity_failure_cannot_create_a_complete_journal() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let first = dir.path().join("header.ndjson");
    let limited = dir.path().join("limited.ndjson");
    let profile = profile();
    let key = profile.flow.key.clone();
    let origin = Instant::now();
    let _header = JournalWriter::create(&first, vec![profile.clone()], 1_000_000, origin)?;
    let header_len = std::fs::metadata(first)?.len();
    let mut journal =
        JournalWriter::create(&limited, vec![profile.clone()], header_len + 1, origin)?;
    let listener = IngestListener::new(Arc::new(IngestHandler::new(
        [(key.clone(), profile)].into(),
    )));
    assert!(
        journal_input(
            &mut journal,
            &listener,
            FeedInput::Begin {
                key,
                session_id: Uuid::nil()
            }
        )
        .is_err()
    );
    assert!(journal.finish().is_err());
    assert!(replay_research(limited).is_err());
    Ok(())
}

#[allow(dead_code)]
mod common;

#[test]
fn raw_capture_and_journal_reproduce_book_impact_and_id() -> Result<(), Box<dyn std::error::Error>>
{
    use serde_json::json;
    use whales::{ReplayEntry, ReplayInput, Venue, replay, replay_research_with_archives};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("impact.control.ndjson");
    let payloads = vec![
        json!({"topic":"publicTrade.BTCUSDT","ts":500,"data":[{"i":"1","T":500,"s":"BTCUSDT","S":"Buy","p":"50","v":"1","seq":1,"BT":false}]}),
        json!({"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1500,"cts":1400,"data":{"s":"BTCUSDT","u":1,"seq":2,"b":[["99","10"]],"a":[["100","9"]]}}),
        json!({"topic":"publicTrade.BTCUSDT","ts":2500,"data":[{"i":"3","T":2100,"s":"BTCUSDT","S":"Buy","p":"100","v":"2","seq":3,"BT":false}]}),
        json!({"topic":"orderbook.50.BTCUSDT","type":"delta","ts":3500,"cts":2600,"data":{"s":"BTCUSDT","u":2,"seq":4,"b":[["99","13"]],"a":[["100","7"]]}}),
        json!({"topic":"publicTrade.BTCUSDT","ts":4500,"data":[{"i":"5","T":2700,"s":"BTCUSDT","S":"Sell","p":"100","v":"3","seq":5,"BT":false}]}),
    ];
    let raw = common::archive_at(
        dir.path(),
        Venue::Bybit,
        "shutdown",
        &payloads,
        OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(500),
    )?;
    let decoded = replay(ReplayInput {
        segments: vec![raw.clone()],
    })?;
    let profile = profile();
    let key = profile.flow.key.clone();
    let origin = Instant::now();
    let session = Uuid::nil();
    let listener = IngestListener::new(Arc::new(IngestHandler::new(
        [(key.clone(), profile.clone())].into(),
    )));
    let mut journal =
        JournalWriter::create_rotating(&path, vec![profile], 1_000_000, 2048, origin)?;
    journal_input(
        &mut journal,
        &listener,
        FeedInput::Begin {
            key: key.clone(),
            session_id: session,
        },
    )?;
    journal_input(
        &mut journal,
        &listener,
        FeedInput::SubscribedAt {
            key: key.clone(),
            session_id: session,
            at: origin,
        },
    )?;
    let mut live = Vec::new();
    for entry in decoded.entries {
        let ReplayEntry::Event { event } = entry else {
            return Err("unexpected gap".into());
        };
        let at = i64::try_from(
            event
                .received_at
                .ok_or("received_at")?
                .unix_timestamp_nanos()
                / 1_000_000,
        )?;
        if at == 4500 {
            let close = journal_input(
                &mut journal,
                &listener,
                FeedInput::Tick {
                    key: key.clone(),
                    session_id: session,
                    at: origin + Duration::from_millis(3800),
                },
            )?;
            live.extend(close.research_observations);
        }
        let result = journal_input(
            &mut journal,
            &listener,
            FeedInput::TimedEvent {
                event,
                at: origin + Duration::from_millis(at as u64),
            },
        )?;
        live.extend(result.research_observations);
    }
    journal_input(
        &mut journal,
        &listener,
        FeedInput::End {
            key,
            session_id: session,
        },
    )?;
    journal.finish()?;
    assert!(path.with_added_extension("000001").is_file());
    assert_eq!(live.len(), 1);
    let impact = live[0]
        .impact
        .as_ref()
        .and_then(|assessment| assessment.impact.as_ref())
        .ok_or("impact")?;
    assert_eq!(impact.ofi, Decimal::from(5));
    let report = replay_research_with_archives(path.clone(), vec![raw])?;
    assert_eq!(report.raw_events_verified, Some(5));
    assert_eq!(report.raw_gaps_observed, Some(0));
    assert_eq!(
        serde_json::to_value(report.observations)?,
        serde_json::to_value(&live)?
    );
    let incompatible = tempfile::tempdir()?;
    let incorrect = common::archive_at(
        incompatible.path(),
        Venue::Bybit,
        "shutdown",
        &payloads[..4],
        OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(500),
    )?;
    assert!(replay_research_with_archives(path, vec![incorrect]).is_err());
    Ok(())
}

#[test]
fn journal_replays_trade_reconnect_without_old_windows() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("recover.ndjson");
    let profile = profile();
    let key = profile.flow.key.clone();
    let origin = Instant::now();
    let old = Uuid::nil();
    let new = Uuid::from_u128(1);
    let listener = IngestListener::new(Arc::new(IngestHandler::new(
        [(key.clone(), profile.clone())].into(),
    )));
    let mut journal = JournalWriter::create(&path, vec![profile], 1_000_000, origin)?;
    let inputs = vec![
        FeedInput::Begin {
            key: key.clone(),
            session_id: old,
        },
        FeedInput::SubscribedAt {
            key: key.clone(),
            session_id: old,
            at: origin,
        },
        event(old, origin, 500, 500, 1, Side::Buy, 50),
        event(old, origin, 1100, 1100, 2, Side::Buy, 200),
        FeedInput::Gap {
            key: key.clone(),
            session_id: old,
            channel: SourceChannel::Trades,
        },
        FeedInput::Begin {
            key: key.clone(),
            session_id: new,
        },
        FeedInput::SubscribedAt {
            key: key.clone(),
            session_id: new,
            at: origin + Duration::from_millis(2000),
        },
        event(new, origin, 2100, 2100, 3, Side::Buy, 200),
        event(new, origin, 2200, 2200, 4, Side::Buy, 200),
        FeedInput::Tick {
            key: key.clone(),
            session_id: new,
            at: origin + Duration::from_millis(3100),
        },
        event(new, origin, 4100, 4100, 5, Side::Buy, 200),
        FeedInput::Tick {
            key: key.clone(),
            session_id: new,
            at: origin + Duration::from_millis(5800),
        },
        FeedInput::End {
            key,
            session_id: new,
        },
    ];
    let mut live = Vec::new();
    for input in inputs {
        live.extend(journal_input(&mut journal, &listener, input)?.research_observations);
    }
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].window_start_ms, 4000);
    journal.finish()?;
    let replay = replay_research(path)?;
    assert_eq!(replay.version, 2);
    assert!(
        replay
            .transitions
            .iter()
            .any(|entry| entry.request_trade_reconnect && entry.session_id == old)
    );
    assert!(
        replay
            .transitions
            .iter()
            .any(|entry| entry.session_id == new
                && entry.trades_quality == whales::Quality::WarmingUp
                && !entry.detectors.net_eligible)
    );
    assert!(
        replay
            .transitions
            .iter()
            .any(|entry| entry.session_id == new && entry.detectors.net_eligible)
    );
    assert_eq!(
        serde_json::to_value(replay.observations)?,
        serde_json::to_value(live)?
    );
    Ok(())
}

#[test]
fn rotation_keeps_the_total_budget_and_never_splits_a_line()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("budget.control.ndjson");
    let origin = Instant::now();
    let mut writer = JournalWriter::create_rotating(&path, vec![], 2500, 1024, origin)?;
    let listener = IngestListener::new(Arc::new(IngestHandler::default()));
    for id in 0..10 {
        let input = FeedInput::Begin {
            key: profile().flow.key,
            session_id: Uuid::from_u128(id),
        };
        if let Err(error) = journal_input(&mut writer, &listener, input) {
            assert!(matches!(error, whales::Error::Capacity));
            break;
        }
    }
    assert!(writer.finish().is_err());
    assert!(path.with_added_extension("000001").exists());
    let mut total = 0;
    for file in std::fs::read_dir(dir.path())? {
        let bytes = std::fs::read(file?.path())?;
        assert!(bytes.len() <= 1024 && bytes.ends_with(b"\n"));
        total += bytes.len();
    }
    assert!((1025..=2500).contains(&total));
    assert!(replay_research(path).is_err());
    Ok(())
}

#[test]
fn legacy_journal_verifies_original_impact_digest() -> Result<(), Box<dyn std::error::Error>> {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/control-v2.ndjson");
    let report = replay_research(path)?;
    let result = serde_json::to_value(report)?;
    assert_eq!(result["observations"][0]["impact"]["impact"]["ofi"], "5");
    assert!(result["observations"][0].get("facts").is_none());
    assert_eq!(
        result["observations"][0]["impact"]["timing"]["source"],
        "bybit_cts"
    );
    Ok(())
}

#[test]
fn named_profiles_share_source_but_keep_independent_windows_and_replay()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("named.ndjson");
    let low = profile();
    let mut high = low.clone();
    high.flow.single = Some(Decimal::from(1000));
    high.flow.net = Some(Decimal::from(1000));
    let key = low.flow.key.clone();
    let origin = Instant::now();
    let session = Uuid::nil();
    let first = Uuid::from_u128(1);
    let second = Uuid::from_u128(2);
    let restart = Uuid::from_u128(3);
    let listener = IngestListener::new(Arc::new(IngestHandler::default()));
    let mut journal = JournalWriter::create(&path, vec![], 1_000_000, origin)?;
    let start =
        |name: &str, config: ResearchProfile, activation_id, ms: i64| FeedInput::ActivateProfile {
            key: key.clone(),
            session_id: session,
            name: name.into(),
            config,
            activation_id,
            at: origin + Duration::from_millis(ms as u64),
            received_ms: ms,
        };
    let stop = |name: &str, activation_id| FeedInput::DeactivateProfile {
        key: key.clone(),
        session_id: session,
        name: name.into(),
        activation_id,
    };
    let tick = |ms| FeedInput::Tick {
        key: key.clone(),
        session_id: session,
        at: origin + Duration::from_millis(ms),
    };
    let mut live = Vec::new();
    for input in [
        FeedInput::Begin {
            key: key.clone(),
            session_id: session,
        },
        FeedInput::SubscribedAt {
            key: key.clone(),
            session_id: session,
            at: origin,
        },
        event(session, origin, 100, 100, 1, Side::Buy, 10000),
        event(session, origin, 1200, 1200, 2, Side::Buy, 10000),
        tick(1200),
        start("low", low.clone(), first, 1300),
        start("high", high.clone(), second, 1300),
        event(session, origin, 1500, 1500, 3, Side::Buy, 10000),
        event(session, origin, 2100, 2100, 4, Side::Buy, 200),
        start("low", low.clone(), first, 1300),
        tick(3800),
        event(session, origin, 4100, 4100, 5, Side::Buy, 2000),
        stop("low", first),
        tick(5800),
        start("low", low.clone(), restart, 5900),
        event(session, origin, 6100, 6100, 6, Side::Buy, 2000),
        event(session, origin, 7100, 7100, 7, Side::Buy, 2000),
        stop("low", first),
        tick(8800),
    ] {
        live.extend(journal_input(&mut journal, &listener, input)?.research_observations);
    }
    let low_obs: Vec<_> = live
        .iter()
        .filter(|o| o.profile_name.as_deref() == Some("low"))
        .collect();
    let high_obs: Vec<_> = live
        .iter()
        .filter(|o| o.profile_name.as_deref() == Some("high"))
        .collect();
    assert_eq!(
        low_obs
            .iter()
            .map(|o| o.window_start_ms)
            .collect::<Vec<_>>(),
        vec![2000, 7000]
    );
    assert_eq!(low_obs[0].activation_id, Some(first));
    assert_eq!(low_obs[1].activation_id, Some(restart));
    assert_ne!(low_obs[0].id, low_obs[1].id);
    assert_eq!(
        high_obs
            .iter()
            .map(|o| o.window_start_ms)
            .collect::<Vec<_>>(),
        vec![4000, 6000, 7000]
    );
    assert_ne!(low_obs[1].id, high_obs[2].id);
    journal.finish()?;
    assert_eq!(
        serde_json::to_value(replay_research(path)?.observations)?,
        serde_json::to_value(live)?
    );
    Ok(())
}

#[test]
fn profile_lifecycle_rejects_stale_conflicting_commands_and_missing_timing()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("lifecycle.ndjson");
    let config = profile();
    let key = config.flow.key.clone();
    let session = Uuid::from_u128(10);
    let next = Uuid::from_u128(11);
    let activation = Uuid::from_u128(1);
    let origin = Instant::now();
    let listener = IngestListener::new(Arc::new(IngestHandler::default()));
    let mut journal = JournalWriter::create(&path, vec![], 1_000_000, origin)?;
    let start =
        |session_id, config: ResearchProfile, activation_id, ms: i64| FeedInput::ActivateProfile {
            key: key.clone(),
            session_id,
            name: "profile".into(),
            config,
            activation_id,
            at: origin + Duration::from_millis(ms as u64),
            received_ms: ms,
        };
    let tick = |session_id, ms| FeedInput::Tick {
        key: key.clone(),
        session_id,
        at: origin + Duration::from_millis(ms),
    };
    assert!(
        journal_input(
            &mut journal,
            &listener,
            start(session, config.clone(), activation, 0)
        )?
        .ignored
    );
    journal_input(
        &mut journal,
        &listener,
        FeedInput::Begin {
            key: key.clone(),
            session_id: session,
        },
    )?;
    journal_input(
        &mut journal,
        &listener,
        FeedInput::SubscribedAt {
            key: key.clone(),
            session_id: session,
            at: origin,
        },
    )?;
    assert!(
        !journal_input(
            &mut journal,
            &listener,
            start(session, config.clone(), activation, 10)
        )?
        .ignored
    );
    let mut invalid = config.clone();
    invalid.flow.step_ms = 250;
    assert!(
        journal_input(
            &mut journal,
            &listener,
            start(session, invalid, Uuid::from_u128(2), 20)
        )?
        .ignored
    );
    let mut changed = config.clone();
    changed.flow.net = Some(Decimal::from(200));
    assert!(
        journal_input(
            &mut journal,
            &listener,
            start(session, changed.clone(), activation, 10)
        )?
        .ignored
    );
    assert!(
        journal_input(
            &mut journal,
            &listener,
            start(next, config.clone(), Uuid::from_u128(2), 20)
        )?
        .ignored
    );
    journal_input(
        &mut journal,
        &listener,
        event(session, origin, 100, 100, 1, Side::Buy, 200),
    )?;
    journal_input(
        &mut journal,
        &listener,
        event(session, origin, 1100, 1100, 2, Side::Buy, 200),
    )?;
    let FeedInput::TimedEvent { event: untimed, .. } =
        event(session, origin, 1500, 1500, 3, Side::Buy, 200)
    else {
        unreachable!()
    };
    let result = journal_input(&mut journal, &listener, FeedInput::Event(untimed))?;
    assert!(!result.named_detectors["profile"].single_eligible);
    assert!(
        journal_input(&mut journal, &listener, tick(session, 2800))?
            .research_observations
            .is_empty()
    );
    let stopped = journal_input(
        &mut journal,
        &listener,
        FeedInput::Gap {
            key: key.clone(),
            session_id: session,
            channel: SourceChannel::All,
        },
    )?;
    assert!(stopped.named_detectors.is_empty());
    assert!(
        journal_input(
            &mut journal,
            &listener,
            start(session, config.clone(), activation, 2900)
        )?
        .ignored
    );
    journal_input(
        &mut journal,
        &listener,
        FeedInput::Begin {
            key: key.clone(),
            session_id: next,
        },
    )?;
    journal_input(
        &mut journal,
        &listener,
        FeedInput::SubscribedAt {
            key: key.clone(),
            session_id: next,
            at: origin + Duration::from_secs(3),
        },
    )?;
    assert!(
        journal_input(
            &mut journal,
            &listener,
            start(next, changed, Uuid::from_u128(2), 3010)
        )?
        .ignored
    );
    assert!(
        !journal_input(
            &mut journal,
            &listener,
            start(next, config, Uuid::from_u128(2), 3010)
        )?
        .ignored
    );
    let status = journal_input(&mut journal, &listener, tick(next, 4000))?;
    assert!(!status.named_detectors["profile"].single_eligible);
    journal.finish()?;
    assert!(replay_research(path)?.observations.is_empty());
    Ok(())
}

#[test]
fn same_socket_subscription_boundary_rewarms_and_rejects_old_frames()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("generation.ndjson");
    let config = profile();
    let key = config.flow.key.clone();
    let origin = Instant::now();
    let session = Uuid::from_u128(10);
    let listener = IngestListener::new(Arc::new(IngestHandler::default()));
    let mut journal = JournalWriter::create(&path, vec![], 1_000_000, origin)?;
    let boundary = |subscribe, seq, ms: u64| FeedInput::SubscriptionBoundary {
        key: key.clone(),
        session_id: session,
        request_id: Uuid::from_u128(seq as u128),
        subscribe,
        frame_sequence: seq,
        received_at: OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(ms as i64),
        at: origin + Duration::from_millis(ms),
    };
    let tick = |ms| FeedInput::Tick {
        key: key.clone(),
        session_id: session,
        at: origin + Duration::from_millis(ms),
    };
    let start = |id, ms: i64| FeedInput::ActivateProfile {
        key: key.clone(),
        session_id: session,
        name: "flow".into(),
        config: config.clone(),
        activation_id: Uuid::from_u128(id),
        at: origin + Duration::from_millis(ms as u64),
        received_ms: ms,
    };
    assert_eq!(
        journal_input(&mut journal, &listener, boundary(true, 10, 0))?.trades_quality,
        whales::Quality::WarmingUp
    );
    journal_input(&mut journal, &listener, start(1, 1))?;
    assert!(
        journal_input(
            &mut journal,
            &listener,
            event(session, origin, 50, 50, 9, Side::Buy, 10000)
        )?
        .ignored
    );
    assert_eq!(
        journal_input(
            &mut journal,
            &listener,
            event(session, origin, 100, 100, 11, Side::Buy, 10000)
        )?
        .trades_quality,
        whales::Quality::WarmingUp
    );
    journal_input(
        &mut journal,
        &listener,
        event(session, origin, 1100, 1100, 12, Side::Buy, 10000),
    )?;
    assert_eq!(
        journal_input(&mut journal, &listener, tick(1200))?.trades_quality,
        whales::Quality::Ready
    );
    journal_input(
        &mut journal,
        &listener,
        event(session, origin, 2100, 2100, 13, Side::Buy, 10000),
    )?;
    assert!(
        journal_input(&mut journal, &listener, boundary(false, 14, 2200))?
            .named_detectors
            .is_empty()
    );
    assert!(
        journal_input(
            &mut journal,
            &listener,
            event(session, origin, 2300, 2300, 15, Side::Buy, 10000)
        )?
        .ignored
    );
    let next = journal_input(&mut journal, &listener, boundary(true, 20, 2400))?;
    assert!(next.transport_ready);
    assert_eq!(next.trades_quality, whales::Quality::WarmingUp);
    assert!(next.book.is_none() && next.ticker.is_none());
    assert!(journal_input(&mut journal, &listener, boundary(false, 14, 2450))?.ignored);
    journal_input(&mut journal, &listener, start(2, 2500))?;
    assert!(
        journal_input(
            &mut journal,
            &listener,
            event(session, origin, 2600, 2600, 13, Side::Buy, 10000)
        )?
        .ignored
    );
    journal_input(
        &mut journal,
        &listener,
        event(session, origin, 2700, 2700, 21, Side::Buy, 10000),
    )?;
    assert_eq!(
        journal_input(&mut journal, &listener, tick(3800))?.trades_quality,
        whales::Quality::WarmingUp
    );
    journal_input(
        &mut journal,
        &listener,
        event(session, origin, 3900, 3900, 22, Side::Buy, 10000),
    )?;
    assert_eq!(
        journal_input(&mut journal, &listener, tick(4000))?.trades_quality,
        whales::Quality::Ready
    );
    journal_input(
        &mut journal,
        &listener,
        event(session, origin, 4100, 4100, 23, Side::Buy, 200),
    )?;
    let observation = journal_input(&mut journal, &listener, tick(5800))?.research_observations;
    assert_eq!(observation.len(), 1);
    assert_eq!(observation[0].window_start_ms, 4000);
    assert_eq!(observation[0].activation_id, Some(Uuid::from_u128(2)));
    let facts = observation[0].facts.as_ref().expect("new generation facts");
    assert_eq!(facts.window.trade_count, 1);
    assert_eq!(facts.window.buy_notional, Decimal::from(200));
    assert_eq!(
        facts.sources[0].last_successful_frame,
        Some(OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(4100))
    );

    journal.finish()?;
    assert_eq!(
        serde_json::to_value(replay_research(path)?.observations)?,
        serde_json::to_value(observation)?
    );
    Ok(())
}

#[test]
fn decision_facts_freeze_admitted_executions_and_profile_at_window_close()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("facts.ndjson");
    let low = profile();
    let mut high = low.clone();
    high.flow.single = Some(Decimal::from(300));
    high.flow.net = Some(Decimal::from(600));
    let key = low.flow.key.clone();
    let origin = Instant::now();
    let session = Uuid::from_u128(42);
    let listener = IngestListener::new(Arc::new(IngestHandler::default()));
    let mut journal = JournalWriter::create(&path, vec![], 1_000_000, origin)?;
    let start = |name: &str, config: ResearchProfile, id: u128| FeedInput::ActivateProfile {
        key: key.clone(),
        session_id: session,
        name: name.into(),
        config,
        activation_id: Uuid::from_u128(id),
        at: origin + Duration::from_millis(1300),
        received_ms: 1300,
    };
    let tick = |ms| FeedInput::Tick {
        key: key.clone(),
        session_id: session,
        at: origin + Duration::from_millis(ms),
    };
    let trade = |at, executed, id, side, price, qty, block, frame, index| {
        let mut input = event(session, origin, at, executed, id, side, price);
        if let FeedInput::TimedEvent { event, .. } = &mut input {
            event.frame_sequence = frame;
            event.event_index = index;
            event.received_at = event
                .received_at
                .map(|at| at + time::Duration::nanoseconds(123456));
            if let MarketData::Trade(t) = &mut event.data {
                t.qty = Decimal::from(qty);
                t.block_trade = block;
            }
        }
        input
    };
    for input in [
        FeedInput::Begin {
            key: key.clone(),
            session_id: session,
        },
        FeedInput::SubscribedAt {
            key: key.clone(),
            session_id: session,
            at: origin,
        },
        event(session, origin, 100, 100, 1, Side::Buy, 1),
        event(session, origin, 1200, 1200, 2, Side::Buy, 1),
        tick(1200),
        start("low", low.clone(), 1),
        start("high", high.clone(), 2),
        tick(1400),
        trade(2100, 2100, 3, Side::Buy, 100, 2u64, Some(false), 3, 0),
        trade(2100, 2100, 4, Side::Sell, 80, 1u64, Some(false), 3, 1),
        trade(2200, 2200, 5, Side::Buy, 150, 2u64, Some(false), 4, 0),
        trade(2300, 2300, 6, Side::Buy, 300, 1u64, Some(false), 5, 0),
        trade(2400, 2400, 7, Side::Buy, 9999, 1u64, Some(true), 6, 0),
        trade(2500, 2200, 5, Side::Buy, 150, 2u64, Some(false), 7, 0),
    ] {
        assert!(
            journal_input(&mut journal, &listener, input)?
                .research_observations
                .is_empty()
        );
    }
    let live = journal_input(&mut journal, &listener, tick(3800))?.research_observations;
    assert_eq!(live.len(), 2);
    for o in &live {
        let value = serde_json::to_value(o)?;
        let facts = &value["facts"];
        assert_eq!(facts["window"]["buy_notional"], "800");
        assert_eq!(facts["window"]["sell_notional"], "80");
        assert_eq!(facts["window"]["trade_count"], 4);
        assert_eq!(facts["window"]["net_notional"], "720");
        assert_eq!(facts["window"]["largest_notional"], "300");
        assert_eq!(facts["window"]["largest_trade_received_ms"], 2200);
        assert_eq!(facts["window"]["last_included_received_ms"], 2300);
        assert_eq!(
            facts["window"]["largest_trade_received_at"],
            serde_json::to_value(
                OffsetDateTime::UNIX_EPOCH
                    + time::Duration::milliseconds(2200)
                    + time::Duration::nanoseconds(123456)
            )?
        );
        assert_eq!(
            facts["window"]["last_included_received_at"],
            serde_json::to_value(
                OffsetDateTime::UNIX_EPOCH
                    + time::Duration::milliseconds(2300)
                    + time::Duration::nanoseconds(123456)
            )?
        );
        assert_eq!(
            facts["decision_at"],
            serde_json::to_value(
                OffsetDateTime::UNIX_EPOCH
                    + time::Duration::milliseconds(3800)
                    + time::Duration::nanoseconds(123456)
            )?
        );

        assert_eq!(facts["window"]["complete"], true);
        assert_eq!(facts["window"]["pressure_known"], true);
        let source = facts["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["channel"] == "trades")
            .unwrap();
        assert_eq!(source["quality"], "ready");
        assert_eq!(
            source["last_successful_frame"],
            serde_json::to_value(
                OffsetDateTime::UNIX_EPOCH
                    + time::Duration::milliseconds(2400)
                    + time::Duration::nanoseconds(123456)
            )?
        );
        let book = facts["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["channel"] == "book")
            .unwrap();
        assert!(book["last_successful_frame"].is_null());

        assert_eq!(facts["window"]["closed_at_ms"], 3800);
        assert_eq!(facts["window"]["largest_trade"]["id"], "5");
        assert_eq!(facts["window"]["largest_trade"]["price"], "150");
        assert_eq!(facts["window"]["largest_trade"]["qty"], "2");
        assert_eq!(facts["window"]["largest_trade"]["executed_at_ms"], 2200);
        assert_eq!(facts["window"]["largest_trade"]["block_trade"], false);
        assert_eq!(
            facts["profile"],
            serde_json::to_value(if o.profile_name.as_deref() == Some("low") {
                &low
            } else {
                &high
            })?
        );
        assert_eq!(value["block_notional"], "9999");
    }
    let late = journal_input(
        &mut journal,
        &listener,
        trade(3900, 2600, 8, Side::Sell, 999, 1u64, Some(false), 8, 0),
    )?;
    assert!(late.research_late_trade);
    assert!(late.research_observations.is_empty());
    journal_input(
        &mut journal,
        &listener,
        trade(4100, 4100, 9, Side::Buy, 2000, 1u64, None, 9, 0),
    )?;
    journal_input(
        &mut journal,
        &listener,
        trade(4200, 4200, 10, Side::Buy, 400, 1u64, Some(false), 10, 0),
    )?;
    let unknown = journal_input(&mut journal, &listener, tick(5800))?.research_observations;
    assert_eq!(unknown.len(), 2);
    for o in &unknown {
        assert!(o.signals.is_empty());
        let value = serde_json::to_value(o)?;
        assert_eq!(value["facts"]["window"]["pressure_known"], false);
        assert_eq!(value["facts"]["window"]["buy_notional"], "400");
        assert_eq!(value["facts"]["window"]["trade_count"], 1);
    }
    journal.finish()?;
    let mut expected = live;
    expected.extend(unknown);
    assert_eq!(
        serde_json::to_value(replay_research(path)?.observations)?,
        serde_json::to_value(expected)?
    );
    Ok(())
}

#[test]
fn previous_engine_does_not_invent_new_decision_facts() -> Result<(), Box<dyn std::error::Error>> {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/control-v2.1.ndjson");
    let report = replay_research(path)?;
    assert_eq!(report.records, 8);
    assert_eq!(report.observations.len(), 1);
    assert!(report.observations[0].facts.is_none());
    assert_eq!(report.observations[0].signals[0].available_at_ms, 2800);
    assert!(
        serde_json::to_value(&report.observations[0])?
            .get("facts")
            .is_none()
    );
    Ok(())
}

#[test]
fn facts_engine_preserves_original_digest_without_new_exact_times()
-> Result<(), Box<dyn std::error::Error>> {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/control-v2.2.ndjson");
    let report = replay_research(path)?;
    assert_eq!(report.records, 8);
    assert_eq!(report.observations.len(), 1);
    let facts = report.observations[0].facts.as_ref().unwrap();
    assert_eq!(facts.window.last_included_received_ms, Some(1100));
    assert!(facts.window.last_included_received_at.is_none());
    assert!(facts.window.largest_trade_received_at.is_none());
    assert!(facts.decision_at.is_none());
    Ok(())
}
