use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use whales::{
    FlowProfile, InstrumentKey, JournalWriter, MarketKind, MarketVenue, RecorderConfig,
    ResearchProfile, Venue, replay_research, replay_research_with_archives,
    subscriptions::{
        ApplicationNotice, Declaration, Principal, ProfileCatalog, PutRequest,
        run_bybit_application,
    },
};

fn declaration(previous: Option<&Declaration>, id: &str, rev: u64, enabled: bool) -> Declaration {
    let request:PutRequest=serde_json::from_value(json!({"expected_revision":rev,"spec":{"enabled":enabled,"venue":"bybit","market":"linear","symbols":["BTCUSDT"],"profile":"flow","events":["observation.flow_burst.v1"],"required_quality":"complete","max_age_ms":2000}})).unwrap();
    Declaration::next(
        previous,
        &Principal::new(id.into(), false).unwrap(),
        id,
        rev,
        request.spec,
    )
    .unwrap()
}

async fn candidates(rx: &mut mpsc::Receiver<ApplicationNotice>, expected: &[(&str, u64)]) {
    timeout(Duration::from_secs(3), async {
        while let Some(notice) = rx.recv().await {
            if let ApplicationNotice::Candidates(rows) = notice
                && rows
                    .iter()
                    .map(|(id, rev)| (id.as_str(), *rev))
                    .collect::<Vec<_>>()
                    == expected
            {
                return;
            }
        }
        panic!("application output closed");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn automatic_runtime_reconciles_real_ws_and_resubscribe_generation()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let key = InstrumentKey {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: "BTCUSDT".into(),
    };
    let mut now_ms = i64::try_from(
        time::OffsetDateTime::now_utc()
            .unix_timestamp_nanos()
            .div_euclid(1_000_000),
    )?;
    if 86_400_000 - now_ms.rem_euclid(86_400_000) < 10_000 {
        tokio::time::sleep(Duration::from_millis(
            (86_400_000 - now_ms.rem_euclid(86_400_000)) as u64 + 100,
        ))
        .await;
        now_ms = i64::try_from(
            time::OffsetDateTime::now_utc()
                .unix_timestamp_nanos()
                .div_euclid(1_000_000),
        )?;
    }
    let trained = now_ms.div_euclid(86_400_000) * 86_400_000;
    let catalog = ProfileCatalog::new(vec![(
        "flow".into(),
        ResearchProfile {
            flow: FlowProfile {
                key,
                duration_ms: 1000,
                step_ms: 1000,
                trained_until_ms: trained,
                available_at_ms: trained,
                single: None,
                net: Some(Decimal::ONE),
            },
            tick_size: None,
        },
    )])?;
    let journal_path = dir.path().join("runtime.control.ndjson");
    let journal =
        JournalWriter::create_rotating(&journal_path, vec![], 1_000_000, 4096, Instant::now())?;
    let (snapshot_tx, snapshots) = mpsc::channel(8);
    let (notices, mut rx) = mpsc::channel(64);
    let task = tokio::spawn(run_bybit_application(
        config, catalog, snapshots, journal, notices,
    ));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let one = declaration(None, "one", 0, true);
    let two = declaration(None, "two", 0, true);
    snapshot_tx.send(vec![one.clone(), two.clone()]).await?;
    let wire: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(wire["op"], "subscribe");
    assert!(
        timeout(Duration::from_millis(100), rx.recv())
            .await
            .is_err()
    );
    socket
        .send(Message::text(include_str!("fixtures/bybit-trade.json")))
        .await?;
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    candidates(&mut rx, &[("one", 1), ("two", 1)]).await;
    let wall = || (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
    let trade = |id: &str, ms: i64| json!({"i":id,"T":ms,"s":"BTCUSDT","S":"Buy","p":"100","v":"1","BT":false});
    let warmup_ms = wall();
    socket.send(Message::text(json!({"topic":"publicTrade.BTCUSDT","ts":warmup_ms,"data":[trade("warmup1",warmup_ms),trade("warmup2",warmup_ms)]}).to_string())).await?;
    tokio::time::sleep(Duration::from_millis(3100)).await;
    let fresh_ms = wall();
    socket.send(Message::text(json!({"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":fresh_ms,"cts":fresh_ms,"data":{"s":"BTCUSDT","u":1,"seq":1,"b":[["99","1"]],"a":[["100","2"]]}}).to_string())).await?;
    socket.send(Message::text(json!({"topic":"tickers.BTCUSDT","type":"snapshot","ts":fresh_ms,"cs":1,"data":{"symbol":"BTCUSDT","markPrice":"100"}}).to_string())).await?;
    socket
        .send(Message::text(
            json!({"topic":"publicTrade.BTCUSDT","ts":fresh_ms,"data":[trade("fresh",fresh_ms)]})
                .to_string(),
        ))
        .await?;
    let observation = timeout(Duration::from_secs(4), async {
        while let Some(notice) = rx.recv().await {
            if let ApplicationNotice::Research(observation) = notice {
                return observation;
            }
        }
        panic!("no actual observation");
    })
    .await?;
    assert_eq!(observation.profile_name.as_deref(), Some("flow"));
    assert_eq!(
        observation.window_start_ms,
        fresh_ms.div_euclid(1000) * 1000
    );
    snapshot_tx.send(vec![one.clone(), two.clone()]).await?;
    assert!(
        timeout(Duration::from_millis(100), socket.next())
            .await
            .is_err()
    );
    let one_off = declaration(Some(&one), "one", 1, false);
    snapshot_tx.send(vec![one_off.clone(), two.clone()]).await?;
    candidates(&mut rx, &[("one", 2), ("two", 1)]).await;
    assert!(
        timeout(Duration::from_millis(100), socket.next())
            .await
            .is_err()
    );
    let two_off = declaration(Some(&two), "two", 1, false);
    snapshot_tx
        .send(vec![one_off.clone(), two_off.clone()])
        .await?;
    let wire2: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(wire2["op"], "unsubscribe");
    socket
        .send(Message::text(include_str!("fixtures/bybit-trade.json")))
        .await?;
    socket
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":wire2["req_id"]}).to_string(),
        ))
        .await?;
    candidates(&mut rx, &[("one", 2), ("two", 2)]).await;
    socket
        .send(Message::text(include_str!("fixtures/bybit-trade.json")))
        .await?;
    // A repeated ACK for the completed unsubscribe is stale.
    socket
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":wire2["req_id"]}).to_string(),
        ))
        .await?;
    let one_on = declaration(Some(&one_off), "one", 2, true);
    snapshot_tx.send(vec![one_on, two_off]).await?;
    let wire3: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(wire3["op"], "subscribe");
    assert_ne!(wire3["req_id"], wire["req_id"]);
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":wire3["req_id"]}).to_string(),
        ))
        .await?;
    candidates(&mut rx, &[("one", 3), ("two", 2)]).await;
    let warmup_ms = wall();
    socket.send(Message::text(json!({"topic":"publicTrade.BTCUSDT","ts":warmup_ms,"data":[trade("warmup3",warmup_ms),trade("warmup4",warmup_ms)]}).to_string())).await?;
    tokio::time::sleep(Duration::from_millis(3100)).await;
    let second_ms = wall();
    socket.send(Message::text(json!({"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":second_ms,"cts":second_ms,"data":{"s":"BTCUSDT","u":1,"seq":1,"b":[["99","1"]],"a":[["100","2"]]}}).to_string())).await?;
    socket.send(Message::text(json!({"topic":"tickers.BTCUSDT","type":"snapshot","ts":second_ms,"cs":1,"data":{"symbol":"BTCUSDT","markPrice":"100"}}).to_string())).await?;
    socket.send(Message::text(json!({"topic":"publicTrade.BTCUSDT","ts":second_ms,"data":[trade("second",second_ms)]}).to_string())).await?;
    let second = timeout(Duration::from_secs(4), async {
        while let Some(notice) = rx.recv().await {
            if let ApplicationNotice::Research(observation) = notice {
                return observation;
            }
        }
        panic!("no observation for second generation");
    })
    .await?;
    assert_ne!(second.id, observation.id);
    assert_ne!(second.activation_id, observation.activation_id);

    socket
        .send(Message::text(json!({"op":"pong"}).to_string()))
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown_tx.send(true)?;
    task.await??;
    let mut parts = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("runtime.control.ndjson")
        })
        .collect::<Vec<_>>();
    parts.sort();
    assert!(parts.len() > 1);
    let mut journal_bytes = Vec::new();
    for part in parts {
        journal_bytes.extend(std::fs::read(part)?);
    }
    let journal_rows: Vec<Value> = std::str::from_utf8(&journal_bytes)?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let segments = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "zst"))
        .collect::<Vec<_>>();
    let mut frames = segments
        .iter()
        .map(|p| whales::read_segment(p))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let commands: Vec<_> = journal_rows
        .iter()
        .filter_map(|row| {
            let input = &row["data"]["input"];
            (input["kind"] == "transport_command").then_some(input)
        })
        .collect();
    assert_eq!(
        commands.len(),
        6,
        "every queued and physically sent command must be journaled"
    );
    for (pair, wire) in commands.as_chunks::<2>().0.iter().zip([wire, wire2, wire3]) {
        assert_eq!(pair[0]["sent"], false);
        assert_eq!(pair[1]["sent"], true);
        assert_eq!(pair[0]["request_id"], pair[1]["request_id"]);
        assert_eq!(
            serde_json::from_str::<Value>(pair[1]["payload"].as_str().unwrap())?,
            wire
        );
        assert!(pair[0]["after_frame"].as_u64() <= pair[1]["after_frame"].as_u64());
        let ack = journal_rows
            .iter()
            .find(|row| {
                row["data"]["input"]["kind"] == "subscription_boundary"
                    && row["data"]["input"]["request_id"] == pair[1]["request_id"]
            })
            .unwrap();
        assert!(ack["data"]["input"]["frame_sequence"].as_u64() > pair[1]["after_frame"].as_u64());
        assert!(ack["data"]["input"]["offset_ns"].as_u64() >= pair[1]["offset_ns"].as_u64());
        let boundary = &ack["data"]["input"];
        let raw = frames
            .iter()
            .find(|frame| Some(frame.sequence) == boundary["frame_sequence"].as_u64())
            .unwrap();
        let response: Value = serde_json::from_str(&raw.payload)?;
        assert_eq!(response["req_id"], wire["req_id"]);
        assert_eq!(response["op"], wire["op"]);
        assert_eq!(response["success"], true);
        assert_eq!(
            serde_json::to_value(raw.session_id)?,
            boundary["session_id"]
        );
        assert_eq!(
            serde_json::to_value(raw.received_at)?,
            boundary["received_at"]
        );
    }
    let verified = replay_research_with_archives(journal_path.clone(), segments.clone())?;
    assert_eq!(verified.raw_events_verified, Some(10));
    assert_eq!(verified.raw_gaps_observed, Some(0));
    assert_eq!(
        serde_json::to_value(&verified.observations)?,
        serde_json::to_value([observation.as_ref(), second.as_ref()])?
    );
    assert_eq!(
        verified.dynamic_raw_frames_verified,
        Some(frames.len() as u64)
    );
    assert_eq!(verified.dynamic_raw_acks_verified, Some(3));
    assert_eq!(frames.len(), 16);
    let index = serde_json::to_value(&verified)?["verified_evidence"].clone();
    assert_eq!(
        index["session_id"],
        serde_json::to_value(frames[0].session_id)?
    );
    assert_eq!(index["journal_key"], "live/runtime.control.ndjson");
    let entries = index["observations"]
        .as_array()
        .expect("verified observation index");
    assert_eq!(entries.len(), 2);
    let evidence = &entries[0];
    assert_eq!(evidence["observation_id"], observation.id);
    assert_eq!(
        evidence["activation_id"],
        serde_json::to_value(observation.activation_id)?
    );
    assert_eq!(evidence["profile_name"], "flow");
    assert_eq!(evidence["raw_first_frame"], 1);
    assert_eq!(evidence["generation_first_frame"], 2);
    assert_eq!(evidence["raw_last_frame"], 6);
    let second_evidence = &entries[1];
    assert_eq!(second_evidence["observation_id"], second.id);
    assert_eq!(
        second_evidence["activation_id"],
        serde_json::to_value(second.activation_id)?
    );
    assert_eq!(second_evidence["generation_first_frame"], 11);
    assert_eq!(second_evidence["raw_first_frame"], 1);
    assert_eq!(second_evidence["raw_last_frame"], 15);
    assert_ne!(evidence["generation_id"], second_evidence["generation_id"]);
    assert_eq!(
        index["journal_sha256"],
        hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&journal_bytes))
    );
    let segment = &index["segments"][0];
    assert_eq!(
        segment["sha256"],
        hex::encode(<sha2::Sha256 as sha2::Digest>::digest(std::fs::read(
            &segments[0]
        )?))
    );
    assert_eq!(segment["first_frame"], 1);
    assert_eq!(segment["last_frame"], 16);

    let decision = evidence["decision_sequence"].as_u64().unwrap();
    let row = &journal_rows[decision as usize];
    assert_eq!(row["data"]["sha256"], evidence["decision_sha256"]);
    assert_eq!(row["data"]["result_sha256"], evidence["result_sha256"]);
    let activation = &journal_rows[evidence["activation_sequence"].as_u64().unwrap() as usize];
    assert_eq!(
        activation["data"]["input"]["activation_id"],
        evidence["activation_id"]
    );
    assert_eq!(activation["data"]["input"]["config"], evidence["profile"]);
    assert_eq!(index["segments"].as_array().unwrap().len(), segments.len());
    assert_eq!(
        index["raw_session_sha256"],
        journal_rows
            .iter()
            .find(|row| row["data"]["input"]["kind"] == "transport_closed")
            .unwrap()["data"]["input"]["frames_sha256"]
    );

    let copies = tempfile::tempdir()?;
    let split = frames.len() / 2;
    let prefix = write_archive_fixture(
        copies.path().join("prefix.zst"),
        &frames[..split],
        "rotation",
    )?;
    let suffix = write_archive_fixture(
        copies.path().join("suffix.zst"),
        &frames[split..],
        "shutdown",
    )?;
    let rotated =
        replay_research_with_archives(journal_path.clone(), vec![prefix.clone(), suffix.clone()])?;
    assert_eq!(rotated.final_sha256, verified.final_sha256);
    let rotated_index = serde_json::to_value(&rotated)?["verified_evidence"].clone();
    assert_eq!(rotated_index["observations"], index["observations"]);
    assert_eq!(
        rotated_index["raw_session_sha256"],
        index["raw_session_sha256"]
    );
    assert_eq!(rotated_index["segments"].as_array().unwrap().len(), 2);
    let collision_dir = tempfile::tempdir()?;
    let collision = write_archive_fixture(
        collision_dir.path().join("prefix.zst"),
        &frames[split..],
        "shutdown",
    )?;
    assert!(
        replay_research_with_archives(journal_path.clone(), vec![prefix.clone(), collision])
            .is_err()
    );

    assert_eq!(
        rotated.dynamic_raw_frames_verified,
        verified.dynamic_raw_frames_verified
    );
    assert!(
        replay_research_with_archives(journal_path.clone(), vec![suffix.clone(), prefix.clone()])
            .is_err()
    );
    assert!(replay_research_with_archives(journal_path.clone(), vec![suffix]).is_err());
    assert!(
        replay_research_with_archives(journal_path.clone(), vec![prefix.clone(), prefix]).is_err()
    );
    // Re-hashing a tail that omits only the last ignored pong must not appear complete.
    assert_eq!(
        serde_json::from_str::<Value>(&frames.last().unwrap().payload)?["op"],
        "pong"
    );
    let shortened = write_archive_fixture(
        copies.path().join("short.zst"),
        &frames[..frames.len() - 1],
        "shutdown",
    )?;
    assert!(replay_research_with_archives(journal_path.clone(), vec![shortened]).is_err());
    // A re-hashed change to a discarded frame must also be detected.
    let original = frames[0].payload.clone();
    let mut changed: Value = serde_json::from_str(&original)?;
    changed["data"][0]["p"] = json!("99999");
    frames[0].payload = changed.to_string();
    let changed_archive = write_archive_fixture(
        copies.path().join("discarded-changed.zst"),
        &frames,
        "shutdown",
    )?;
    assert!(
        replay_research_with_archives(journal_path.clone(), vec![changed_archive]).is_err(),
        "discarded data must be bound to the journal"
    );
    frames[0].payload = original;
    // A valid compressed file and hash are insufficient if the actual ACK disagrees.
    let raw_ack = frames
        .iter_mut()
        .find(|frame| {
            serde_json::from_str::<Value>(&frame.payload).is_ok_and(|v| v["op"] == "subscribe")
        })
        .unwrap();
    let mut wrong: Value = serde_json::from_str(&raw_ack.payload)?;
    wrong["success"] = json!(false);
    raw_ack.payload = wrong.to_string();
    let forged = write_archive_fixture(copies.path().join("wrong-ack.zst"), &frames, "shutdown")?;
    assert!(replay_research_with_archives(journal_path.clone(), vec![forged]).is_err());
    let replay = replay_research(journal_path)?;
    assert_eq!(replay.transport_commands_sent, Some(3));
    assert_eq!(replay.transport_commands_acknowledged, Some(3));
    assert!(replay.raw_events_verified.is_none());
    assert!(serde_json::to_value(&replay)?["verified_evidence"].is_null());
    assert_eq!(
        serde_json::to_value(&replay.observations)?,
        serde_json::to_value([observation, second])?
    );
    assert!(
        replay
            .transitions
            .iter()
            .filter(|row| row.transport_ready && row.trades_quality == whales::Quality::WarmingUp)
            .count()
            >= 2
    );
    assert!(
        replay
            .transitions
            .last()
            .is_some_and(|row| !row.transport_ready)
    );
    Ok(())
}

#[tokio::test]
async fn rejected_ack_never_produces_a_candidate_or_a_closed_control_journal()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let catalog = ProfileCatalog::new(vec![(
        "flow".into(),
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
                single: None,
                net: Some(Decimal::ONE),
            },
            tick_size: None,
        },
    )])?;
    let path = dir.path().join("failed.ndjson");
    let journal = JournalWriter::create(&path, vec![], 1_000_000, Instant::now())?;
    let (snap_tx, snapshots) = mpsc::channel(8);
    let (notices, mut rx) = mpsc::channel(8);
    let task = tokio::spawn(run_bybit_application(
        config, catalog, snapshots, journal, notices,
    ));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    snap_tx
        .send(vec![declaration(None, "one", 0, true)])
        .await?;
    let wire: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(wire["op"], "subscribe");
    socket
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    assert!(timeout(Duration::from_secs(3), task).await??.is_err());
    assert!(rx.try_recv().is_err());
    let failed_journal = std::fs::read_to_string(&path)?;
    assert!(
        failed_journal
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|row| row["data"]["input"]["kind"] == "transport_command"
                && row["data"]["input"]["sent"] == true)
    );
    assert!(replay_research(path).is_err());
    let segments = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|p| p.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "zst"))
        .collect::<Vec<_>>();
    assert_eq!(segments.len(), 1);
    assert_eq!(whales::read_segment(&segments[0])?.len(), 1);
    Ok(())
}

fn runtime_catalog() -> ProfileCatalog {
    let trained = (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
    let trained = trained.div_euclid(86_400_000) * 86_400_000;
    ProfileCatalog::new(vec![(
        "flow".into(),
        ResearchProfile {
            flow: FlowProfile {
                key: InstrumentKey {
                    venue: MarketVenue::Bybit,
                    market: MarketKind::LinearPerpetual,
                    symbol: "BTCUSDT".into(),
                },
                duration_ms: 1000,
                step_ms: 1000,
                trained_until_ms: trained,
                available_at_ms: trained,
                single: None,
                net: Some(Decimal::ONE),
            },
            tick_size: None,
        },
    )])
    .unwrap()
}

#[tokio::test]
async fn bybit_runtime_does_not_confirm_disabled_foreign_venue()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let journal = JournalWriter::create(
        &dir.path().join("foreign.ndjson"),
        vec![],
        1_000_000,
        Instant::now(),
    )?;
    let (tx, snapshots) = mpsc::channel(8);
    let (notices, mut rx) = mpsc::channel(8);
    let task = tokio::spawn(run_bybit_application(
        config,
        runtime_catalog(),
        snapshots,
        journal,
        notices,
    ));
    let _socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let request: PutRequest = serde_json::from_value(
        json!({"expected_revision":0,"spec":{"enabled":false,"venue":"binance","market":"linear","symbols":["BTCUSDT"],"profile":"flow","events":["observation.flow_burst.v1"],"required_quality":"complete","max_age_ms":2000}}),
    )?;
    let foreign = Declaration::next(
        None,
        &Principal::new("foreign".into(), false)?,
        "foreign",
        0,
        request.spec,
    )?;
    tx.send(vec![foreign]).await?;
    assert!(
        timeout(Duration::from_millis(300), rx.recv())
            .await
            .is_err(),
        "Bybit cannot confirm another venue's disabled declaration"
    );
    shutdown_tx.send(true)?;
    task.await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires fresh explicitly configured disposable local Postgres database"]
async fn database_polling_confirms_only_after_real_application_and_stops_on_loss()
-> Result<(), Box<dyn std::error::Error>> {
    use deadpool_postgres::{Manager, Pool, Runtime};
    use std::{str::FromStr, sync::Arc};
    use tokio_postgres::{Config, NoTls, config::Host};
    use whales::subscriptions::{
        Command, GetFetcher, GetQuery, PostgresApplicationRepository,
        PostgresSubscriptionRepository, Repository as SubscriptionRepository, SetHandler,
        run_bybit_application_with_repository,
    };

    let owner = Config::from_str(&std::env::var("WHALES_TEST_PG_DSN")?)?;
    let app = Config::from_str(&std::env::var("WHALES_TEST_PG_APP_DSN")?)?;
    for cfg in [&owner, &app] {
        assert!(
            cfg.get_dbname()
                .is_some_and(|db| db.starts_with("whales_test_"))
        );
        assert!(matches!(cfg.get_hosts(), [Host::Tcp(s)] if s=="127.0.0.1"));
        assert!(cfg.get_hostaddrs().is_empty());
        assert_eq!(cfg.get_ports().len(), 1);
    }
    assert!(matches!(
        owner.get_user(),
        Some("whales_owner" | "test_owner")
    ));
    assert_eq!(app.get_user(), Some("whales_app"));
    assert_eq!(owner.get_dbname(), app.get_dbname());
    assert_eq!(owner.get_ports(), app.get_ports());
    let pool = |cfg| {
        Pool::builder(Manager::new(cfg, NoTls))
            .max_size(4)
            .runtime(Runtime::Tokio1)
            .build()
            .unwrap()
    };
    let owner_pool = pool(owner);
    let db = owner_pool.get().await?;
    assert_eq!(
        db.query_one("SELECT count(*) FROM whales.subscriptions", &[])
            .await?
            .get::<_, i64>(0),
        0
    );
    db.batch_execute("CREATE ROLE whales_apply LOGIN PASSWORD 'local-apply' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION").await?;
    db.batch_execute(include_str!(
        "../migrations/004_subscription_application.sql"
    ))
    .await?;
    db.batch_execute(include_str!("../migrations/006_runtime_watermark.sql"))
        .await?;
    let mut apply = app.clone();
    apply.user("whales_apply").password("local-apply");
    let apply_pool = pool(apply);
    let repository = Arc::new(PostgresApplicationRepository::new(apply_pool.clone()));
    let app_pool = pool(app);
    let api = PostgresSubscriptionRepository::new(app_pool.clone());
    let set = SetHandler::new(&api);
    let get = GetFetcher::new(&api);
    let query = |id: &str, revision| GetQuery {
        principal: Principal::new(id.into(), false).unwrap(),
        id: id.into(),
        revision,
    };
    let create = |id: &str, enabled: bool| {
        let request: PutRequest = serde_json::from_value(json!({"expected_revision":0,"spec":{"enabled":enabled,"venue":"bybit","market":"linear","symbols":["BTCUSDT"],"profile":"flow","events":["observation.flow_burst.v1","observation.large_trade.v1"],"required_quality":"complete","max_age_ms":10000}})).unwrap();
        Command {
            principal: Principal::new(id.into(), false).unwrap(),
            id: id.into(),
            expected_revision: 0,
            spec: request.spec,
        }
    };
    let one = set.handle(create("one", true)).await?;
    let two = set.handle(create("two", true)).await?;
    let mut foreign = create("foreign", false);
    foreign.spec.venue = MarketVenue::Binance;
    set.handle(foreign).await?;

    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let path = dir.path().join("db.control.ndjson");
    let journal =
        JournalWriter::create_rotating(&path, vec![], 1_000_000, 1_000_000, Instant::now())?;
    let key = InstrumentKey {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: "BTCUSDT".into(),
    };
    let mut profile = runtime_catalog().get(&key, "flow").unwrap().clone();
    profile.flow.single = Some(Decimal::ONE);
    let catalog = ProfileCatalog::new(vec![("flow".into(), profile)])?;
    let (notices, mut rx) = mpsc::channel(16);
    let task = tokio::spawn(run_bybit_application_with_repository(
        config, catalog, repository, journal, notices,
    ));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let wire: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(wire["op"], "subscribe");
    assert_eq!(get.fetch(query("one", None)).await?.applied_revision, None);
    assert_eq!(get.fetch(query("two", None)).await?.applied_revision, None);
    assert!(
        timeout(Duration::from_millis(100), rx.recv())
            .await
            .is_err()
    );
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    candidates(&mut rx, &[("one", 1), ("two", 1)]).await;
    let watermark = get.fetch(query("one", None)).await?;
    assert_eq!(
        watermark.instruments[0].state, "warming_up",
        "applied revision does not expose actual source state"
    );
    assert!(watermark.instruments[0].last_successful_frame.is_none());
    let controller = apply_pool.get().await?;
    let old_session: String = db
        .query_one("SELECT session_id::text FROM whales.runtime_watermark", &[])
        .await?
        .get(0);
    let outsider = uuid::Uuid::new_v4().to_string();
    assert!(
        !controller
            .query_one("SELECT whales.claim_bybit_watermark($1)", &[&outsider])
            .await?
            .get::<_, bool>(0)
    );
    assert!(
        app_pool
            .get()
            .await?
            .query_one("SELECT whales.claim_bybit_watermark($1)", &[&outsider])
            .await
            .is_err()
    );

    assert_eq!(
        get.fetch(query("one", None)).await?.applied_revision,
        Some(1)
    );
    assert_eq!(
        get.fetch(query("two", None)).await?.applied_revision,
        Some(1)
    );
    assert_eq!(
        get.fetch(query("foreign", None)).await?.applied_revision,
        None
    );
    let repeated = set.handle(create("one", true)).await?;
    assert_eq!(repeated.desired_revision, 1);
    assert!(
        timeout(Duration::from_millis(1300), socket.next())
            .await
            .is_err(),
        "duplicate physical subscribe"
    );
    let mut off = one.spec.clone();
    off.enabled = false;
    set.handle(Command {
        principal: Principal::new("one".into(), false)?,
        id: "one".into(),
        expected_revision: 1,
        spec: off,
    })
    .await?;
    candidates(&mut rx, &[("one", 2), ("two", 1)]).await;
    assert_eq!(
        get.fetch(query("one", None)).await?.applied_revision,
        Some(2)
    );
    assert!(
        timeout(Duration::from_millis(200), socket.next())
            .await
            .is_err(),
        "other subscriber still needs feed"
    );
    let mut off = two.spec.clone();
    off.enabled = false;
    set.handle(Command {
        principal: Principal::new("two".into(), false)?,
        id: "two".into(),
        expected_revision: 1,
        spec: off,
    })
    .await?;
    let wire: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(wire["op"], "unsubscribe");
    assert_eq!(
        get.fetch(query("two", None)).await?.applied_revision,
        Some(1)
    );
    socket
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    candidates(&mut rx, &[("one", 2), ("two", 2)]).await;
    assert_eq!(
        get.fetch(query("two", None)).await?.applied_revision,
        Some(2)
    );
    assert_eq!(get.fetch(query("two", Some(1))).await?.spec, two.spec);

    set.handle(Command {
        principal: Principal::new("one".into(), false)?,
        id: "one".into(),
        expected_revision: 2,
        spec: one.spec,
    })
    .await?;
    let wire: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(wire["op"], "subscribe");
    assert_eq!(
        get.fetch(query("one", None)).await?.applied_revision,
        Some(2)
    );
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    candidates(&mut rx, &[("one", 3), ("two", 2)]).await;
    assert_eq!(
        get.fetch(query("one", None)).await?.applied_revision,
        Some(3)
    );
    let reenabled = get.fetch(query("one", None)).await?;
    assert_eq!(reenabled.instruments[0].state, "warming_up");
    assert!(reenabled.instruments[0].last_successful_frame.is_none());
    let wall = || (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
    let trade = |id: &str, ms: i64| json!({"i":id,"T":ms,"s":"BTCUSDT","S":"Buy","p":"100","v":"1","BT":false});
    let warmup = wall();
    socket.send(Message::text(json!({"topic":"publicTrade.BTCUSDT","ts":warmup,"data":[trade("wm-warm1",warmup),trade("wm-warm2",warmup)]}).to_string())).await?;
    tokio::time::sleep(Duration::from_millis(3100)).await;
    let fresh = wall();
    socket.send(Message::text(json!({"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":fresh,"cts":fresh,"data":{"s":"BTCUSDT","u":1,"seq":1,"b":[["99","1"]],"a":[["100","2"]]}}).to_string())).await?;
    socket.send(Message::text(json!({"topic":"tickers.BTCUSDT","type":"snapshot","ts":fresh,"cs":1,"data":{"symbol":"BTCUSDT","markPrice":"100"}}).to_string())).await?;
    let frame = json!({"topic":"publicTrade.BTCUSDT","ts":fresh,"data":[trade("wm-fresh",fresh)]})
        .to_string();
    socket.send(Message::text(frame.clone())).await?;
    let timestamp = timeout(Duration::from_secs(3), async {
        loop {
            let item = get
                .fetch(query("one", None))
                .await
                .unwrap()
                .instruments
                .remove(0);
            if item.state == "complete"
                && let Some(frame) = item.last_successful_frame
                && time::OffsetDateTime::parse(
                    &frame,
                    &time::format_description::well_known::Rfc3339,
                )
                .unwrap()
                .unix_timestamp_nanos()
                    / 1_000_000
                    >= i128::from(fresh)
            {
                break frame;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?;
    socket.send(Message::text(frame)).await?;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(
        get.fetch(query("one", None)).await?.instruments[0]
            .last_successful_frame
            .as_deref(),
        Some(timestamp.as_str())
    );
    assert!(
        get.fetch(query("one", Some(3))).await?.instruments[0]
            .last_successful_frame
            .is_none()
    );

    let (source_generation, routes, observation, receipt) =
        timeout(Duration::from_secs(3), async {
            while let Some(notice) = rx.recv().await {
                if let ApplicationNotice::BoundResearch {
                    observation,
                    source_generation,
                    candidates,
                    receipt,
                } = notice
                {
                    return (source_generation, candidates, observation, receipt);
                }
            }
            panic!("no bound research");
        })
        .await?;
    assert_eq!(routes, vec![("one".into(), 3)]);
    let facts = observation
        .facts
        .as_ref()
        .expect("decision facts for applied revision");
    assert_eq!(facts.window.trade_count, 1);
    assert_eq!(facts.window.buy_notional, Decimal::from(100));
    assert_eq!(facts.sources[0].channel, whales::SourceChannel::Trades);
    assert_eq!(
        facts.sources[0].last_successful_frame,
        Some(time::OffsetDateTime::parse(
            &timestamp,
            &time::format_description::well_known::Rfc3339,
        )?)
    );

    let recorded = serde_json::to_value(&receipt)?;
    assert_eq!(recorded["observation_id"], observation.id);
    assert_eq!(recorded["session_id"], json!(source_generation.session));
    assert_eq!(
        recorded["activation_id"],
        json!(source_generation.activation)
    );
    assert_eq!(recorded["journal_key"], "live/db.control.ndjson");
    let prefix = std::fs::read_to_string(&path)?;
    let decision = prefix
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|row| row["data"]["sequence"] == recorded["decision_sequence"])
        .expect("live receipt references a written decision");
    assert_eq!(decision["data"]["sha256"], recorded["decision_sha256"]);
    assert_eq!(decision["data"]["result_sha256"], recorded["result_sha256"]);

    assert_eq!(source_generation.session.to_string(), old_session);
    assert_eq!(
        observation.activation_id,
        Some(source_generation.activation)
    );
    let rows: Value = db
        .query_one("SELECT rows FROM whales.runtime_watermark", &[])
        .await?
        .get(0);
    assert_eq!(rows[0]["generation"], json!(source_generation.generation));
    assert_eq!(rows[0]["activation"], json!(source_generation.activation));
    use whales::delivery::{
        Audience, PostgresRepository, Repository as DeliveryRepository, convert_research,
    };
    let declaration = api
        .current("one")
        .await?
        .expect("current applied declaration");
    let signals = convert_research(
        &observation,
        &receipt,
        source_generation,
        &routes,
        &declaration,
        Audience::Shadow,
    )?;
    assert_eq!(signals.len(), 2);
    let outbox = PostgresRepository::new(app_pool.clone());
    for signal in &signals {
        assert_eq!(signal.source_generation(), Some(source_generation));
        assert_eq!(signal.observation_receipt(), Some(receipt.as_ref()));
        outbox.save_with_outbox(signal).await?;
        outbox.save_with_outbox(signal).await?;
        let prepared = outbox
            .prepare(signal.id(), time::OffsetDateTime::now_utc())
            .await?
            .expect("prepared while current");
        let wire = serde_json::to_value(&prepared.event)?;
        assert_eq!(wire["data"]["subscription_id"], "one");
        assert_eq!(wire["data"]["applied_revision"], 3);
        assert!(wire.get("receipt").is_none());
        assert_eq!(wire["data"]["evidence_ref"], receipt.evidence_ref());
        match wire["type"].as_str().unwrap() {
            "observation.flow_burst.v1" => {
                assert_eq!(wire["data"]["buy_usdt"], "100");
                assert_eq!(wire["data"]["sell_usdt"], "0");
                assert_eq!(wire["data"]["trade_count"], 1);
                assert_eq!(
                    wire["received_at"],
                    facts
                        .window
                        .last_included_received_at
                        .unwrap()
                        .format(&time::format_description::well_known::Rfc3339)?
                );
            }
            "observation.large_trade.v1" => {
                assert_eq!(wire["data"]["price"], "100");
                assert_eq!(wire["data"]["qty"], "1");
                assert_eq!(wire["data"]["trade_id"], "wm-fresh");
                assert_eq!(
                    wire["received_at"],
                    facts
                        .window
                        .largest_trade_received_at
                        .unwrap()
                        .format(&time::format_description::well_known::Rfc3339)?
                );
            }
            other => panic!("unexpected {other}"),
        }
        let stored: Value = db
            .query_one(
                "SELECT body FROM whales.observations WHERE id=$1",
                &[&signal.observation_id()],
            )
            .await?
            .get(0);
        assert_eq!(stored["observation_receipt"], recorded);
        outbox.mark_sent(signal.id()).await?;
    }
    let mut changed = receipt.as_ref().clone();
    changed.observation_sha256 = "0".repeat(64);
    assert!(
        convert_research(
            &observation,
            &changed,
            source_generation,
            &routes,
            &declaration,
            Audience::Shadow
        )
        .is_err()
    );
    assert!(
        convert_research(
            &observation,
            &receipt,
            source_generation,
            &[],
            &declaration,
            Audience::Shadow
        )
        .is_err()
    );
    let disabled = api.current("two").await?.unwrap();
    assert!(
        convert_research(
            &observation,
            &receipt,
            source_generation,
            &routes,
            &disabled,
            Audience::Shadow
        )
        .is_err()
    );

    db.batch_execute("REVOKE SELECT ON whales.subscriptions FROM whales_apply")
        .await?;
    candidates(&mut rx, &[]).await;
    assert!(timeout(Duration::from_secs(5), task).await??.is_err());
    assert!(replay_research(path).is_err());
    let last = get.fetch(query("one", None)).await?;
    assert_eq!(last.applied_revision, Some(3));
    assert_eq!(last.instruments[0].state, "unknown");
    let new_session = uuid::Uuid::new_v4().to_string();
    assert!(
        controller
            .query_one("SELECT whales.claim_bybit_watermark($1)", &[&new_session])
            .await?
            .get::<_, bool>(0)
    );
    let now = time::OffsetDateTime::now_utc();
    assert!(
        !controller
            .query_one(
                "SELECT whales.replace_bybit_watermark($1,99,$2,$3)",
                &[&old_session, &now, &rows]
            )
            .await?
            .get::<_, bool>(0)
    );
    assert!(
        controller
            .query_one(
                "SELECT whales.replace_bybit_watermark($1,1,$2,$3)",
                &[&new_session, &now, &rows]
            )
            .await?
            .get::<_, bool>(0)
    );
    assert!(
        !controller
            .query_one(
                "SELECT whales.replace_bybit_watermark($1,1,$2,$3)",
                &[&new_session, &now, &rows]
            )
            .await?
            .get::<_, bool>(0)
    );
    assert_eq!(
        get.fetch(query("one", None)).await?.instruments[0].state,
        "complete"
    );
    db.execute(
        "UPDATE whales.runtime_watermark SET lease_until=clock_timestamp()-interval '1 second'",
        &[],
    )
    .await?;
    assert_eq!(
        get.fetch(query("one", None)).await?.instruments[0].state,
        "unknown"
    );
    assert!(
        !controller
            .query_one("SELECT whales.claim_bybit_watermark($1)", &[&old_session])
            .await?
            .get::<_, bool>(0)
    );
    assert!(
        !controller
            .query_one(
                "SELECT whales.replace_bybit_watermark($1,2,$2,$3)",
                &[&new_session, &now, &rows]
            )
            .await?
            .get::<_, bool>(0)
    );

    assert_eq!(
        get.fetch(query("two", None)).await?.applied_revision,
        Some(2)
    );
    Ok(())
}

#[tokio::test]
async fn stale_confirmation_fails_closed_after_ack() -> Result<(), Box<dyn std::error::Error>> {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use whales::subscriptions::{
        ConfirmRepository, Confirmation, Error, SnapshotRepository,
        run_bybit_application_with_repository,
    };
    struct Stale {
        declaration: Declaration,
        attempts: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl SnapshotRepository for Stale {
        async fn snapshot(&self) -> Result<Vec<Declaration>, Error> {
            Ok(vec![self.declaration.clone()])
        }
    }

    #[async_trait::async_trait]
    impl ConfirmRepository for Stale {
        async fn confirm(&self, _: Confirmation<'_>) -> Result<bool, Error> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Ok(false)
        }
    }

    #[async_trait::async_trait]
    impl whales::subscriptions::StatusRepository for Stale {
        async fn apply_status(&self, _: whales::subscriptions::StatusInput) -> Result<bool, Error> {
            Ok(true)
        }
    }

    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let path = dir.path().join("stale.ndjson");
    let journal = JournalWriter::create(&path, vec![], 1_000_000, Instant::now())?;
    let repository = Arc::new(Stale {
        declaration: declaration(None, "one", 0, true),
        attempts: AtomicUsize::new(0),
    });
    let (notices, mut rx) = mpsc::channel(16);
    let task = tokio::spawn(run_bybit_application_with_repository(
        config,
        runtime_catalog(),
        repository.clone(),
        journal,
        notices,
    ));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let wire: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(repository.attempts.load(Ordering::SeqCst), 0);
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    assert!(timeout(Duration::from_secs(3), task).await??.is_err());
    assert_eq!(repository.attempts.load(Ordering::SeqCst), 1);
    assert!(rx.try_recv().is_err());
    assert!(replay_research(path).is_err());
    Ok(())
}

#[tokio::test]
async fn runtime_without_initial_snapshot_expires() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let path = dir.path().join("no-snapshot.ndjson");
    let journal = JournalWriter::create(&path, vec![], 1_000_000, Instant::now())?;
    let (_tx, snapshots) = mpsc::channel(8);
    let (notices, mut rx) = mpsc::channel(8);
    let task = tokio::spawn(run_bybit_application(
        config,
        runtime_catalog(),
        snapshots,
        journal,
        notices,
    ));
    let _socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    assert!(timeout(Duration::from_secs(12), task).await??.is_err());
    assert!(rx.try_recv().is_err());
    assert!(replay_research(path).is_err());
    Ok(())
}

#[tokio::test]
async fn wire_command_without_ack_is_recorded_but_not_applied()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let path = dir.path().join("pending.ndjson");
    let journal = JournalWriter::create(&path, vec![], 1_000_000, Instant::now())?;
    let (tx, snapshots) = mpsc::channel(8);
    let (notices, mut rx) = mpsc::channel(8);
    let task = tokio::spawn(run_bybit_application(
        config,
        runtime_catalog(),
        snapshots,
        journal,
        notices,
    ));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    tx.send(vec![declaration(None, "one", 0, true)]).await?;
    let wire: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(wire["op"], "subscribe");
    // Успешная отправка уже произошла, но удалённая сторона не подтверждает подписку.
    // Держим соединение до штатного ACK timeout.
    let closed = timeout(Duration::from_secs(8), rx.recv()).await?.unwrap();
    assert!(matches!(
        closed,
        ApplicationNotice::Closed {
            reason: "subscription_timeout",
            ..
        }
    ));
    task.await??;
    let replay = replay_research(path)?;
    assert_eq!(replay.transport_commands_sent, Some(1));
    assert_eq!(replay.transport_commands_acknowledged, Some(0));
    assert!(replay.observations.is_empty());
    assert!(replay.transitions.is_empty());
    drop(shutdown_tx);
    Ok(())
}

fn write_archive_fixture(
    path: std::path::PathBuf,
    frames: &[whales::RawFrame],
    end: &str,
) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
    use sha2::{Digest, Sha256};
    let mut raw = Vec::new();
    for frame in frames {
        serde_json::to_writer(&mut raw, frame)?;
        raw.push(b'\n');
    }
    let bytes = zstd::encode_all(raw.as_slice(), 3)?;
    std::fs::write(&path, &bytes)?;
    std::fs::write(
        path.with_extension("json"),
        serde_json::to_vec(&json!({
            "session_id":frames[0].session_id,
            "first":frames[0].sequence,
            "last":frames.last().unwrap().sequence,
            "bytes":raw.len(),
            "sha256":hex::encode(Sha256::digest(&bytes)),
            "end":end
        }))?,
    )?;
    Ok(path)
}

#[tokio::test]
async fn dynamic_raw_verification_isolates_interleaved_instruments_and_pending_unsubscribe()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let now = (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
    let trained = now.div_euclid(86_400_000) * 86_400_000;
    let catalog = ProfileCatalog::new(
        ["BTCUSDT", "ETHUSDT"]
            .into_iter()
            .map(|symbol| {
                (
                    "flow".into(),
                    ResearchProfile {
                        flow: FlowProfile {
                            key: InstrumentKey {
                                venue: MarketVenue::Bybit,
                                market: MarketKind::LinearPerpetual,
                                symbol: symbol.into(),
                            },
                            duration_ms: 1000,
                            step_ms: 1000,
                            trained_until_ms: trained,
                            available_at_ms: trained,
                            single: None,
                            net: Some(Decimal::ONE),
                        },
                        tick_size: None,
                    },
                )
            })
            .collect(),
    )?;
    let path = dir.path().join("two-symbols.ndjson");
    let journal = JournalWriter::create(&path, vec![], 1_000_000, Instant::now())?;
    let (tx, snapshots) = mpsc::channel(8);
    let (notices, mut rx) = mpsc::channel(64);
    let task = tokio::spawn(run_bybit_application(
        config, catalog, snapshots, journal, notices,
    ));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let btc = declaration(None, "btc", 0, true);
    let input: PutRequest = serde_json::from_value(
        json!({"expected_revision":0,"spec":{"enabled":true,"venue":"bybit","market":"linear","symbols":["ETHUSDT"],"profile":"flow","events":["observation.flow_burst.v1"],"required_quality":"complete","max_age_ms":2000}}),
    )?;
    let eth = Declaration::next(
        None,
        &Principal::new("eth".into(), false)?,
        "eth",
        0,
        input.spec,
    )?;
    tx.send(vec![btc.clone(), eth.clone()]).await?;
    let first: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    let second: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    let (btc_wire, eth_wire) = if first["args"][0] == "publicTrade.BTCUSDT" {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(btc_wire["args"][0], "publicTrade.BTCUSDT");
    assert_eq!(eth_wire["args"][0], "publicTrade.ETHUSDT");
    let trade = |symbol: &str, id: &str| {
        Message::text(json!({"topic":format!("publicTrade.{symbol}"),"ts":now,"data":[{"i":id,"T":now,"s":symbol,"S":"Buy","p":"100","v":"1","BT":false}]}).to_string())
    };
    let ack = |wire: &Value| {
        Message::text(json!({"op":wire["op"],"success":true,"req_id":wire["req_id"]}).to_string())
    };
    socket.send(trade("BTCUSDT", "before-btc-ack")).await?;
    socket.send(ack(&eth_wire)).await?;
    socket.send(trade("ETHUSDT", "eth-active")).await?;
    socket.send(ack(&btc_wire)).await?;
    socket.send(trade("BTCUSDT", "btc-active")).await?;
    socket.send(ack(&eth_wire)).await?;
    candidates(&mut rx, &[("btc", 1), ("eth", 1)]).await;
    tx.send(vec![declaration(Some(&btc), "btc", 1, false), eth])
        .await?;
    let unsub: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    assert_eq!(unsub["op"], "unsubscribe");
    assert_eq!(unsub["args"][0], "publicTrade.BTCUSDT");
    socket.send(trade("BTCUSDT", "pending-unsubscribe")).await?;
    socket.send(trade("ETHUSDT", "eth-still-active")).await?;
    socket.send(ack(&unsub)).await?;
    candidates(&mut rx, &[("btc", 2), ("eth", 1)]).await;
    shutdown_tx.send(true)?;
    task.await??;
    let paths = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|p| p.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "zst"))
        .collect::<Vec<_>>();
    let proof = replay_research_with_archives(path, paths)?;
    assert_eq!(proof.raw_events_verified, Some(3));
    assert_eq!(proof.dynamic_raw_frames_verified, Some(9));
    assert_eq!(proof.dynamic_raw_acks_verified, Some(3));
    assert_eq!(proof.raw_gaps_observed, Some(0));
    Ok(())
}

#[tokio::test]
async fn live_receipt_matches_verified_replay_after_clean_shutdown()
-> Result<(), Box<dyn std::error::Error>> {
    use std::sync::Arc;
    use whales::subscriptions::{
        ConfirmRepository, Confirmation, Error, SnapshotRepository, StatusInput, StatusRepository,
        run_bybit_application_with_repository,
    };

    struct Fixture(Declaration);
    #[async_trait::async_trait]
    impl SnapshotRepository for Fixture {
        async fn snapshot(&self) -> Result<Vec<Declaration>, Error> {
            Ok(vec![self.0.clone()])
        }
    }
    #[async_trait::async_trait]
    impl ConfirmRepository for Fixture {
        async fn confirm(&self, _: Confirmation<'_>) -> Result<bool, Error> {
            Ok(true)
        }
    }
    #[async_trait::async_trait]
    impl StatusRepository for Fixture {
        async fn apply_status(&self, _: StatusInput) -> Result<bool, Error> {
            Ok(true)
        }
    }

    let dir = tempfile::tempdir()?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let (shutdown_tx, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", tcp.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let path = dir.path().join("live.control.ndjson");
    let journal = JournalWriter::create_rotating(&path, vec![], 1_000_000, 4096, Instant::now())?;
    let (notices, mut rx) = mpsc::channel(32);
    let task = tokio::spawn(run_bybit_application_with_repository(
        config,
        runtime_catalog(),
        Arc::new(Fixture(declaration(None, "one", 0, true))),
        journal,
        notices,
    ));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let wire: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .unwrap()?
            .to_text()?,
    )?;
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    candidates(&mut rx, &[("one", 1)]).await;
    let wall = || (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
    let trade = |id: &str, ms: i64| json!({"i":id,"T":ms,"s":"BTCUSDT","S":"Buy","p":"100","v":"1","BT":false});
    let now = wall();
    socket.send(Message::text(json!({"topic":"publicTrade.BTCUSDT","ts":now,"data":[trade("receipt-warm1",now),trade("receipt-warm2",now)]}).to_string())).await?;
    tokio::time::sleep(Duration::from_millis(3100)).await;
    let now = wall();
    socket.send(Message::text(json!({"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":now,"cts":now,"data":{"s":"BTCUSDT","u":1,"seq":1,"b":[["99","1"]],"a":[["100","2"]]}}).to_string())).await?;
    socket.send(Message::text(json!({"topic":"tickers.BTCUSDT","type":"snapshot","ts":now,"cs":1,"data":{"symbol":"BTCUSDT","markPrice":"100"}}).to_string())).await?;
    socket
        .send(Message::text(
            json!({"topic":"publicTrade.BTCUSDT","ts":now,"data":[trade("receipt-fresh",now)]})
                .to_string(),
        ))
        .await?;
    let (receipt, generation, observation) = timeout(Duration::from_secs(4), async {
        while let Some(notice) = rx.recv().await {
            if let ApplicationNotice::BoundResearch {
                observation,
                source_generation,
                candidates,
                receipt,
            } = notice
            {
                assert_eq!(candidates, vec![("one".into(), 1)]);
                return (receipt, source_generation, observation);
            }
        }
        panic!("no bound research");
    })
    .await?;
    let facts = observation.facts.as_ref().expect("live decision facts");
    assert_eq!(facts.window.trade_count, 1);
    assert_eq!(facts.window.buy_notional, Decimal::from(100));
    assert_eq!(facts.sources[0].channel, whales::SourceChannel::Trades);
    assert_eq!(facts.sources[0].quality, whales::Quality::Ready);
    assert!(facts.sources[0].last_successful_frame.is_some());
    let recorded = serde_json::to_value(&receipt)?;
    assert_eq!(recorded["journal_key"], "live/live.control.ndjson");
    assert_eq!(recorded["observation_id"], observation.id);
    assert_eq!(recorded["session_id"], json!(generation.session));
    assert_eq!(recorded["activation_id"], json!(generation.activation));
    assert!(!path.with_extension("manifest").exists());
    // The receipt precedes the final archive hash, but the decision must already exist.
    let mut decision = None;
    for part in std::fs::read_dir(dir.path())? {
        let part = part?.path();
        if part
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("live.control.ndjson")
        {
            for line in std::fs::read_to_string(part)?.lines() {
                let row: Value = serde_json::from_str(line)?;
                if row["data"]["sequence"] == recorded["decision_sequence"] {
                    decision = Some(row);
                    break;
                }
            }
        }
    }
    let decision = decision.expect("record present before shutdown");
    assert_eq!(recorded["decision_sha256"], decision["data"]["sha256"]);
    assert_eq!(recorded["result_sha256"], decision["data"]["result_sha256"]);
    socket
        .send(Message::text(json!({"op":"pong"}).to_string()))
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown_tx.send(true)?;
    timeout(Duration::from_secs(4), task).await???;
    let segments = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|p| p.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "zst"))
        .collect();
    let verified = replay_research_with_archives(path, segments)?
        .verified_evidence
        .expect("verified closed session");
    assert_eq!(verified.session_id, generation.session);
    assert_eq!(
        verified
            .match_receipt(&receipt, generation)
            .unwrap()
            .observation_id,
        observation.id
    );
    let mut wrong_generation = generation;
    wrong_generation.generation = uuid::Uuid::new_v4();
    assert!(verified.match_receipt(&receipt, wrong_generation).is_none());
    let mut changed = receipt.as_ref().clone();
    changed.decision_sha256 = "0".repeat(64);
    assert!(verified.match_receipt(&changed, generation).is_none());
    let mut changed = receipt.as_ref().clone();
    changed.observation_sha256 = "0".repeat(64);
    assert!(verified.match_receipt(&changed, generation).is_none());
    let mut changed = receipt.as_ref().clone();
    changed.journal_key = Some("live/other.control.ndjson".into());
    assert!(verified.match_receipt(&changed, generation).is_none());
    let mut changed = receipt.as_ref().clone();
    changed.key.symbol = "ETHUSDT".into();
    assert!(verified.match_receipt(&changed, generation).is_none());
    let row = verified
        .observations
        .iter()
        .find(|row| row.observation_id == observation.id)
        .expect("exact same observation");
    assert_eq!(row.generation_id, generation.generation);
    assert_eq!(row.activation_id, generation.activation);
    let verified_row = serde_json::to_value(row)?;
    for field in [
        "observation_id",
        "observation_sha256",
        "key",
        "profile_name",
        "activation_id",
        "decision_sequence",
        "decision_sha256",
        "result_sha256",
    ] {
        assert_eq!(verified_row[field], recorded[field], "{field}");
    }
    Ok(())
}
