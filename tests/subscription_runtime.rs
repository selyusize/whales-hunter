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
    ResearchProfile, Venue, replay_research,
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
    let journal_path = dir.path().join("runtime.ndjson");
    let journal = JournalWriter::create(&journal_path, vec![], 1_000_000, Instant::now())?;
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
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":wire2["req_id"]}).to_string(),
        ))
        .await?;
    candidates(&mut rx, &[("one", 2), ("two", 2)]).await;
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
    shutdown_tx.send(true)?;
    task.await??;
    let replay = replay_research(journal_path)?;
    assert_eq!(
        serde_json::to_value(&replay.observations)?,
        serde_json::to_value([observation])?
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
