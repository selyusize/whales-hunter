use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use uuid::Uuid;
use whales::{
    FeedInput, FlowProfile, IngestHandler, IngestListener, InstrumentKey, JournalWriter,
    MarketKind, MarketVenue, RecorderConfig, ResearchProfile, Venue, journal_input,
    replay_research,
    subscriptions::{
        Application, Declaration, Operation, Principal, ProfileCatalog, PutRequest, Request,
        TransportNotice, run_bybit_transport,
    },
};

fn key(symbol: &str) -> InstrumentKey {
    InstrumentKey {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: symbol.into(),
    }
}

fn declaration(previous: Option<&Declaration>, id: &str, rev: u64, enabled: bool) -> Declaration {
    let input: PutRequest = serde_json::from_value(json!({
        "expected_revision": rev,
        "spec": {"enabled": enabled,"venue":"bybit","market":"linear","symbols":["BTCUSDT"],
            "profile":"flow-1s-v1","events":["observation.flow_burst.v1"],
            "required_quality":"complete","max_age_ms":2000}
    }))
    .unwrap();
    Declaration::next(
        previous,
        &Principal::new(id.into(), false).unwrap(),
        id,
        rev,
        input.spec,
    )
    .unwrap()
}

async fn notice(receiver: &mut mpsc::Receiver<TransportNotice>) -> TransportNotice {
    timeout(Duration::from_secs(3), receiver.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn text_message(
    socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
) -> Value {
    let message = timeout(Duration::from_secs(3), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(message.to_text().unwrap()).unwrap()
}

#[tokio::test]
async fn shared_demand_uses_one_real_ws_subscription_and_removes_last()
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
    let (commands_tx, commands) = mpsc::channel(8);
    let (notices, mut receiver) = mpsc::channel(32);
    let task = tokio::spawn(run_bybit_transport(config, commands, notices));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let TransportNotice::Connected { session } = notice(&mut receiver).await else {
        panic!("no actual connection")
    };
    let now = i64::try_from(
        time::OffsetDateTime::now_utc()
            .unix_timestamp_nanos()
            .div_euclid(1_000_000),
    )?;
    let trained = now.div_euclid(86_400_000) * 86_400_000;
    let catalog = ProfileCatalog::new(vec![(
        "flow-1s-v1".into(),
        ResearchProfile {
            flow: FlowProfile {
                key: key("BTCUSDT"),
                duration_ms: 1000,
                step_ms: 1000,
                trained_until_ms: trained,
                available_at_ms: trained,
                single: None,
                net: Some(rust_decimal::Decimal::ONE),
            },
            tick_size: Some(rust_decimal::Decimal::ONE),
        },
    )])?;
    let mut runtime = Application::new(catalog.supported());
    let listener = IngestListener::new(Arc::new(IngestHandler::default()));
    let journal_path = dir.path().join("profiles.ndjson");
    let origin = Instant::now();
    let mut journal = JournalWriter::create(&journal_path, vec![], 1_000_000, origin)?;
    journal_input(
        &mut journal,
        &listener,
        FeedInput::Begin {
            key: key("BTCUSDT"),
            session_id: session,
        },
    )?;
    assert!(runtime.begin_session(MarketVenue::Bybit, session));
    let one = declaration(None, "one", 0, true);
    let two = declaration(None, "two", 0, true);
    let desired = [one.clone(), two.clone()];
    let requests = runtime.reconcile(&desired)?;
    assert_eq!(requests.len(), 1);
    let sub = requests[0].clone();
    commands_tx.send(sub.clone()).await?;
    let wire = text_message(&mut socket).await;
    assert_eq!(wire["op"], "subscribe");
    assert_eq!(wire["req_id"], sub.id.simple().to_string());
    assert_eq!(
        wire["args"],
        json!([
            "publicTrade.BTCUSDT",
            "orderbook.50.BTCUSDT",
            "tickers.BTCUSDT",
            "allLiquidation.BTCUSDT"
        ])
    );
    assert!(runtime.reconcile(&desired)?.is_empty());
    assert!(
        timeout(Duration::from_millis(100), socket.next())
            .await
            .is_err()
    );
    let btc = include_str!("fixtures/bybit-trade.json");
    socket.send(Message::text(btc)).await?;
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":Uuid::new_v4().simple().to_string()})
                .to_string(),
        ))
        .await?;
    assert!(
        timeout(Duration::from_millis(100), receiver.recv())
            .await
            .is_err()
    );
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    let TransportNotice::Acknowledged {
        request,
        accepted,
        frame_sequence: ack_sequence,
        received_at: ack_received_at,
        at: ack_at,
    } = notice(&mut receiver).await
    else {
        panic!("no correlated subscribe ACK")
    };
    assert_eq!(ack_sequence, 3);
    journal_input(
        &mut journal,
        &listener,
        FeedInput::SubscribedAt {
            key: request.key.clone(),
            session_id: session,
            at: ack_at,
        },
    )?;

    assert_eq!(request, sub);
    assert!(accepted && runtime.acknowledge(&request, true));
    let profile = runtime.reconcile(&desired)?;
    assert_eq!(profile.len(), 1);
    assert_eq!(
        profile[0].operation,
        Operation::StartProfile("flow-1s-v1".into())
    );
    let activation_id = profile[0].id;
    let profile_name = "flow-1s-v1";
    let installed = journal_input(
        &mut journal,
        &listener,
        FeedInput::ActivateProfile {
            key: profile[0].key.clone(),
            session_id: session,
            name: profile_name.into(),
            config: catalog.get(&profile[0].key, profile_name).unwrap().clone(),
            activation_id,
            at: ack_at,
            received_ms: i64::try_from(
                ack_received_at.unix_timestamp_nanos().div_euclid(1_000_000),
            )?,
        },
    )?;
    assert!(!installed.ignored && installed.named_detectors[profile_name].profile_configured);
    assert!(!installed.named_detectors[profile_name].net_eligible);
    assert!(runtime.acknowledge(&profile[0], !installed.ignored));
    socket
        .send(Message::text(btc.replace("BTCUSDT", "ETHUSDT")))
        .await?;
    socket.send(Message::text(btc)).await?;
    let TransportNotice::Data {
        key: delivered,
        session: delivered_session,
        frame_sequence,
        received_at,
        events,
        at,
    } = notice(&mut receiver).await
    else {
        panic!("no market frame")
    };
    assert_eq!(delivered, key("BTCUSDT"));
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].session_id, session);
    assert_eq!(events[0].frame_sequence, 5);
    assert_eq!(delivered_session, session);
    assert_eq!(frame_sequence, 5);
    assert_eq!(events[0].received_at, Some(received_at));
    for event in events {
        journal_input(
            &mut journal,
            &listener,
            FeedInput::TimedEvent {
                event: Box::new(event),
                at,
            },
        )?;
    }
    // The old fixture trade only establishes a receive-time anchor. The next
    // complete window uses a freshly timestamped frame on the same local socket.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let mut fresh: Value = serde_json::from_str(btc)?;
    let trade_ms = i64::try_from(
        time::OffsetDateTime::now_utc()
            .unix_timestamp_nanos()
            .div_euclid(1_000_000),
    )?;
    fresh["ts"] = json!(trade_ms);
    fresh["data"][0]["T"] = json!(trade_ms);
    fresh["data"][0]["i"] = json!("fresh");
    socket.send(Message::text(fresh.to_string())).await?;
    let TransportNotice::Data {
        events,
        at: fresh_at,
        ..
    } = notice(&mut receiver).await
    else {
        panic!("no fresh market frame")
    };
    for event in events {
        journal_input(
            &mut journal,
            &listener,
            FeedInput::TimedEvent {
                event: Box::new(event),
                at: fresh_at,
            },
        )?;
    }
    let finished = journal_input(
        &mut journal,
        &listener,
        FeedInput::Tick {
            key: key("BTCUSDT"),
            session_id: session,
            at: fresh_at + Duration::from_secs(2),
        },
    )?;
    assert_eq!(finished.research_observations.len(), 1);
    assert_eq!(
        finished.research_observations[0].profile_name.as_deref(),
        Some(profile_name)
    );
    assert_eq!(
        finished.research_observations[0].activation_id,
        Some(activation_id)
    );

    let one_off = declaration(Some(&one), "one", 1, false);
    assert!(
        runtime
            .reconcile(&[one_off.clone(), two.clone()])?
            .is_empty()
    );
    assert!(
        timeout(Duration::from_millis(100), socket.next())
            .await
            .is_err()
    );
    let two_off = declaration(Some(&two), "two", 1, false);
    let disabled = [one_off, two_off];
    let stop = runtime.reconcile(&disabled)?;
    assert_eq!(stop.len(), 1);
    assert_eq!(
        stop[0].operation,
        Operation::StopProfile("flow-1s-v1".into())
    );
    let removed = journal_input(
        &mut journal,
        &listener,
        FeedInput::DeactivateProfile {
            key: stop[0].key.clone(),
            session_id: session,
            name: profile_name.into(),
            activation_id,
        },
    )?;
    assert!(!removed.ignored && removed.named_detectors.is_empty());
    assert!(runtime.acknowledge(&stop[0], !removed.ignored));
    let unsub = runtime.reconcile(&disabled)?.remove(0);
    commands_tx.send(unsub.clone()).await?;
    let wire2 = text_message(&mut socket).await;
    assert_eq!(wire2["op"], "unsubscribe");
    assert_eq!(wire2["args"], wire["args"]);
    assert_ne!(wire2["req_id"], wire["req_id"]);
    assert!(runtime.reconcile(&disabled)?.is_empty());
    socket.send(Message::text(btc)).await?;
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    assert!(
        timeout(Duration::from_millis(100), receiver.recv())
            .await
            .is_err()
    );
    socket
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":wire2["req_id"]}).to_string(),
        ))
        .await?;
    let TransportNotice::Acknowledged {
        request, accepted, ..
    } = notice(&mut receiver).await
    else {
        panic!("no correlated unsubscribe ACK")
    };
    assert_eq!(request, unsub);
    assert!(accepted && runtime.acknowledge(&request, true));
    socket.send(Message::text(btc)).await?;
    assert!(
        timeout(Duration::from_millis(100), receiver.recv())
            .await
            .is_err()
    );
    assert!(runtime.reconcile(&disabled)?.is_empty());
    shutdown_tx.send(true)?;
    let TransportNotice::Closed {
        session: ended,
        reason,
        ..
    } = notice(&mut receiver).await
    else {
        panic!("no closed notice")
    };
    assert_eq!(ended, session);
    assert_eq!(reason, "shutdown");
    task.await??;
    assert!(runtime.end_session(MarketVenue::Bybit, session));
    journal_input(
        &mut journal,
        &listener,
        FeedInput::End {
            key: key("BTCUSDT"),
            session_id: session,
        },
    )?;
    journal.finish()?;
    let research_replay = replay_research(journal_path)?;
    assert_eq!(
        serde_json::to_value(research_replay.observations)?,
        serde_json::to_value(finished.research_observations)?
    );
    let segments = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|p| p.path())
        .filter(|p| p.extension().is_some_and(|e| e == "zst"))
        .collect::<Vec<_>>();
    assert_eq!(segments.len(), 1);
    let raw = whales::read_segment(&segments[0])?;
    assert_eq!(raw.len(), 10);
    let replay = whales::replay(whales::ReplayInput {
        segments: segments.clone(),
    })?;
    assert!(
        !replay
            .entries
            .iter()
            .any(|entry| matches!(entry, whales::ReplayEntry::Event { .. })),
        "raw dynamic frames cannot be replayed as a continuous static subscription"
    );
    assert!(replay.entries.iter().any(|entry| matches!(entry, whales::ReplayEntry::Gap{reason,..} if reason.contains("динамической подписки"))));

    assert!(
        raw.iter()
            .enumerate()
            .all(|(i, f)| f.sequence == i as u64 + 1 && f.session_id == session)
    );
    Ok(())
}

#[tokio::test]
async fn ambiguous_ack_closes_socket_and_preserves_wire_evidence()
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
    let (tx, commands) = mpsc::channel(8);
    let (notices, mut receiver) = mpsc::channel(8);
    let task = tokio::spawn(run_bybit_transport(config, commands, notices));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let TransportNotice::Connected { session } = notice(&mut receiver).await else {
        panic!("no connection")
    };
    let request = Request {
        id: Uuid::new_v4(),
        key: key("BTCUSDT"),
        session,
        operation: Operation::Subscribe,
    };
    tx.send(request.clone()).await?;
    let wire = text_message(&mut socket).await;
    socket
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":wire["req_id"]}).to_string(),
        ))
        .await?;
    let TransportNotice::Acknowledged {
        request: failed,
        accepted,
        ..
    } = notice(&mut receiver).await
    else {
        panic!("false ACK not surfaced")
    };
    assert_eq!(failed, request);
    assert!(!accepted);
    let TransportNotice::Closed {
        session: ended,
        reason,
        ..
    } = notice(&mut receiver).await
    else {
        panic!("socket not closed")
    };
    assert_eq!(ended, session);
    assert_eq!(reason, "subscription_ack");
    let close = timeout(Duration::from_secs(3), socket.next()).await?;
    assert!(matches!(close, Some(Ok(Message::Close(_))) | None));
    task.await??;
    let segment = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|p| p.path())
        .find(|p| p.extension().is_some_and(|e| e == "zst"))
        .unwrap();
    let raw = whales::read_segment(&segment)?;
    assert_eq!(raw.len(), 1);
    assert!(raw[0].payload.contains("unsubscribe"));
    Ok(())
}

#[tokio::test]
async fn per_instrument_ack_order_and_stale_control_are_isolated()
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
    let (tx, commands) = mpsc::channel(8);
    let (notices, mut receiver) = mpsc::channel(16);
    let task = tokio::spawn(run_bybit_transport(config, commands, notices));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let TransportNotice::Connected { session } = notice(&mut receiver).await else {
        panic!("no connection")
    };
    let btc = Request {
        id: Uuid::new_v4(),
        key: key("BTCUSDT"),
        session,
        operation: Operation::Subscribe,
    };
    let eth = Request {
        id: Uuid::new_v4(),
        key: key("ETHUSDT"),
        session,
        operation: Operation::Subscribe,
    };
    let stale = Request {
        session: Uuid::new_v4(),
        ..btc.clone()
    };
    tx.send(stale).await?;
    tx.send(btc.clone()).await?;
    tx.send(btc.clone()).await?;
    tx.send(eth.clone()).await?;
    let one = text_message(&mut socket).await;
    let two = text_message(&mut socket).await;
    assert_eq!(one["req_id"], btc.id.simple().to_string());
    assert_eq!(two["req_id"], eth.id.simple().to_string());
    assert!(
        timeout(Duration::from_millis(100), socket.next())
            .await
            .is_err()
    );
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":two["req_id"]}).to_string(),
        ))
        .await?;
    let TransportNotice::Acknowledged {
        request, accepted, ..
    } = notice(&mut receiver).await
    else {
        panic!("no eth ack")
    };
    assert_eq!(request, eth);
    assert!(accepted);
    let frame = include_str!("fixtures/bybit-trade.json");
    socket.send(Message::text(frame)).await?;
    socket
        .send(Message::text(frame.replace("BTCUSDT", "ETHUSDT")))
        .await?;
    let TransportNotice::Data {
        key: sent, events, ..
    } = notice(&mut receiver).await
    else {
        panic!("no eth frame")
    };
    assert_eq!(sent, key("ETHUSDT"));
    assert_eq!(events[0].symbol, "ETHUSDT");
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":one["req_id"]}).to_string(),
        ))
        .await?;
    let TransportNotice::Acknowledged {
        request, accepted, ..
    } = notice(&mut receiver).await
    else {
        panic!("no btc ack")
    };
    assert_eq!(request, btc);
    assert!(accepted);
    socket.send(Message::text(frame)).await?;
    let TransportNotice::Data { key: sent, .. } = notice(&mut receiver).await else {
        panic!("no btc frame")
    };
    assert_eq!(sent, key("BTCUSDT"));
    let unsub = Request {
        id: Uuid::new_v4(),
        operation: Operation::Unsubscribe,
        ..btc.clone()
    };
    tx.send(unsub.clone()).await?;
    let message = text_message(&mut socket).await;
    assert_eq!(message["args"], one["args"]);
    socket.send(Message::text(frame)).await?;
    socket
        .send(Message::text(frame.replace("BTCUSDT", "ETHUSDT")))
        .await?;
    let TransportNotice::Data { key: sent, .. } = notice(&mut receiver).await else {
        panic!("eth blocked by btc unsubscribe")
    };
    assert_eq!(sent, key("ETHUSDT"));
    socket
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":message["req_id"]}).to_string(),
        ))
        .await?;
    let TransportNotice::Acknowledged {
        request, accepted, ..
    } = notice(&mut receiver).await
    else {
        panic!("no unsubscribe ack")
    };
    assert_eq!(request, unsub);
    assert!(accepted);
    tx.send(btc).await?;
    assert!(
        timeout(Duration::from_millis(100), socket.next())
            .await
            .is_err()
    );
    socket.send(Message::text(frame)).await?;
    socket
        .send(Message::text(frame.replace("BTCUSDT", "ETHUSDT")))
        .await?;
    let TransportNotice::Data { key: sent, .. } = notice(&mut receiver).await else {
        panic!("eth frame missing")
    };
    assert_eq!(sent, key("ETHUSDT"));
    shutdown_tx.send(true)?;
    assert!(matches!(
        notice(&mut receiver).await,
        TransportNotice::Closed {
            reason: "shutdown",
            ..
        }
    ));
    task.await??;
    Ok(())
}

#[tokio::test]
async fn missing_ack_has_bounded_timeout_without_fabricated_readiness()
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
    let ready = config.ready.clone();
    let (tx, commands) = mpsc::channel(8);
    let (notices, mut receiver) = mpsc::channel(8);
    let task = tokio::spawn(run_bybit_transport(config, commands, notices));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    let TransportNotice::Connected { session } = notice(&mut receiver).await else {
        panic!("no connection")
    };
    let request = Request {
        id: Uuid::new_v4(),
        key: key("BTCUSDT"),
        session,
        operation: Operation::Subscribe,
    };
    tx.send(request).await?;
    let _ = text_message(&mut socket).await;
    socket
        .send(Message::text(include_str!("fixtures/bybit-trade.json")))
        .await?;
    let result = timeout(Duration::from_secs(8), receiver.recv()).await?;
    assert!(
        matches!(result,Some(TransportNotice::Closed{session: ended,reason:"subscription_timeout",..}) if ended==session)
    );
    assert!(!ready.load(std::sync::atomic::Ordering::Acquire));
    task.await??;
    let segment = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|p| p.path())
        .find(|p| p.extension().is_some_and(|e| e == "zst"))
        .unwrap();
    assert_eq!(whales::read_segment(&segment)?.len(), 1);
    let manifest: Value = serde_json::from_slice(&std::fs::read(segment.with_extension("json"))?)?;
    assert_eq!(manifest["end"], "subscription_timeout");
    Ok(())
}

#[tokio::test]
async fn lost_notice_consumer_closes_idle_transport_even_if_command_sender_survives()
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
    let (tx, commands) = mpsc::channel(8);
    let (notices, mut receiver) = mpsc::channel(8);
    let task = tokio::spawn(run_bybit_transport(config, commands, notices));
    let mut socket = accept_async(timeout(Duration::from_secs(3), tcp.accept()).await??.0).await?;
    assert!(matches!(
        notice(&mut receiver).await,
        TransportNotice::Connected { .. }
    ));
    drop(receiver);
    let closed = timeout(Duration::from_secs(3), socket.next()).await?;
    assert!(matches!(closed, Some(Ok(Message::Close(_))) | None));
    assert!(task.await?.is_err());
    assert!(tx.is_closed());
    Ok(())
}
