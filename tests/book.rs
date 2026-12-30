use rust_decimal::Decimal;
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;
use whales::*;

fn d(value: i64) -> Decimal {
    Decimal::from(value)
}

fn book_update(kind: UpdateKind, id: u64, bids: &[(i64, i64)], asks: &[(i64, i64)]) -> BookUpdate {
    let levels = |rows: &[(i64, i64)]| {
        rows.iter()
            .map(|(price, qty)| Level {
                price: d(*price),
                qty: d(*qty),
            })
            .collect()
    };
    BookUpdate {
        update_kind: kind,
        update_id: Some(id),
        bids: levels(bids),
        asks: levels(asks),
        engine_time_ms: None,
    }
}

fn snapshot(id: u64) -> BookUpdate {
    book_update(
        UpdateKind::Snapshot,
        id,
        &[(99, 10), (98, 5)],
        &[(101, 9), (102, 7)],
    )
}

fn delta(id: u64) -> BookUpdate {
    book_update(UpdateKind::Delta, id, &[(99, 13), (98, 0)], &[(101, 7)])
}

fn event(symbol: &str, session_id: Uuid, sequence: u64, data: MarketData) -> FeedInput {
    FeedInput::Event(Box::new(MarketEvent {
        venue: MarketVenue::Bybit,
        provider_id: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: symbol.into(),
        base: symbol[..3].into(),
        quote: "USDT".into(),
        session_id,
        frame_sequence: sequence,
        event_index: 0,
        adapter_version: "test".into(),
        received_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(sequence as i64)),
        exchange_at: None,
        exchange_time_ms: Some(sequence as i64 * 1000),
        exchange_sequence: Some(sequence),
        data,
    }))
}

fn listener() -> IngestListener {
    IngestListener::new(Arc::new(IngestHandler::default()))
}

fn key(symbol: &str) -> InstrumentKey {
    InstrumentKey {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: symbol.into(),
    }
}

fn trade() -> MarketData {
    MarketData::Trade(Trade {
        execution: Execution::Individual,
        id: "1".into(),
        side: Side::Buy,
        price: d(100),
        qty: d(1),
        executed_at_ms: 1000,
        block_trade: Some(false),
    })
}

#[test]
fn delta_before_snapshot() -> Result<(), Box<dyn std::error::Error>> {
    let mut book = Book::default();
    assert_eq!(book.apply(delta(2)), Err(BookError::MissingSnapshot));
    assert!(book.state().is_none());
    let state = book.apply(snapshot(3))?;
    assert_eq!(state.bids.get(&d(99)), Some(&d(10)));
    Ok(())
}

#[test]
fn zero_deletes_level() -> Result<(), Box<dyn std::error::Error>> {
    let mut book = Book::default();
    book.apply(snapshot(1))?;
    let state = book.apply(delta(2))?;
    assert_eq!(state.bids.get(&d(98)), None);
    assert_eq!(state.bids.get(&d(99)), Some(&d(13)));
    assert_eq!(state.asks.get(&d(101)), Some(&d(7)));
    assert_eq!(state.asks.get(&d(102)), Some(&d(7)));
    Ok(())
}

#[test]
fn restart_resets_book() -> Result<(), Box<dyn std::error::Error>> {
    let mut book = Book::default();
    book.apply(snapshot(10))?;
    let state = book.apply(book_update(
        UpdateKind::Snapshot,
        1,
        &[(100, 1)],
        &[(102, 2)],
    ))?;
    assert_eq!(state.bids.len(), 1);
    assert_eq!(state.asks.len(), 1);
    assert_eq!(state.bids.get(&d(99)), None);
    assert_eq!(state.update_id, Some(1));
    Ok(())
}

#[test]
fn old_session_is_ignored() -> Result<(), Box<dyn std::error::Error>> {
    let listener = listener();
    let first = Uuid::new_v4();
    let next = Uuid::new_v4();
    listener.listen(event("BTCUSDT", first, 1, MarketData::Book(snapshot(1))))?;
    listener.listen(event("BTCUSDT", next, 1, MarketData::Book(snapshot(1))))?;
    let old = listener.listen(event("BTCUSDT", first, 2, MarketData::Book(delta(2))))?;
    assert!(old.ignored);
    assert_eq!(old.session_id, next);
    assert_eq!(old.book.ok_or("нет книги")?.bids.get(&d(99)), Some(&d(10)));
    Ok(())
}

#[test]
fn gap_suppresses_signals() -> Result<(), Box<dyn std::error::Error>> {
    let listener = listener();
    let session = Uuid::new_v4();
    listener.listen(event("BTCUSDT", session, 1, trade()))?;
    let ready = listener.listen(event("BTCUSDT", session, 2, MarketData::Book(snapshot(1))))?;
    assert!(ready.flow_usable && ready.book_usable);
    listener.listen(FeedInput::Gap {
        key: key("BTCUSDT"),
        session_id: session,
        channel: SourceChannel::All,
    })?;
    let next = listener.listen(event("BTCUSDT", session, 3, MarketData::Book(delta(2))))?;
    assert!(!next.book_usable && !next.flow_usable);
    assert!(next.book.is_none());
    let snapshot = listener.listen(event("BTCUSDT", session, 4, MarketData::Book(snapshot(3))))?;
    assert!(snapshot.book.is_some());
    assert!(!snapshot.flow_usable && !snapshot.book_usable);
    Ok(())
}

#[test]
fn ticker_preserves_missing_fields() -> Result<(), Box<dyn std::error::Error>> {
    let listener = listener();
    let session = Uuid::new_v4();
    listener.listen(event(
        "BTCUSDT",
        session,
        1,
        MarketData::Ticker(TickerUpdate {
            update_kind: UpdateKind::Snapshot,
            mark_price: Some(d(100)),
            index_price: Some(d(99)),
            funding_rate: None,
            open_interest: Some(d(1000)),
            single_open_interest: None,
        }),
    ))?;
    let result = listener.listen(event(
        "BTCUSDT",
        session,
        2,
        MarketData::Ticker(TickerUpdate {
            update_kind: UpdateKind::Delta,
            mark_price: Some(d(101)),
            index_price: None,
            funding_rate: None,
            open_interest: None,
            single_open_interest: None,
        }),
    ))?;
    let ticker = result.ticker.ok_or("нет тикера")?;
    let index = ticker.index_price.ok_or("нет сохранённого index price")?;
    assert_eq!(index.value, d(99));
    assert_eq!(index.exchange_time_ms, Some(1000));
    let mark = ticker.mark_price.ok_or("нет цены")?;
    assert_eq!(mark.value, d(101));
    assert_eq!(mark.exchange_time_ms, Some(2000));
    assert_eq!(ticker.open_interest.ok_or("нет OI")?.value, d(1000));
    Ok(())
}

#[test]
fn eth_gap_does_not_invalidate_btc() -> Result<(), Box<dyn std::error::Error>> {
    let listener = listener();
    let session = Uuid::new_v4();
    for symbol in ["BTCUSDT", "ETHUSDT"] {
        listener.listen(event(symbol, session, 1, trade()))?;
        assert!(
            listener
                .listen(event(symbol, session, 2, MarketData::Book(snapshot(1))))?
                .book_usable
        );
    }
    let eth = listener.listen(FeedInput::Gap {
        key: key("ETHUSDT"),
        session_id: session,
        channel: SourceChannel::Book,
    })?;
    assert!(eth.flow_usable && !eth.book_usable);
    let btc = listener.listen(event("BTCUSDT", session, 3, MarketData::Book(delta(2))))?;
    assert!(btc.flow_usable && btc.book_usable);
    assert_eq!(btc.book.ok_or("нет книги")?.bids.get(&d(99)), Some(&d(13)));
    let eth = listener.listen(event("ETHUSDT", session, 3, MarketData::Book(delta(2))))?;
    assert!(eth.flow_usable && !eth.book_usable);
    let eth = listener.listen(event("ETHUSDT", session, 4, MarketData::Book(snapshot(3))))?;
    assert!(eth.book_usable);
    Ok(())
}

#[test]
fn crossed_or_conflicting_book_requires_snapshot() -> Result<(), Box<dyn std::error::Error>> {
    let mut book = Book::default();
    book.apply(snapshot(10))?;
    let first = book.apply(delta(11))?;
    assert_eq!(book.apply(delta(11))?, first);
    assert_eq!(
        book.apply(book_update(UpdateKind::Delta, 11, &[(99, 14)], &[])),
        Err(BookError::ConflictingUpdate)
    );
    assert!(book.state().is_none());
    assert_eq!(book.apply(delta(12)), Err(BookError::MissingSnapshot));
    book.apply(snapshot(13))?;
    assert_eq!(
        book.apply(book_update(UpdateKind::Delta, 14, &[(103, 1)], &[])),
        Err(BookError::CrossedBook)
    );
    assert!(book.state().is_none());
    book.apply(snapshot(15))?;
    assert_eq!(book.apply(delta(14)), Err(BookError::RegressedVersion));
    Ok(())
}

#[test]
fn explicit_session_requires_subscription_confirmation() -> Result<(), Box<dyn std::error::Error>> {
    let listener = listener();
    let session = Uuid::new_v4();
    listener.listen(FeedInput::Begin {
        key: key("BTCUSDT"),
        session_id: session,
    })?;
    listener.listen(event("BTCUSDT", session, 1, trade()))?;
    let before = listener.listen(event("BTCUSDT", session, 2, MarketData::Book(snapshot(1))))?;
    assert!(before.book.is_some());
    assert!(!before.transport_ready && !before.flow_usable && !before.book_usable);
    let ready = listener.listen(FeedInput::Subscribed {
        key: key("BTCUSDT"),
        session_id: session,
    })?;
    assert!(ready.transport_ready && ready.flow_usable && ready.book_usable);
    Ok(())
}

#[test]
fn conflicting_trade_invalidates_flow_until_reconnect() -> Result<(), Box<dyn std::error::Error>> {
    let listener = listener();
    let session = Uuid::new_v4();
    listener.listen(event("BTCUSDT", session, 1, trade()))?;
    listener.listen(event("BTCUSDT", session, 2, MarketData::Book(snapshot(1))))?;
    let duplicate = listener.listen(event("BTCUSDT", session, 3, trade()))?;
    assert!(duplicate.ignored && duplicate.flow_usable);
    let MarketData::Trade(mut conflicting) = trade() else {
        return Err("нет сделки".into());
    };
    conflicting.price = d(101);
    let degraded = listener.listen(event("BTCUSDT", session, 4, MarketData::Trade(conflicting)))?;
    assert!(!degraded.flow_usable && !degraded.book_usable);
    assert_eq!(degraded.book_quality, Quality::Ready);
    let new_session = Uuid::new_v4();
    let MarketData::Trade(mut fresh) = trade() else {
        return Err("нет сделки".into());
    };
    fresh.id = "2".into();
    let fresh = listener.listen(event("BTCUSDT", new_session, 1, MarketData::Trade(fresh)))?;
    assert!(fresh.flow_usable && !fresh.book_usable);
    Ok(())
}

#[tokio::test]
async fn reconnect_requires_fresh_snapshot_on_recorded_frames()
-> Result<(), Box<dyn std::error::Error>> {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::{sync::atomic::Ordering, time::Duration};
    use tokio::{net::TcpListener, sync::watch, time::timeout};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let dir = tempfile::tempdir()?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (stop, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", server.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let ready = config.ready.clone();
    let listener = Arc::new(listener());
    let task = tokio::spawn(record_with_listener(config, listener.clone()));
    let mut first =
        accept_async(timeout(Duration::from_secs(5), server.accept()).await??.0).await?;
    first.next().await.ok_or("нет подписки")??;
    let ack = r#"{"op":"subscribe","success":true,"req_id":"1"}"#;
    first.send(Message::text(ack)).await?;
    first
        .send(Message::text(include_str!("fixtures/bybit-trade.json")))
        .await?;
    first
        .send(Message::text(include_str!("fixtures/book.json")))
        .await?;
    timeout(Duration::from_secs(3), async {
        while !ready.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    first.close(None).await?;

    let mut second =
        accept_async(timeout(Duration::from_secs(5), server.accept()).await??.0).await?;
    second.next().await.ok_or("нет повторной подписки")??;
    let path = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "zst"))
        .ok_or("нет закрытого сегмента")?;
    let old = read_segment(&path)?.first().ok_or("нет кадра")?.session_id;
    second.send(Message::text(ack)).await?;
    let mut new_trade: Value = serde_json::from_str(include_str!("fixtures/bybit-trade.json"))?;
    new_trade["data"][0]["i"] = json!("new-trade");
    second.send(Message::text(new_trade.to_string())).await?;
    new_trade["data"][0]["i"] = json!("second-new-trade");
    second.send(Message::text(new_trade.to_string())).await?;
    let mut book: Value = serde_json::from_str(include_str!("fixtures/book.json"))?;
    book["type"] = json!("delta");
    book["data"]["u"] = json!(2);
    book["data"]["seq"] = json!(13);
    second.send(Message::text(book.to_string())).await?;
    timeout(Duration::from_secs(3), async {
        loop {
            let state = listener.listen(event("BTCUSDT", old, 999, MarketData::Book(delta(99))))?;
            if state.ignored && state.transport_ready && state.book_quality == Quality::Recovering {
                assert!(!state.book_usable && state.book.is_none());
                break Ok::<_, whales::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    book["type"] = json!("snapshot");
    book["data"]["u"] = json!(3);
    book["data"]["seq"] = json!(14);
    second.send(Message::text(book.to_string())).await?;
    timeout(Duration::from_secs(3), async {
        loop {
            let state =
                listener.listen(event("BTCUSDT", old, 1000, MarketData::Book(delta(100))))?;
            if state.ignored && state.book_usable {
                break Ok::<_, whales::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    stop.send(true)?;
    task.await??;
    Ok(())
}

fn timed(input: FeedInput, at: std::time::Instant) -> FeedInput {
    match input {
        FeedInput::Event(event) => FeedInput::TimedEvent { event, at },
        other => other,
    }
}

#[test]
fn silent_book_expires_without_disabling_fresh_trades_or_other_symbol()
-> Result<(), Box<dyn std::error::Error>> {
    use std::time::{Duration, Instant};
    let listener = listener();
    let now = Instant::now();
    let session = Uuid::new_v4();
    for symbol in ["BTCUSDT", "ETHUSDT"] {
        listener.listen(FeedInput::Begin {
            key: key(symbol),
            session_id: session,
        })?;
        listener.listen(FeedInput::SubscribedAt {
            key: key(symbol),
            session_id: session,
            at: now,
        })?;
        listener.listen(timed(event(symbol, session, 1, trade()), now))?;
        listener.listen(timed(
            event(symbol, session, 2, MarketData::Book(snapshot(1))),
            now,
        ))?;
    }
    let fresh = now + Duration::from_secs(4);
    listener.listen(timed(
        event("BTCUSDT", session, 3, MarketData::Book(delta(2))),
        fresh,
    ))?;
    let tick = now + Duration::from_secs(6);
    let eth = listener.listen(FeedInput::Tick {
        key: key("ETHUSDT"),
        session_id: session,
        at: tick,
    })?;
    assert_eq!(eth.book_quality, Quality::Stale);
    assert!(eth.request_book_recovery);
    assert!(eth.flow_usable && !eth.book_usable && eth.book.is_none());
    let btc = listener.listen(FeedInput::Tick {
        key: key("BTCUSDT"),
        session_id: session,
        at: tick,
    })?;
    assert!(btc.book_usable && btc.flow_usable);
    assert!(!btc.request_book_recovery);
    let eth = listener.listen(timed(
        event("ETHUSDT", session, 3, MarketData::Book(delta(2))),
        tick,
    ))?;
    assert!(!eth.book_usable);
    let eth = listener.listen(timed(
        event("ETHUSDT", session, 4, MarketData::Book(snapshot(3))),
        tick,
    ))?;
    assert!(eth.book_usable);
    Ok(())
}

#[test]
fn trade_silence_blocks_flow_and_liquidation_silence_is_not_a_gap()
-> Result<(), Box<dyn std::error::Error>> {
    use std::time::{Duration, Instant};
    let listener = listener();
    let now = Instant::now();
    let session = Uuid::new_v4();
    listener.listen(FeedInput::Begin {
        key: key("BTCUSDT"),
        session_id: session,
    })?;
    listener.listen(FeedInput::SubscribedAt {
        key: key("BTCUSDT"),
        session_id: session,
        at: now,
    })?;
    listener.listen(timed(event("BTCUSDT", session, 1, trade()), now))?;
    listener.listen(timed(
        event("BTCUSDT", session, 2, MarketData::Book(snapshot(1))),
        now + Duration::from_secs(29),
    ))?;
    let state = listener.listen(FeedInput::Tick {
        key: key("BTCUSDT"),
        session_id: session,
        at: now + Duration::from_secs(31),
    })?;
    assert_eq!(state.trades_quality, Quality::Stale);
    assert!(state.request_trade_reconnect);
    assert_eq!(state.book_quality, Quality::Ready);
    assert_ne!(state.liquidation_quality, Quality::Stale);
    assert!(!state.flow_usable && !state.book_usable);
    let MarketData::Trade(mut fresh) = trade() else {
        return Err("нет сделки".into());
    };
    fresh.id = "2".into();
    let state = listener.listen(timed(
        event("BTCUSDT", session, 3, MarketData::Trade(fresh)),
        now + Duration::from_secs(32),
    ))?;
    assert!(!state.flow_usable);
    Ok(())
}

#[tokio::test]
async fn bybit_recovers_only_invalid_book_after_confirmed_resubscribe()
-> Result<(), Box<dyn std::error::Error>> {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::{
        sync::atomic::Ordering,
        time::{Duration, Instant},
    };
    use tokio::{net::TcpListener, sync::watch, time::timeout};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let dir = tempfile::tempdir()?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (stop, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", server.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let ready = config.ready.clone();
    let listener = Arc::new(listener());
    let task = tokio::spawn(record_with_listener(config, listener.clone()));
    let mut socket =
        accept_async(timeout(Duration::from_secs(5), server.accept()).await??.0).await?;
    socket.next().await.ok_or("нет подписки")??;
    socket
        .send(Message::text(
            r#"{"op":"subscribe","success":true,"req_id":"1"}"#,
        ))
        .await?;
    for symbol in ["BTCUSDT", "ETHUSDT"] {
        let trade = include_str!("fixtures/bybit-trade.json").replace("BTCUSDT", symbol);
        let book = include_str!("fixtures/book.json").replace("BTCUSDT", symbol);
        socket.send(Message::text(trade)).await?;
        socket.send(Message::text(book)).await?;
    }
    let state = |symbol| {
        listener.listen(FeedInput::Tick {
            key: key(symbol),
            session_id: Uuid::nil(),
            at: Instant::now(),
        })
    };
    timeout(Duration::from_secs(3), async {
        while !(ready.load(Ordering::Acquire)
            && state("BTCUSDT")?.book_usable
            && state("ETHUSDT")?.book_usable)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, whales::Error>(())
    })
    .await??;
    let mut eth: Value =
        serde_json::from_str(&include_str!("fixtures/book.json").replace("BTCUSDT", "ETHUSDT"))?;
    eth["type"] = json!("delta");
    eth["data"]["u"] = json!(2);
    eth["data"]["seq"] = json!(13);
    eth["data"]["b"] = json!([["103", "1"]]);
    eth["data"]["a"] = json!([]);
    socket.send(Message::text(eth.to_string())).await?;
    let unsub: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .ok_or("нет отписки")??
            .to_text()?,
    )?;
    assert_eq!(unsub["op"], "unsubscribe");
    assert_eq!(unsub["args"], json!(["orderbook.50.ETHUSDT"]));
    assert!(state("BTCUSDT")?.book_usable);
    assert!(!state("ETHUSDT")?.book_usable);
    socket
        .send(Message::text(
            json!({"op":"unsubscribe","success":true,"req_id":unsub["req_id"]}).to_string(),
        ))
        .await?;
    let sub: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .ok_or("нет подписки")??
            .to_text()?,
    )?;
    assert_eq!(sub["op"], "subscribe");
    assert_eq!(sub["args"], json!(["orderbook.50.ETHUSDT"]));
    let mut book: Value = serde_json::from_str(include_str!("fixtures/book.json"))?;
    book["data"]["u"] = json!(3);
    book["data"]["seq"] = json!(14);
    let early = book.to_string().replace("BTCUSDT", "ETHUSDT");
    socket.send(Message::text(early.clone())).await?;
    socket.send(Message::text(book.to_string())).await?;
    timeout(Duration::from_secs(3), async {
        loop {
            let btc = state("BTCUSDT")?;
            if btc
                .book
                .as_ref()
                .is_some_and(|book| book.update_id == Some(3))
            {
                assert!(btc.book_usable);
                assert!(!state("ETHUSDT")?.book_usable);
                break Ok::<_, whales::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    socket
        .send(Message::text(
            json!({"op":"subscribe","success":true,"req_id":sub["req_id"]}).to_string(),
        ))
        .await?;
    socket.send(Message::text(early)).await?;
    timeout(Duration::from_secs(3), async {
        while !state("ETHUSDT")?.book_usable {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, whales::Error>(())
    })
    .await??;
    assert!(ready.load(Ordering::Acquire) && state("BTCUSDT")?.book_usable);
    stop.send(true)?;
    task.await??;
    let path = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "zst"))
        .ok_or("нет архива")?;
    let frames = read_segment(&path)?;
    assert!(
        frames
            .iter()
            .any(|frame| frame.payload.contains("whales-recover-"))
    );
    let replayed = replay(ReplayInput {
        segments: vec![path],
    })?;
    assert!(
        replayed
            .entries
            .iter()
            .any(|entry| matches!(entry, ReplayEntry::Gap { reason, .. }
        if reason.contains("Повторная подписка") && reason.contains("ETHUSDT")))
    );
    assert!(
        !replayed
            .entries
            .iter()
            .any(|entry| matches!(entry,ReplayEntry::Gap{reason,..} if reason.contains("op")))
    );
    Ok(())
}

#[tokio::test]
async fn coinbase_recovers_one_book_from_membership_ack() -> Result<(), Box<dyn std::error::Error>>
{
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::{
        sync::atomic::Ordering,
        time::{Duration, Instant},
    };
    use tokio::{net::TcpListener, sync::watch, time::timeout};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let dir = tempfile::tempdir()?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (stop, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Coinbase,
        format!("ws://{}", server.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let ready = config.ready.clone();
    let listener = Arc::new(listener());
    let task = tokio::spawn(record_with_listener(config, listener.clone()));
    let mut socket =
        accept_async(timeout(Duration::from_secs(5), server.accept()).await??.0).await?;
    socket.next().await.ok_or("нет подписки")??;
    let ack: Value = serde_json::from_str(include_str!("fixtures/coinbase-ack.json"))?;
    socket.send(Message::text(ack.to_string())).await?;
    for symbol in ["BTC-USD", "ETH-USD"] {
        socket
            .send(Message::text(
                include_str!("fixtures/coinbase-match.json").replace("BTC-USD", symbol),
            ))
            .await?;
        socket.send(Message::text(json!({"type":"snapshot","product_id":symbol,"bids":[["99","1"]],"asks":[["101","1"]]}).to_string())).await?;
    }
    let state = |symbol: &str| {
        listener.listen(FeedInput::Tick {
            key: InstrumentKey {
                venue: MarketVenue::Coinbase,
                market: MarketKind::Spot,
                symbol: symbol.into(),
            },
            session_id: Uuid::nil(),
            at: Instant::now(),
        })
    };
    timeout(Duration::from_secs(3), async {
        while !(ready.load(Ordering::Acquire)
            && state("BTC-USD")?.book_usable
            && state("ETH-USD")?.book_usable)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, whales::Error>(())
    })
    .await??;
    socket.send(Message::text(json!({"type":"l2update","product_id":"ETH-USD","time":"2026-12-30T00:00:00Z","changes":[["buy","103","1"]]}).to_string())).await?;
    let unsubscribe: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .ok_or("нет отписки")??
            .to_text()?,
    )?;
    assert_eq!(unsubscribe["type"], "unsubscribe");
    assert_eq!(unsubscribe["product_ids"], json!(["ETH-USD"]));
    assert_eq!(unsubscribe["channels"], json!(["level2_batch"]));
    assert!(state("BTC-USD")?.book_usable);
    assert!(!state("ETH-USD")?.book_usable);
    let mut partial = ack.clone();
    for channel in partial["channels"]
        .as_array_mut()
        .ok_or("список подписок")?
    {
        if channel["name"] == "level2_50" || channel["name"] == "level2_batch" {
            channel["product_ids"] = json!(["BTC-USD"]);
        }
    }
    socket.send(Message::text(partial.to_string())).await?;
    let subscribe: Value = serde_json::from_str(
        timeout(Duration::from_secs(3), socket.next())
            .await?
            .ok_or("нет подписки")??
            .to_text()?,
    )?;
    assert_eq!(subscribe["type"], "subscribe");
    assert_eq!(subscribe["product_ids"], json!(["ETH-USD"]));
    let early =
        json!({"type":"snapshot","product_id":"ETH-USD","bids":[["98","2"]],"asks":[["101","1"]]});
    socket.send(Message::text(early.to_string())).await?;
    socket.send(Message::text(json!({"type":"snapshot","product_id":"BTC-USD","bids":[["99","5"]],"asks":[["101","1"]]}).to_string())).await?;
    timeout(Duration::from_secs(3), async {
        loop {
            let btc = state("BTC-USD")?;
            if btc
                .book
                .as_ref()
                .is_some_and(|book| book.bids.get(&d(99)) == Some(&d(5)))
            {
                assert!(btc.book_usable);
                assert!(!state("ETH-USD")?.book_usable);
                break Ok::<_, whales::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    socket.send(Message::text(ack.to_string())).await?;
    socket.send(Message::text(early.to_string())).await?;
    timeout(Duration::from_secs(3), async {
        while !state("ETH-USD")?.book_usable {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, whales::Error>(())
    })
    .await??;
    assert!(ready.load(Ordering::Acquire) && state("BTC-USD")?.book_usable);
    stop.send(true)?;
    task.await??;
    let path = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "zst"))
        .ok_or("нет архива")?;
    let report = replay(ReplayInput {
        segments: vec![path],
    })?;
    assert!(
        report
            .entries
            .iter()
            .any(|entry| matches!(entry,ReplayEntry::Gap{reason,..} if reason.contains("ETH-USD")))
    );
    assert!(
        !report
            .entries
            .iter()
            .any(|entry| matches!(entry,ReplayEntry::Gap{reason,..} if reason.contains("BTC-USD")))
    );
    Ok(())
}

#[test]
fn coinbase_heartbeat_detects_unreconciled_matches_per_symbol()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = listener();
    let session = Uuid::new_v4();
    let source = |symbol: &str, seq: u64, data: MarketData| {
        let FeedInput::Event(mut event) = event(
            if symbol == "BTC-USD" {
                "BTCUSDT"
            } else {
                "ETHUSDT"
            },
            session,
            seq,
            data,
        ) else {
            unreachable!()
        };
        event.venue = MarketVenue::Coinbase;
        event.provider_id = MarketVenue::Coinbase;
        event.market = MarketKind::Spot;
        event.symbol = symbol.into();
        event.quote = "USD".into();
        FeedInput::Event(event)
    };
    for symbol in ["BTC-USD", "ETH-USD"] {
        listener.listen(source(symbol, 1, trade()))?;
        assert!(
            listener
                .listen(source(symbol, 2, MarketData::Book(snapshot(1))))?
                .book_usable
        );
    }
    let one = listener.listen(source(
        "BTC-USD",
        3,
        MarketData::Heartbeat { last_trade_id: 2 },
    ))?;
    assert!(one.flow_usable, "один heartbeat может опередить сообщение");
    let two = listener.listen(source(
        "BTC-USD",
        4,
        MarketData::Heartbeat { last_trade_id: 3 },
    ))?;
    assert_eq!(two.trades_quality, Quality::Degraded);
    assert!(!two.flow_usable && !two.book_usable);
    let unaffected = listener.listen(source(
        "ETH-USD",
        3,
        MarketData::Heartbeat { last_trade_id: 1 },
    ))?;
    assert!(unaffected.flow_usable && unaffected.book_usable);
    Ok(())
}

#[test]
fn reconnect_after_trade_gap_requires_ack_and_warmup() -> Result<(), Box<dyn std::error::Error>> {
    use std::time::{Duration, Instant};
    let listener = listener();
    let now = Instant::now();
    let old = Uuid::new_v4();
    let new = Uuid::new_v4();
    let key = key("BTCUSDT");
    listener.listen(FeedInput::Begin {
        key: key.clone(),
        session_id: old,
    })?;
    listener.listen(FeedInput::SubscribedAt {
        key: key.clone(),
        session_id: old,
        at: now,
    })?;
    listener.listen(timed(event("BTCUSDT", old, 1, trade()), now))?;
    listener.listen(FeedInput::Gap {
        key: key.clone(),
        session_id: old,
        channel: SourceChannel::Trades,
    })?;
    listener.listen(FeedInput::Begin {
        key: key.clone(),
        session_id: new,
    })?;
    let MarketData::Trade(mut fresh) = trade() else {
        return Err("нет сделки".into());
    };
    fresh.id = "2".into();
    listener.listen(timed(
        event("BTCUSDT", new, 1, MarketData::Trade(fresh.clone())),
        now + Duration::from_secs(1),
    ))?;
    let ack = listener.listen(FeedInput::SubscribedAt {
        key: key.clone(),
        session_id: new,
        at: now + Duration::from_secs(2),
    })?;
    assert!(
        !ack.flow_usable,
        "pre-ACK trades cannot establish continuity"
    );
    fresh.id = "3".into();
    let first = listener.listen(timed(
        event("BTCUSDT", new, 2, MarketData::Trade(fresh.clone())),
        now + Duration::from_secs(3),
    ))?;
    assert_eq!(first.trades_quality, Quality::WarmingUp);
    assert!(!first.flow_usable);
    let warm = listener.listen(FeedInput::Tick {
        key: key.clone(),
        session_id: new,
        at: now + Duration::from_millis(3999),
    })?;
    assert!(!warm.flow_usable);
    let one = listener.listen(FeedInput::Tick {
        key: key.clone(),
        session_id: new,
        at: now + Duration::from_secs(4),
    })?;
    assert!(
        !one.flow_usable,
        "one trade and timer do not establish readiness"
    );
    let repeated = listener.listen(timed(
        event("BTCUSDT", new, 3, MarketData::Trade(fresh.clone())),
        now + Duration::from_millis(4100),
    ))?;
    assert!(repeated.ignored && !repeated.flow_usable);
    fresh.id = "4".into();
    listener.listen(timed(
        event("BTCUSDT", new, 4, MarketData::Trade(fresh)),
        now + Duration::from_millis(4200),
    ))?;
    let ready = listener.listen(FeedInput::Tick {
        key,
        session_id: new,
        at: now + Duration::from_secs(5),
    })?;
    assert!(ready.flow_usable);
    assert!(!ready.book_usable);
    Ok(())
}

#[tokio::test]
async fn silent_trade_channel_reconnects_with_live_neighbor()
-> Result<(), Box<dyn std::error::Error>> {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::{sync::atomic::Ordering, time::Duration};
    use tokio::{net::TcpListener, sync::watch, time::timeout};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let dir = tempfile::tempdir()?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (stop, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Binance,
        format!("ws://{}", server.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let ready = config.ready.clone();
    let ingest = Arc::new(listener());
    let task = tokio::spawn(record_with_listener(config, ingest.clone()));
    let mut first = accept_async(server.accept().await?.0).await?;
    first.next().await.ok_or("нет подписки")??;
    let ack = r#"{"id":1,"result":null}"#;
    first.send(Message::text(ack)).await?;
    let trade_json = include_str!("fixtures/binance-aggregate.json");
    first.send(Message::text(trade_json)).await?;
    let mut neighbor: Value = serde_json::from_str(trade_json)?;
    neighbor["s"] = json!("ETHUSDT");
    let mut ids = 100;
    timeout(Duration::from_secs(36), async {
        loop {
            tokio::select! {
                msg=first.next()=> {
                    assert!(matches!(msg, Some(Ok(Message::Close(_))) | None));
                    break Ok::<_, Box<dyn std::error::Error>>(());
                }
                _=tokio::time::sleep(Duration::from_millis(200))=>{
                    ids+=1;
                    neighbor["a"]=json!(ids);
                    neighbor["f"]=json!(ids*4);
                    neighbor["l"]=json!(ids*4+3);
                    first.send(Message::text(neighbor.to_string())).await?;
                    assert!(ready.load(Ordering::Acquire));
                }
            }
        }
    })
    .await??;
    let mut second =
        accept_async(timeout(Duration::from_secs(5), server.accept()).await??.0).await?;
    second.next().await.ok_or("нет новой подписки")??;
    let path = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "zst"))
        .ok_or("нет закрытого сегмента")?;
    let frames = whales::read_segment(&path)?;
    assert!(frames.len() > 100);
    let old = frames[0].session_id;
    let manifest: Value = serde_json::from_slice(&std::fs::read(path.with_extension("json"))?)?;
    assert_eq!(manifest["end"], "trades_recovery");
    second.send(Message::text(ack)).await?;
    let mut fresh: Value = serde_json::from_str(trade_json)?;
    fresh["a"] = json!(999);
    second.send(Message::text(fresh.to_string())).await?;
    let mut old_event = event("BTCUSDT", old, 999, trade());
    if let FeedInput::Event(ref mut event) = old_event {
        event.venue = whales::MarketVenue::Binance;
        event.provider_id = whales::MarketVenue::Binance;
    }
    let first_state = timeout(Duration::from_secs(2), async {
        loop {
            let state = ingest.listen(match &old_event {
                FeedInput::Event(event) => FeedInput::Event(event.clone()),
                _ => unreachable!(),
            })?;
            if state.transport_ready && state.ignored {
                break Ok::<_, whales::Error>(state);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    assert!(!first_state.flow_usable);
    fresh["a"] = json!(1000);
    fresh["f"] = json!(4000);
    fresh["l"] = json!(4003);
    second.send(Message::text(fresh.to_string())).await?;
    timeout(Duration::from_secs(4), async {
        loop {
            let state = ingest.listen(match &old_event {
                FeedInput::Event(event) => FeedInput::Event(event.clone()),
                _ => unreachable!(),
            })?;
            if state.flow_usable {
                assert_ne!(state.session_id, old);
                break Ok::<_, whales::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    stop.send(true)?;
    task.await??;
    Ok(())
}
