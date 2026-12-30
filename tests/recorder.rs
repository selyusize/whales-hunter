use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::{net::TcpListener, sync::watch, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use whales::{RecorderConfig, Venue, read_segment, record};

const ACK: &str = r#"{"op":"subscribe","success":true,"req_id":"1"}"#;
const BOOK: &str = include_str!("fixtures/book.json");
const TICKER: &str = include_str!("fixtures/ticker.json");
const LIQUIDATION: &str = include_str!("fixtures/liquidation.json");

#[tokio::test]
async fn records_before_decode() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (stop, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", server.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let task = tokio::spawn(record(config));
    let mut socket = accept_async(server.accept().await?.0).await?;
    let request = socket.next().await.ok_or("нет подписки")??;
    let args: serde_json::Value = serde_json::from_str(request.to_text()?)?;
    assert_eq!(args["args"].as_array().ok_or("каналы")?.len(), 8);
    let input = [ACK, BOOK, TICKER, LIQUIDATION, BOOK, "{broken"];
    for frame in input {
        socket.send(Message::text(frame)).await?;
    }
    timeout(Duration::from_secs(3), socket.next()).await?;
    stop.send(true)?;
    task.await??;
    let path = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|ext| ext == "zst"))
        .ok_or("нет сегмента")?;
    let frames = read_segment(&path)?;
    assert_eq!(frames.len(), input.len());
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(frame.payload.as_bytes(), input[index].as_bytes());
        assert_eq!(frame.sequence, index as u64 + 1);
        assert_eq!(frame.session_id, frames[0].session_id);
    }
    let mut damaged = std::fs::read(&path)?;
    damaged.pop();
    std::fs::write(&path, damaged)?;
    assert!(matches!(read_segment(&path), Err(whales::Error::Integrity)));
    Ok(())
}

#[tokio::test]
async fn reconnect_requires_both_hyperliquid_acknowledgements()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (stop, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Hyperliquid,
        format!("ws://{}", server.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    let ready = config.ready.clone();
    let task = tokio::spawn(record(config));
    for session in 0..2 {
        let mut socket =
            accept_async(timeout(Duration::from_secs(4), server.accept()).await??.0).await?;
        for coin in ["BTC", "ETH"] {
            let request = socket.next().await.ok_or("нет подписки")??;
            let msg: serde_json::Value = serde_json::from_str(request.to_text()?)?;
            assert_eq!(msg["subscription"]["coin"], coin);
        }
        let ack = include_str!("fixtures/hyperliquid-ack.json");
        socket.send(Message::text(ack)).await?;
        socket.send(Message::text(ack)).await?;
        socket.send(Message::Ping(vec![1].into())).await?;
        timeout(Duration::from_secs(2), socket.next())
            .await?
            .ok_or("нет pong")??;
        assert!(!ready.load(std::sync::atomic::Ordering::Acquire));
        socket
            .send(Message::text(ack.replace("BTC", "ETH")))
            .await?;
        timeout(Duration::from_secs(2), async {
            while !ready.load(std::sync::atomic::Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        if session == 0 {
            socket.close(None).await?;
        } else {
            stop.send(true)?;
        }
    }
    task.await??;
    let mut sessions = std::collections::HashSet::new();
    for entry in std::fs::read_dir(dir.path())? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "zst") {
            let frames = read_segment(&path)?;
            assert_eq!(frames.len(), 3);
            assert_eq!(frames[0].sequence, 1);
            sessions.insert(frames[0].session_id);
        }
    }
    assert_eq!(sessions.len(), 2);
    Ok(())
}

#[tokio::test]
async fn confirms_coinbase_batch_alias() -> Result<(), Box<dyn std::error::Error>> {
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
    let task = tokio::spawn(record(config));
    let mut socket = accept_async(server.accept().await?.0).await?;
    let msg = socket.next().await.ok_or("нет подписки")??;
    let request: serde_json::Value = serde_json::from_str(msg.to_text()?)?;
    assert_eq!(
        request["channels"],
        serde_json::json!(["matches", "level2_batch", "heartbeat"])
    );
    socket
        .send(Message::text(include_str!("fixtures/coinbase-ack.json")))
        .await?;
    timeout(Duration::from_secs(2), async {
        while !ready.load(std::sync::atomic::Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    stop.send(true)?;
    task.await??;
    Ok(())
}

#[tokio::test]
async fn full_archive_stops_before_readiness() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (_stop, shutdown) = watch::channel(false);
    let mut config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", server.local_addr()?),
        dir.path().into(),
        shutdown,
    );
    config.budget = 1;
    let ready = config.ready.clone();
    let task = tokio::spawn(record(config));
    let mut socket = accept_async(server.accept().await?.0).await?;
    socket.next().await.ok_or("нет подписки")??;
    socket.send(Message::text(ACK)).await?;
    assert!(matches!(
        timeout(Duration::from_secs(3), task).await??,
        Err(whales::Error::Capacity)
    ));
    assert!(!ready.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn rejects_failed_subscription() -> Result<(), Box<dyn std::error::Error>> {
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
    let task = tokio::spawn(record(config));
    let mut socket = accept_async(server.accept().await?.0).await?;
    socket.next().await.ok_or("нет подписки")??;
    socket
        .send(Message::text(
            r#"{"op":"subscribe","success":false,"req_id":"1"}"#,
        ))
        .await?;
    timeout(Duration::from_secs(3), socket.next()).await?;
    assert!(!ready.load(std::sync::atomic::Ordering::Acquire));
    stop.send(true)?;
    task.await??;
    Ok(())
}

#[test]
fn record_only_has_no_trading_credentials() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let endpoint = format!("ws://{}", listener.local_addr()?);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .env_clear()
        .env("WHALES_LIVE", dir.path())
        .env("WHALES_HEALTH_FILE", dir.path().join("health"))
        .env("WHALES_BYBIT", &endpoint)
        .env("WHALES_BINANCE", &endpoint)
        .env("WHALES_COINBASE", &endpoint)
        .env("WHALES_HYPERLIQUID", &endpoint)
        .env("WHALES_RUN_SECONDS", "1")
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("connecting"));
    Ok(())
}

#[tokio::test]
async fn coinbase_rejects_unsubscribed_product() -> Result<(), Box<dyn std::error::Error>> {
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
    let task = tokio::spawn(record(config));
    let mut socket = accept_async(server.accept().await?.0).await?;
    socket.next().await.ok_or("нет подписки")??;
    socket
        .send(Message::text(include_str!("fixtures/coinbase-ack.json")))
        .await?;
    timeout(Duration::from_secs(2), async {
        while !ready.load(std::sync::atomic::Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let unexpected = r#"{"type":"match","product_id":"SOL-USD","time":"2026-12-30T00:00:00Z"}"#;
    socket.send(Message::text(unexpected)).await?;
    let disconnected = timeout(Duration::from_secs(2), socket.next()).await;
    stop.send(true)?;
    task.await??;
    assert!(
        disconnected.is_ok(),
        "Неподписанный инструмент не должен приниматься"
    );
    let path = std::fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "zst"))
        .ok_or("нет сегмента")?;
    let frames = read_segment(&path)?;
    assert_eq!(frames.last().ok_or("нет кадра")?.payload, unexpected);
    Ok(())
}
