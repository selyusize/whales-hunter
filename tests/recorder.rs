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

#[tokio::test]
async fn storage_replacement_stops_recording() -> Result<(), Box<dyn std::error::Error>> {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    std::fs::create_dir(&live)?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (_stop, shutdown) = watch::channel(false);
    let config = RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", server.local_addr()?),
        live.clone(),
        shutdown,
    );
    let ready = config.ready.clone();
    let task = tokio::spawn(record(config));
    let mut socket = accept_async(server.accept().await?.0).await?;
    socket.next().await.ok_or("нет подписки")??;
    socket.send(Message::text(ACK)).await?;
    timeout(Duration::from_secs(2), async {
        while !ready.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let detached = dir.path().join("detached");
    std::fs::rename(&live, &detached)?;
    std::fs::create_dir(&live)?;
    let result = timeout(Duration::from_secs(5), task).await;
    assert!(
        matches!(result, Ok(Ok(Err(_)))),
        "recorder must stop even with no new frames"
    );
    assert!(!ready.load(Ordering::Acquire));
    assert_eq!(std::fs::read_dir(&live)?.count(), 0);
    assert!(std::fs::read_dir(&detached)?.any(|entry| entry.is_ok_and(|e| e.path().extension().is_some_and(|ext| ext == "part"))));
    Ok(())
}

#[tokio::test]
async fn rotation_never_reuses_run_id() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    std::fs::create_dir(&live)?;
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_whales"));
    command
        .arg("record-rotating")
        .arg("3")
        .env_clear()
        .env("WHALES_LIVE", &live)
        .env("WHALES_HEALTH_FILE", dir.path().join("health"))
        .env("WHALES_RUN_SECONDS", "2")
        .env("WHALES_BUDGET_GB", "2")
        .stdout(std::process::Stdio::null());
    let mut servers = Vec::new();
    for (venue, subscription_count, acknowledgements) in [
        (
            "BYBIT",
            1,
            vec![ACK, include_str!("fixtures/bybit-trade.json")],
        ),
        (
            "BINANCE",
            1,
            vec![
                r#"{"id":1,"result":null}"#,
                include_str!("fixtures/binance-aggregate.json"),
            ],
        ),
        (
            "COINBASE",
            1,
            vec![
                include_str!("fixtures/coinbase-ack.json"),
                include_str!("fixtures/coinbase-match.json"),
            ],
        ),
        (
            "HYPERLIQUID",
            2,
            vec![
                include_str!("fixtures/hyperliquid-ack.json"),
                r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"trades","coin":"ETH"}}}"#,
                include_str!("fixtures/hyperliquid-trades.json"),
            ],
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        command.env(
            format!("WHALES_{venue}"),
            format!("ws://{}", listener.local_addr()?),
        );
        servers.push(tokio::spawn(async move {
            for _ in 0..4 {
                let (stream, _) = timeout(Duration::from_secs(8), listener.accept()).await??;
                let mut socket = accept_async(stream).await?;
                for _ in 0..subscription_count {
                    socket.next().await.ok_or("нет подписки")??;
                }
                for ack in &acknowledgements {
                    socket.send(Message::text(*ack)).await?;
                }
                while let Some(message) = timeout(Duration::from_secs(5), socket.next()).await? {
                    if matches!(message?, Message::Close(_)) {
                        break;
                    }
                }
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        }));
    }
    let mut restart = std::process::Command::new(env!("CARGO_BIN_EXE_whales"));
    restart
        .args(["record-rotating", "1"])
        .env_clear()
        .envs(
            command
                .get_envs()
                .filter_map(|(key, value)| value.map(|value| (key, value))),
        )
        .stdout(std::process::Stdio::null());
    let status = tokio::task::spawn_blocking(move || command.status()).await??;
    assert!(status.success(), "rotation process failed");
    let prior = std::fs::read_dir(&live)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| {
                ext == "run-start" || ext == "run-end" || ext == "manifest" || ext == "zst"
            })
        })
        .map(|path| Ok((path.clone(), std::fs::read(path)?)))
        .collect::<Result<std::collections::BTreeMap<_, _>, std::io::Error>>()?;
    let status = tokio::task::spawn_blocking(move || restart.status()).await??;
    assert!(status.success(), "restart failed");
    for (path, bytes) in prior {
        assert_eq!(std::fs::read(path)?, bytes);
    }
    for server in servers {
        server.await?.map_err(|e| e.to_string())?;
    }

    let mut runs = std::collections::BTreeMap::new();
    let mut sessions = std::collections::HashSet::new();
    let mut catalog_sessions = std::collections::HashSet::new();
    for entry in std::fs::read_dir(&live)? {
        let path = entry?.path();
        match path.extension().and_then(|ext| ext.to_str()) {
            Some("run-start") => {
                let begin: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
                let end: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(path.with_extension("run-end"))?)?;
                assert_eq!(begin["run_id"], end["run_id"]);
                assert_eq!(end["reason"], "duration");
                assert_eq!(end["utc_regressed"], false);
                assert!(
                    end["elapsed_monotonic_ms"]
                        .as_u64()
                        .is_some_and(|ms| ms >= 2_000)
                );
                let id = begin["run_id"].as_str().ok_or("no id")?;
                let journal = live.join(begin["journal"].as_str().ok_or("no journal")?);
                let catalog: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(journal.with_extension("manifest"))?)?;
                let rows = catalog["sessions"].as_array().ok_or("no sessions")?;
                assert_eq!(rows.len(), 4);
                for row in rows {
                    let session: uuid::Uuid = serde_json::from_value(row["session_id"].clone())?;
                    assert!(catalog_sessions.insert(session));
                }
                assert!(whales::replay_research(journal)?.records > 0);
                assert!(end["at_unix_ms"].as_i64() >= begin["at_unix_ms"].as_i64());
                assert!(runs.insert(id.to_owned(), (begin, end)).is_none());
            }
            Some("zst") => {
                let frames = read_segment(&path)?;
                assert_eq!(frames[0].sequence, 1);
                assert!(sessions.insert(frames[0].session_id));
            }
            Some("part" | "gap") => panic!("unexpected incomplete file {path:?}"),
            _ => {}
        }
    }
    assert_eq!(runs.len(), 4);
    assert_eq!(sessions.len(), 16);
    assert_eq!(sessions, catalog_sessions);
    let mut boundaries: Vec<_> = runs.values().collect();
    boundaries.sort_by_key(|(start, _)| start["at_unix_ms"].as_i64());
    for adjacent in boundaries.windows(2) {
        assert!(adjacent[0].1["at_unix_ms"].as_i64() <= adjacent[1].0["at_unix_ms"].as_i64());
    }
    Ok(())
}

#[test]
fn rotation_refuses_exhausted_budget_before_start() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    std::fs::create_dir(&live)?;
    std::fs::File::create(live.join("retained.data"))?.set_len(950_000_000)?;
    let server = std::net::TcpListener::bind("127.0.0.1:0")?;
    let endpoint = format!("ws://{}", server.local_addr()?);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .args(["record-rotating", "1"])
        .env_clear()
        .env("WHALES_LIVE", &live)
        .env("WHALES_HEALTH_FILE", dir.path().join("health"))
        .env("WHALES_RUN_SECONDS", "1")
        .env("WHALES_BUDGET_GB", "1")
        .env("WHALES_BYBIT", &endpoint)
        .env("WHALES_BINANCE", &endpoint)
        .env("WHALES_COINBASE", &endpoint)
        .env("WHALES_HYPERLIQUID", &endpoint)
        .output()?;
    assert!(!output.status.success());
    assert!(
        std::fs::read_dir(&live)?
            .all(|entry| entry.is_ok_and(|e| !e.file_name().to_string_lossy().starts_with("run-")))
    );
    Ok(())
}

#[test]
fn journal_cannot_rotate_onto_replaced_directory() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    std::fs::create_dir(&live)?;
    let mut journal = whales::JournalWriter::create_rotating(
        &live.join("test.control.ndjson"),
        vec![],
        1_000_000,
        4096,
        std::time::Instant::now(),
    )?;
    std::fs::rename(&live, dir.path().join("detached"))?;
    std::fs::create_dir(&live)?;
    let input = whales::FeedInput::Begin {
        key: whales::InstrumentKey {
            venue: whales::MarketVenue::Bybit,
            market: whales::MarketKind::LinearPerpetual,
            symbol: "BTCUSDT".into(),
        },
        session_id: uuid::Uuid::new_v4(),
    };
    let captured = journal.capture(&input)?;
    assert!(journal.append(captured, &()).is_err());
    assert!(journal.finish().is_err());
    assert_eq!(std::fs::read_dir(&live)?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn rotation_stops_if_storage_disappears() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    std::fs::create_dir(&live)?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let idle = TcpListener::bind("127.0.0.1:0").await?;
    let idle_endpoint = format!("ws://{}", idle.local_addr()?);
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .args(["record-rotating", "2"])
        .env_clear()
        .env("WHALES_LIVE", &live)
        .env("WHALES_HEALTH_FILE", dir.path().join("health"))
        .env("WHALES_RUN_SECONDS", "12")
        .env("WHALES_BUDGET_GB", "2")
        .env("WHALES_BYBIT", format!("ws://{}", server.local_addr()?))
        .env("WHALES_BINANCE", &idle_endpoint)
        .env("WHALES_COINBASE", &idle_endpoint)
        .env("WHALES_HYPERLIQUID", &idle_endpoint)
        .stdout(std::process::Stdio::null())
        .spawn()?;
    let result = timeout(Duration::from_secs(8), async {
        let mut socket = accept_async(server.accept().await?.0).await?;
        socket.next().await.ok_or("нет подписки")??;
        socket.send(Message::text(ACK)).await?;
        loop {
            if std::fs::read_dir(&live)?.any(|entry| {
                entry.is_ok_and(|e| e.path().extension().is_some_and(|ext| ext == "part"))
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let detached = dir.path().join("detached");
        std::fs::rename(&live, &detached)?;
        std::fs::create_dir(&live)?;
        loop {
            if let Some(status) = child.try_wait()? {
                assert!(!status.success());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(std::fs::read_dir(&live)?.count(), 0);
        let files = std::fs::read_dir(&detached)?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .collect::<Vec<_>>();
        assert_eq!(
            files
                .iter()
                .filter(|p| p.extension().is_some_and(|e| e == "run-start"))
                .count(),
            1
        );
        assert!(
            files
                .iter()
                .all(|p| !p.extension().is_some_and(|e| e == "run-end"))
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await;
    if child.try_wait()?.is_none() {
        child.kill()?;
        child.wait()?;
    }
    result??;
    Ok(())
}

#[tokio::test]
async fn rotation_terminates_without_another_run() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    std::fs::create_dir(&live)?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("ws://{}", server.local_addr()?);
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .args(["record-rotating", "2"])
        .env_clear()
        .env("WHALES_LIVE", &live)
        .env("WHALES_HEALTH_FILE", dir.path().join("health"))
        .env("WHALES_RUN_SECONDS", "30")
        .env("WHALES_BUDGET_GB", "2")
        .env("WHALES_BYBIT", &endpoint)
        .env("WHALES_BINANCE", &endpoint)
        .env("WHALES_COINBASE", &endpoint)
        .env("WHALES_HYPERLIQUID", &endpoint)
        .stdout(std::process::Stdio::null())
        .spawn()?;
    let result = timeout(Duration::from_secs(8), async {
        while !std::fs::read_dir(&live)?.any(|entry| {
            entry.is_ok_and(|e| e.path().extension().is_some_and(|ext| ext == "run-start"))
        }) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let status = std::process::Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()?;
        assert!(status.success());
        loop {
            if let Some(status) = child.try_wait()? {
                assert!(status.success());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let starts = std::fs::read_dir(&live)?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|e| e == "run-start"))
            .collect::<Vec<_>>();
        assert_eq!(starts.len(), 1);
        let end: serde_json::Value =
            serde_json::from_slice(&std::fs::read(starts[0].with_extension("run-end"))?)?;
        assert_eq!(end["reason"], "signal");
        let journal = live.join(end["journal"].as_str().ok_or("missing journal")?);
        assert!(journal.with_extension("manifest").is_file());
        whales::replay_research(journal)?;
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await;
    if child.try_wait()?.is_none() {
        child.kill()?;
        child.wait()?;
    }
    result??;
    Ok(())
}
