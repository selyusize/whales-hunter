use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::{collections::BTreeMap, fs::File, process::Command, time::Duration};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use whales::read_segment;

#[tokio::test]
async fn records_four_venues_until_sigterm() -> Result<(), Box<dyn std::error::Error>> {
    record_fixture(false).await
}

#[tokio::test]
async fn research_profile_only_enables_matching_instrument()
-> Result<(), Box<dyn std::error::Error>> {
    record_fixture(true).await
}

async fn record_fixture(profile: bool) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    std::fs::create_dir(&live)?;
    let health = dir.path().join("health");
    let log = dir.path().join("recorder.log");
    let journal = live.join("research.control.ndjson");
    let mut child = Command::new(env!("CARGO_BIN_EXE_whales"));
    child
        .env_clear()
        .env("WHALES_LIVE", &live)
        .env("WHALES_HEALTH_FILE", &health)
        .env("WHALES_RUN_SECONDS", "15")
        .env("WHALES_RESEARCH_JOURNAL", &journal)
        .env("WHALES_JOURNAL_PART_BYTES", "4096")
        .env("WHALES_BUDGET_GB", "2")
        .stdout(File::create(&log)?);
    std::fs::write(live.join("bybit-older.data"), vec![0u8; 12345])?;
    if profile {
        let path = dir.path().join("profiles.json");
        let fixture = include_str!("fixtures/control-v2.ndjson")
            .lines()
            .next()
            .ok_or("header")?;
        let header: Value = serde_json::from_str(fixture)?;
        std::fs::write(&path, serde_json::to_vec(&header["data"]["profiles"])?)?;
        child.env("WHALES_RESEARCH_PROFILES", path);
    }
    let mut servers = Vec::new();
    let mut expected = BTreeMap::new();

    for (venue, subscriptions, frames) in [
        (
            "bybit",
            1,
            vec![
                r#"{"op":"subscribe","success":true,"req_id":"1"}"#,
                include_str!("fixtures/bybit-trade.json"),
                include_str!("fixtures/book.json"),
                include_str!("fixtures/ticker.json"),
                include_str!("fixtures/liquidation.json"),
            ],
        ),
        (
            "binance",
            1,
            vec![
                r#"{"id":1,"result":null}"#,
                include_str!("fixtures/binance-aggregate.json"),
            ],
        ),
        (
            "coinbase",
            1,
            vec![
                include_str!("fixtures/coinbase-ack.json"),
                include_str!("fixtures/coinbase-match.json"),
                r#"{"type":"snapshot","product_id":"ETH-USD","bids":[],"asks":[]}"#,
                r#"{"type":"heartbeat","product_id":"ETH-USD","last_trade_id":42,"time":"2026-12-30T00:00:00Z"}"#,
            ],
        ),
        (
            "hyperliquid",
            2,
            vec![
                include_str!("fixtures/hyperliquid-ack.json"),
                r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"trades","coin":"ETH"}}}"#,
                include_str!("fixtures/hyperliquid-trades.json"),
            ],
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        child.env(
            format!("WHALES_{}", venue.to_uppercase()),
            format!("ws://{}", listener.local_addr()?),
        );
        expected.insert(venue.to_owned(), frames.clone());
        servers.push(tokio::spawn(async move {
            let (stream, _) = timeout(Duration::from_secs(8), listener.accept()).await??;
            let mut socket = accept_async(stream).await?;
            for _ in 0..subscriptions {
                let request = socket.next().await.ok_or("нет подписки")??;
                let value: Value = serde_json::from_str(request.to_text()?)?;
                assert!(!value.to_string().contains("auth"));
            }
            for frame in frames {
                socket.send(Message::text(frame)).await?;
            }
            while let Some(message) = socket.next().await {
                if matches!(message?, Message::Close(_)) {
                    break;
                }
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        }));
    }

    let mut child = child.spawn()?;
    let status_path = health.with_extension("status.json");
    let ready = timeout(Duration::from_secs(8), async {
        loop {
            if std::fs::read_to_string(&health).is_ok_and(|value| value == "ready")
                && let Ok(bytes) = std::fs::read(&status_path)
                && let Ok(status) = serde_json::from_slice::<Value>(&bytes)
                && status["recorder"] == "running"
                && status["instruments"].as_array().is_some_and(|rows| {
                    rows.iter()
                        .any(|row| row["key"]["symbol"] == "BTCUSDT" && row["flow_usable"] == true)
                })
            {
                let venues = status["venues"]
                    .as_array()
                    .unwrap_or_else(|| panic!("venues"));
                assert_eq!(venues.len(), 4);
                assert!(venues.iter().all(|venue| venue["socket_connected"] == true
                    && venue["subscriptions_confirmed"] == true
                    && venue["raw_appended_in_session"] == true));
                let rows = status["instruments"]
                    .as_array()
                    .unwrap_or_else(|| panic!("instruments"));
                assert_eq!(rows.len(), 8);
                assert!(rows.iter().any(|row| row["key"]["symbol"] == "ETHUSDT"
                    && row["flow_usable"] == false
                    && row["transport_ready"] == true));
                assert!(rows.iter().all(|row| {
                    let expected = profile
                        && row["key"]["venue"] == "bybit"
                        && row["key"]["symbol"] == "BTCUSDT";
                    row["detectors"]["profile_configured"] == expected
                        && row["detectors"]["net_eligible"] == false
                }));
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let sent = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()?;
    let status = tokio::task::spawn_blocking(move || child.wait()).await??;
    assert!(sent.success());
    assert!(status.success());
    ready?;
    assert_eq!(std::fs::read_to_string(&health)?, "stopped");
    let status: Value = serde_json::from_slice(&std::fs::read(status_path)?)?;
    assert_eq!(status["recorder"], "stopped");
    assert!(status["venues"].as_array().ok_or("venues")?.iter().all(
        |venue| venue["socket_connected"] == false && venue["raw_appended_in_session"] == false
    ));
    assert!(
        status["instruments"]
            .as_array()
            .ok_or("instruments")?
            .iter()
            .all(|row| row["flow_usable"] == false && row["book_usable"] == false)
    );
    for server in servers {
        timeout(Duration::from_secs(3), server)
            .await??
            .map_err(|error| error.to_string())?;
    }

    let mut actual = BTreeMap::new();
    let mut raw_paths = Vec::new();
    for entry in std::fs::read_dir(&live)? {
        let path = entry?.path();
        assert!(
            !path
                .extension()
                .is_some_and(|ext| ext == "part" || ext == "tmp")
        );
        if path.extension().is_some_and(|ext| ext == "zst") {
            let frames = read_segment(&path)?;
            raw_paths.push(path.clone());
            let venue = frames.first().ok_or("пустой сегмент")?.venue.to_string();
            let payloads = frames
                .into_iter()
                .map(|frame| frame.payload)
                .collect::<Vec<_>>();
            assert!(actual.insert(venue, payloads).is_none());
            let manifest: Value =
                serde_json::from_reader(File::open(path.with_extension("json"))?)?;
            assert_eq!(manifest["end"], "shutdown");
            assert_eq!(manifest["version"], 1);
            assert_eq!(
                manifest["key"],
                format!("live/{}", path.file_name().unwrap().to_string_lossy())
            );
            assert_eq!(manifest["stored_bytes"], std::fs::metadata(&path)?.len());
        }
    }
    assert_eq!(
        actual,
        expected
            .into_iter()
            .map(|(venue, frames)| {
                (
                    venue,
                    frames.into_iter().map(str::to_owned).collect::<Vec<_>>(),
                )
            })
            .collect()
    );

    let catalog: Value =
        serde_json::from_slice(&std::fs::read(journal.with_extension("manifest"))?)?;
    assert_eq!(catalog["key"], "live/research.control.ndjson");
    let sessions = catalog["sessions"].as_array().ok_or("sessions")?;
    assert_eq!(sessions.len(), 4);
    for path in &raw_paths {
        let frames = read_segment(path)?;
        let first = frames.first().ok_or("пустой сегмент")?;
        let last = frames.last().ok_or("пустой сегмент")?;
        let row = sessions
            .iter()
            .find(|row| {
                row["session_id"] == first.session_id.to_string()
                    && row["venue"] == first.venue.to_string()
            })
            .ok_or("нет связи с raw session")?;
        assert!(
            row["first_event_frame"]
                .as_u64()
                .is_some_and(|seq| seq >= first.sequence)
        );
        assert!(
            row["last_event_frame"]
                .as_u64()
                .is_some_and(|seq| seq <= last.sequence)
        );
    }
    assert_eq!(catalog["version"], 2, "ожидался индекс частей журнала");
    let parts = catalog["parts"].as_array().ok_or("parts")?;
    assert!(parts.len() >= 3);
    let mut journal_text = String::new();
    for (i, part) in parts.iter().enumerate() {
        let path = dir.path().join(part["key"].as_str().ok_or("key")?);
        if i == 0 {
            assert_eq!(path, journal);
        } else {
            assert_eq!(path, journal.with_extension(format!("ndjson.{i:06}")));
        }
        let bytes = std::fs::read(&path)?;
        assert!(bytes.len() <= 4096 && bytes.ends_with(b"\n"));
        assert_eq!(part["stored_bytes"], bytes.len());
        assert_eq!(
            part["sha256"],
            hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes))
        );
        journal_text.push_str(std::str::from_utf8(&bytes)?);
    }
    assert_eq!(catalog["stored_bytes"], journal_text.len());
    let single = dir.path().join("single.ndjson");
    std::fs::write(&single, &journal_text)?;
    let listed = Command::new(env!("CARGO_BIN_EXE_whales"))
        .env_clear()
        .env("BYBIT_HISTORY_ROOT", dir.path())
        .arg("history-list")
        .output()?;
    assert!(listed.status.success());
    assert!(
        serde_json::from_slice::<Vec<String>>(&listed.stdout)?
            .contains(&"live/research.control.ndjson".into())
    );
    let replayed = whales::replay_research_with_archives(journal.clone(), raw_paths.clone())?;
    assert!(replayed.records > 20);
    assert!(replayed.observations.is_empty());
    assert!(replayed.raw_events_verified.is_some_and(|count| count > 0));
    let mut command = Command::new(env!("CARGO_BIN_EXE_whales"));
    let cli = command
        .arg("replay-research")
        .arg(&journal)
        .args(&raw_paths)
        .output()?;
    assert!(
        cli.status.success(),
        "{}",
        String::from_utf8_lossy(&cli.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&cli.stdout)?["raw_events_verified"],
        serde_json::to_value(replayed.raw_events_verified)?
    );
    let absent = dir.path().join("missing.zst");
    assert!(whales::replay_research_with_archives(journal.clone(), vec![absent]).is_err());
    assert_eq!(
        serde_json::to_value(&replayed)?,
        serde_json::to_value(whales::replay_research_with_archives(
            single,
            raw_paths.clone()
        )?)?
    );
    assert!(journal_text.contains("\"kind\":\"begin\""));
    assert!(journal_text.contains("\"kind\":\"subscribed_at\""));
    assert!(journal_text.contains("\"kind\":\"end\""));
    let logs = std::fs::read_to_string(log)?;
    for line in logs.lines() {
        let _: Value = serde_json::from_str(line)?;
    }
    let channels = logs
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|value| value["fields"]["message"] == "Сводка записи")
        .collect::<Vec<_>>();
    assert_eq!(channels.len(), 9);
    assert!(
        channels
            .iter()
            .all(|row| row["fields"]["frames"] == 1 && row["fields"]["max_queue_lag_us"].is_u64())
    );
    let summaries: Vec<_> = logs
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<_, _>>()?;
    let symbols: Vec<_> = summaries
        .iter()
        .map(|v| &v["fields"])
        .filter(|v| v["message"] == "Сводка инструмента")
        .collect();
    assert_eq!(symbols.len(), 18);
    assert!(symbols.iter().any(|v| v["venue"] == "bybit"
        && v["channel"] == "publicTrade"
        && v["symbol"] == "BTCUSDT"
        && v["events"] == 1));
    assert!(symbols.iter().any(|v| v["venue"] == "bybit"
        && v["channel"] == "publicTrade"
        && v["symbol"] == "ETHUSDT"
        && v["events"] == 0));
    let bybit = raw_paths
        .iter()
        .find(|p| {
            p.file_name()
                .is_some_and(|s| s.to_string_lossy().starts_with("bybit-"))
        })
        .ok_or("bybit")?;
    let stored = bybit.metadata()?.len() + bybit.with_extension("json").metadata()?.len();
    assert!(summaries.iter().any(|v| v["fields"]["venue"] == "bybit"
        && v["fields"]["run_archive_bytes"] == stored
        && v["fields"]["session_gaps"] == 0));
    let states = logs
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|value| value["fields"]["message"] == "Состояние источника изменилось")
        .collect::<Vec<_>>();
    assert!(states.iter().any(|value| {
        let fields = &value["fields"];
        fields["venue"] == "Bybit" && fields["symbol"] == "BTCUSDT" && fields["book_usable"] == true
    }));
    assert!(states.iter().any(|value| {
        let fields = &value["fields"];
        fields["venue"] == "Bybit"
            && fields["symbol"] == "BTCUSDT"
            && fields["book"] == "Degraded"
            && fields["book_usable"] == false
    }));
    let audit = || {
        Command::new(env!("CARGO_BIN_EXE_whales"))
            .env_clear()
            .env("BYBIT_HISTORY_ROOT", dir.path())
            .arg("history-audit")
            .output()
    };
    let ok = audit()?;
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stdout)
    );
    let missing = raw_paths.first().ok_or("нет raw пути")?;
    std::fs::rename(missing, dir.path().join("removed.zst"))?;
    std::fs::rename(
        missing.with_extension("json"),
        dir.path().join("removed.json"),
    )?;
    let bad = audit()?;
    assert!(!bad.status.success());
    let report: Value = serde_json::from_slice(&bad.stdout)?;
    assert_eq!(
        report["conflicts"],
        serde_json::json!(["live/research.control.ndjson"])
    );
    Ok(())
}
