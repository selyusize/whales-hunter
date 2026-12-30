mod common;
use serde_json::Value;
use std::{fs, path::Path, process::Command};
use whales::Venue;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_whales"));
    cmd.env_clear();
    cmd
}

fn segment(dir: &Path) -> Result<std::path::PathBuf> {
    common::archive(
        dir,
        Venue::Bybit,
        "disconnect",
        &[serde_json::from_str(include_str!(
            "fixtures/bybit-trade.json"
        ))?],
    )
}

#[test]
fn local_without_cloud_credentials() -> Result {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    fs::create_dir(&live)?;
    segment(&live)?;
    let result = cli()
        .env("BYBIT_HISTORY_ROOT", dir.path())
        .args(["replay", "--history", "live/bybit.zst"])
        .output()?;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report: Value = serde_json::from_slice(&result.stdout)?;
    assert_eq!(report["entries"][0]["event"]["frame_sequence"], 1);
    assert_eq!(report["entries"][1]["kind"], "gap");
    Ok(())
}

#[test]
fn local_history_list_skips_open_and_unrelated_files() -> Result {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    fs::create_dir(&live)?;
    segment(&live)?;
    for name in ["open.part", "open.tmp", "orphan.zst", ".recorder.lock"] {
        fs::write(live.join(name), b"test")?;
    }
    fs::write(dir.path().join("other.json"), b"{}")?;
    let result = cli()
        .env("BYBIT_HISTORY_ROOT", dir.path())
        .arg("history-list")
        .output()?;
    assert!(result.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&result.stdout)?,
        serde_json::json!(["live/bybit.zst"])
    );
    Ok(())
}

#[tokio::test]
async fn exhausted_budget_preserves_closed_history() -> Result {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    let archives = dir.path().join("archives");
    fs::create_dir(&live)?;
    fs::create_dir(&archives)?;
    let old = segment(&archives)?;
    let bytes = fs::read(&old)?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let (_stop, shutdown) = tokio::sync::watch::channel(false);
    let mut cfg = whales::RecorderConfig::new(
        Venue::Bybit,
        format!("ws://{}", server.local_addr()?),
        live,
        shutdown,
    );
    cfg.budget = 128 * 1024 * 1024 + 512 * 1024; // Ровно резерв для пустого диска.
    let task = tokio::spawn(whales::record(cfg));
    let mut socket = accept_async(server.accept().await?.0).await?;
    socket.next().await.ok_or("нет подписки")??;
    socket
        .send(Message::text(
            r#"{"op":"subscribe","success":true,"req_id":"1"}"#,
        ))
        .await?;
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(3), task).await??,
        Err(whales::Error::Capacity)
    ));
    assert_eq!(fs::read(old)?, bytes);
    Ok(())
}

use std::sync::atomic::{AtomicBool, Ordering};
use whales::{HistoryStorage, HistorySync, Local, Metadata, StorageError};

struct Remote {
    files: Local,
    interrupt: AtomicBool,
}

#[async_trait::async_trait]
impl HistoryStorage for Remote {
    async fn read(&self, key: &str) -> std::result::Result<Option<Vec<u8>>, StorageError> {
        self.files.read(key).await
    }
    async fn create(&self, key: &str, bytes: Vec<u8>) -> std::result::Result<bool, StorageError> {
        if (key.ends_with(".json") || key.ends_with(".gap") || key.ends_with(".control.manifest"))
            && self.interrupt.swap(false, Ordering::SeqCst)
        {
            return Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset).into());
        }
        self.files.create(key, bytes).await
    }
    async fn metadata(&self, key: &str) -> std::result::Result<Option<Metadata>, StorageError> {
        self.files.metadata(key).await
    }
    async fn list(&self) -> std::result::Result<Vec<String>, StorageError> {
        self.files.list().await
    }
}

#[tokio::test]
async fn resumes_after_object_before_manifest_and_scopes_verification() -> Result {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    fs::create_dir(target.path().join("live"))?;
    let live = source.path().join("live");
    fs::create_dir(&live)?;
    let path = segment(&live)?;
    fs::write(live.join("open.part"), b"opening")?;
    fs::write(live.join("orphan.zst"), b"unpublished")?;
    let local = Local::new(source.path().into());
    let remote = Remote {
        files: Local::new(target.path().into()),
        interrupt: AtomicBool::new(true),
    };
    let sync = HistorySync::new(&local, &remote, "bucket/a");
    let report = sync.sync_pending().await?;
    assert_eq!(report.pending, ["live/bybit.zst"]);
    assert_eq!(report.pending_bytes, fs::metadata(path)?.len());
    assert_eq!(remote.list().await?, ["live/bybit.zst"]);
    let restarted = HistorySync::new(&local, &remote, "bucket/a");
    let report = restarted.sync_pending().await?;
    assert_eq!(report.matched, ["live/bybit.zst"]);
    assert!(report.uploaded.is_empty());
    assert_eq!(remote.list().await?, ["live/bybit.json", "live/bybit.zst"]);
    let cached = restarted.sync_pending().await?;
    assert_eq!(cached.verified, 0);
    let json = serde_json::to_value(cached)?;
    assert_eq!(json["cached"][0]["key"], "live/bybit.zst");
    assert!(json["cached"][0]["verified_at"].is_string());
    let other = tempfile::tempdir()?;
    fs::create_dir(other.path().join("live"))?;
    let files = Local::new(other.path().into());
    let changed = HistorySync::new(&local, &files, "bucket/b")
        .sync_pending()
        .await?;
    assert_eq!(changed.uploaded, ["live/bybit.zst"]);
    Ok(())
}

#[tokio::test]
async fn checksum_conflict_keeps_both_copies() -> Result {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    fs::create_dir(target.path().join("live"))?;
    let live = source.path().join("live");
    fs::create_dir(&live)?;
    let path = segment(&live)?;
    let data = fs::read(&path)?;
    let local = Local::new(source.path().into());
    let remote = Local::new(target.path().into());
    let conflict = vec![42; data.len()];
    assert!(remote.create("live/bybit.zst", conflict.clone()).await?);
    assert!(!remote.create("live/bybit.zst", data.clone()).await?);
    let report = HistorySync::new(&local, &remote, "one")
        .sync_pending()
        .await?;
    assert_eq!(report.conflicts, ["live/bybit.zst"]);
    assert_eq!(remote.read("live/bybit.zst").await?, Some(conflict));
    assert_eq!(remote.read("live/bybit.json").await?, None);
    assert_eq!(fs::read(&path)?, data);
    Ok(())
}

#[test]
fn same_key_once_and_corrupt_only_copy_is_a_gap() -> Result {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    fs::create_dir(&live)?;
    let path = segment(&live)?;
    let replay = || -> Result<Value> {
        let out = cli()
            .env("BYBIT_HISTORY_ROOT", dir.path())
            .args(["replay", "--history", "live/bybit.zst", "live/bybit.zst"])
            .output()?;
        assert!(out.status.success());
        Ok(serde_json::from_slice(&out.stdout)?)
    };
    let report = replay()?;
    assert_eq!(report["entries"].as_array().unwrap().len(), 2);
    assert_eq!(report["duplicate_trades"], 0);
    fs::write(path, b"broken")?;
    let broken = replay()?;
    assert_eq!(broken["entries"].as_array().unwrap().len(), 1);
    assert_eq!(broken["entries"][0]["kind"], "gap");
    Ok(())
}

#[tokio::test]
async fn no_escape_via_symlink_or_parent_and_no_recreation_of_missing_live() -> Result {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let local = Local::new(source.path().into());
    let live = source.path().join("live");
    assert!(local.create("live/.verified/test", vec![]).await.is_err());
    assert!(!live.exists());
    fs::create_dir(&live)?;
    std::os::unix::fs::symlink(target.path(), live.join("link"))?;
    assert!(local.read("live/link/a.zst").await.is_err());
    assert!(local.create("live/../escape.zst", vec![]).await.is_err());
    Ok(())
}

#[test]
fn old_settings_default_to_local() -> Result {
    let dir = tempfile::tempdir()?;
    fs::create_dir(dir.path().join("live"))?;
    let old = dir.path().join("old.toml");
    fs::write(
        &old,
        include_str!("../config/observation.toml")
            .split("[storage]")
            .next()
            .unwrap(),
    )?;
    let output = cli()
        .env("WHALES_CONFIG", old)
        .env("BYBIT_HISTORY_ROOT", dir.path())
        .arg("history-list")
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn restart_finishes_only_valid_manifest_publication() -> Result {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    fs::create_dir(&live)?;
    let path = segment(&live)?;
    let manifest = path.with_extension("json");
    let raw = fs::read(&manifest)?;
    fs::rename(&manifest, path.with_extension("tmp"))?;
    fs::write(live.join("broken.zst"), b"broken")?;
    fs::write(live.join("broken.tmp"), &raw)?;
    let mut cmd = cli();
    let idle = std::net::TcpListener::bind("127.0.0.1:0")?;
    for venue in ["BYBIT", "BINANCE", "COINBASE", "HYPERLIQUID"] {
        cmd.env(
            format!("WHALES_{venue}"),
            format!("ws://{}", idle.local_addr()?),
        );
    }
    let output = cmd
        .env("WHALES_LIVE", &live)
        .env("WHALES_RUN_SECONDS", "0")
        .env("WHALES_HEALTH_FILE", dir.path().join("health"))
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(manifest.exists());
    assert_eq!(fs::read(manifest)?, raw);
    assert!(!path.with_extension("gap").exists());
    assert!(!live.join("broken.json").exists());
    assert!(live.join("broken.gap").exists());
    Ok(())
}

#[tokio::test]
async fn incomplete_pairs_cannot_pass_sync() -> Result {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    fs::create_dir(&live)?;
    fs::remove_file(segment(&live)?)?;
    fs::write(live.join("missing.zst"), b"broken")?;
    let target = tempfile::tempdir()?;
    let local = Local::new(dir.path().into());
    let remote = Local::new(target.path().into());
    let report = HistorySync::new(&local, &remote, "bucket")
        .sync_pending()
        .await?;
    assert_eq!(report.conflicts, ["live/bybit.zst", "live/missing.zst"]);
    assert!(remote.list().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn copies_legacy_archive_with_relative_key_and_leaves_csv_untouched() -> Result {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    for root in [&source, &target] {
        fs::create_dir(root.path().join("live"))?;
        fs::create_dir(root.path().join("archives"))?;
    }
    let dir = source.path().join("archives/2026");
    fs::create_dir(&dir)?;
    let path = segment(&dir)?;
    let legacy = fs::read(path.with_extension("json"))?;
    fs::write(dir.join("raw.csv.gz"), b"fixture")?;
    let local = Local::new(source.path().into());
    let remote = Local::new(target.path().into());
    let report = HistorySync::new(&local, &remote, "fixtures")
        .sync_pending()
        .await?;
    assert_eq!(report.uploaded, ["archives/2026/bybit.zst"]);
    assert_eq!(
        remote.list().await?,
        ["archives/2026/bybit.json", "archives/2026/bybit.zst"]
    );
    let manifest: Value =
        serde_json::from_slice(&remote.read("archives/2026/bybit.json").await?.unwrap())?;
    assert_eq!(manifest["version"], 1);
    assert_eq!(manifest["key"], "archives/2026/bybit.zst");
    assert_eq!(fs::read(path.with_extension("json"))?, legacy);
    Ok(())
}

#[tokio::test]
async fn crash_gap_is_listed_synced_and_replayed() -> Result {
    let source = tempfile::tempdir()?;
    let live = source.path().join("live");
    fs::create_dir(&live)?;
    let session = uuid::Uuid::new_v4();
    let stem = format!("bybit-{session}-0000000000000042");
    let part = live.join(format!("{stem}.part"));
    fs::write(&part, b"interrupted compressed stream")?;
    let idle = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mut cmd = cli();
    for venue in ["BYBIT", "BINANCE", "COINBASE", "HYPERLIQUID"] {
        cmd.env(
            format!("WHALES_{venue}"),
            format!("ws://{}", idle.local_addr()?),
        );
    }
    let output = cmd
        .env("WHALES_LIVE", &live)
        .env("WHALES_RUN_SECONDS", "0")
        .env("WHALES_HEALTH_FILE", source.path().join("health"))
        .output()?;
    assert!(output.status.success());
    let path = live.join(format!("{stem}.gap"));
    let bytes = fs::read(&path)?;
    assert!(
        !bytes.is_empty(),
        "crash gap must carry evidence rather than an empty file"
    );
    let manifest: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(manifest["version"], 1);
    assert_eq!(manifest["venue"], "bybit");
    assert_eq!(manifest["session_id"], session.to_string());
    assert_eq!(manifest["first"], 42);
    assert!(manifest["last"].is_null());
    let key = format!("live/{stem}.gap");
    assert_eq!(manifest["key"], key);
    assert_eq!(manifest["reason"], "unfinished_part");
    let listed = cli()
        .env("BYBIT_HISTORY_ROOT", source.path())
        .arg("history-list")
        .output()?;
    assert_eq!(
        serde_json::from_slice::<Value>(&listed.stdout)?,
        serde_json::json!([key])
    );
    let replay = cli()
        .env("BYBIT_HISTORY_ROOT", source.path())
        .args(["replay", "--history", &key])
        .output()?;
    assert!(replay.status.success());
    let report: Value = serde_json::from_slice(&replay.stdout)?;
    assert_eq!(report["entries"][0]["kind"], "gap");
    assert_eq!(report["entries"][0]["venue"], "bybit");
    assert!(
        report["entries"][0]["reason"]
            .as_str()
            .is_some_and(|s| s.contains(&session.to_string()))
    );
    let target = tempfile::tempdir()?;
    fs::create_dir(target.path().join("live"))?;
    let local = Local::new(source.path().into());
    let remote = Remote {
        files: Local::new(target.path().into()),
        interrupt: AtomicBool::new(true),
    };
    let sync = HistorySync::new(&local, &remote, "mock/gaps");
    let first = sync.sync_pending().await?;
    assert_eq!(first.pending.as_slice(), std::slice::from_ref(&key));
    assert_eq!(first.gaps.as_slice(), std::slice::from_ref(&key));
    assert!(remote.list().await?.is_empty());
    let first = sync.sync_pending().await?;
    assert_eq!(first.uploaded.as_slice(), std::slice::from_ref(&key));
    assert_eq!(remote.read(&key).await?, Some(bytes.clone()));
    assert_eq!(remote.list().await?.as_slice(), std::slice::from_ref(&key));
    let second = sync.sync_pending().await?;
    assert_eq!(second.matched.as_slice(), std::slice::from_ref(&key));
    assert_eq!(second.gaps.as_slice(), std::slice::from_ref(&key));
    let audit = cli()
        .env("BYBIT_HISTORY_ROOT", source.path())
        .arg("history-audit")
        .output()?;
    assert!(
        !audit.status.success(),
        "a copied gap still means history incomplete"
    );
    let report: Value = serde_json::from_slice(&audit.stdout)?;
    assert_eq!(report["gaps"], serde_json::json!([key]));
    assert_eq!(report["verified"], 1);
    assert!(second.conflicts.is_empty());
    assert_eq!(fs::read(part)?, b"interrupted compressed stream");
    Ok(())
}

#[test]
fn audit_rejects_unclassified_last_part_and_empty_history() -> Result {
    let source = tempfile::tempdir()?;
    let live = source.path().join("live");
    fs::create_dir(&live)?;
    let audit = || {
        cli()
            .env("BYBIT_HISTORY_ROOT", source.path())
            .arg("history-audit")
            .output()
    };
    assert!(!audit()?.status.success());
    fs::write(live.join("unfinished.part"), b"incomplete")?;
    let result = audit()?;
    assert!(!result.status.success());
    let report: Value = serde_json::from_slice(&result.stdout)?;
    assert_eq!(
        report["conflicts"],
        serde_json::json!(["live/unfinished.part"])
    );
    assert!(
        !live.join("unfinished.gap").exists(),
        "audit does not write"
    );
    Ok(())
}

#[tokio::test]
async fn sigkill_leaves_auditable_gap_after_recorder_restart() -> Result {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio::time::{Duration, timeout};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    fs::create_dir(&live)?;
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let idle = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mut child_cmd = cli();
    child_cmd.env("WHALES_BYBIT", format!("ws://{}", server.local_addr()?));
    for venue in ["BINANCE", "COINBASE", "HYPERLIQUID"] {
        child_cmd.env(
            format!("WHALES_{venue}"),
            format!("ws://{}", idle.local_addr()?),
        );
    }
    let mut child = child_cmd
        .env("WHALES_LIVE", &live)
        .env("WHALES_HEALTH_FILE", dir.path().join("health"))
        .env("WHALES_RUN_SECONDS", "10")
        .stdout(std::process::Stdio::null())
        .spawn()?;
    let outcome = timeout(Duration::from_secs(5), async {
        let mut ws = accept_async(server.accept().await?.0).await?;
        ws.next().await.ok_or("нет подписки")??;
        ws.send(Message::text(
            r#"{"op":"subscribe","success":true,"req_id":"1"}"#,
        ))
        .await?;
        ws.send(Message::text(include_str!("fixtures/bybit-trade.json")))
            .await?;
        loop {
            if let Some(path) = fs::read_dir(&live)?
                .filter_map(std::result::Result::ok)
                .map(|entry| entry.path())
                .find(|path| path.extension().is_some_and(|ext| ext == "part"))
            {
                break Ok::<_, Box<dyn std::error::Error>>((path, ws));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    child.kill()?;
    let killed = child.wait()?;
    assert!(!killed.success());
    let (part, _ws) = outcome??;
    assert!(!part.with_extension("json").exists());
    let audit = cli()
        .env("BYBIT_HISTORY_ROOT", dir.path())
        .arg("history-audit")
        .output()?;
    assert!(!audit.status.success());
    let report: Value = serde_json::from_slice(&audit.stdout)?;
    let name = part.file_name().and_then(|n| n.to_str()).ok_or("имя")?;
    assert_eq!(
        report["conflicts"],
        serde_json::json!([format!("live/{name}")])
    );
    let restarted = child_cmd.env("WHALES_RUN_SECONDS", "0").output()?;
    assert!(
        restarted.status.success(),
        "{}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    let marker = part.with_extension("gap");
    let bytes = fs::read(&marker)?;
    let manifest: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(manifest["first"], 1);
    assert_eq!(manifest["reason"], "unfinished_part");
    assert_eq!(manifest["venue"], "bybit");
    assert!(manifest["last"].is_null());
    assert!(
        child_cmd
            .env("WHALES_RUN_SECONDS", "0")
            .output()?
            .status
            .success()
    );
    assert_eq!(fs::read(marker)?, bytes);
    assert!(part.is_file());
    Ok(())
}

#[tokio::test]
async fn journal_catalog_recovers_closed_and_exposes_incomplete_control() -> Result {
    use std::{sync::Arc, time::Instant};
    use whales::{
        FeedInput, IngestHandler, IngestListener, InstrumentKey, JournalWriter, MarketKind,
        MarketVenue, journal_input,
    };

    let source = tempfile::tempdir()?;
    let live = source.path().join("live");
    fs::create_dir(&live)?;
    let path = live.join("closed.control.ndjson");
    let listener = IngestListener::new(Arc::new(IngestHandler::default()));
    let mut journal = JournalWriter::create(&path, vec![], 1_000_000, Instant::now())?;
    let key = InstrumentKey {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: "BTCUSDT".into(),
    };
    let session = uuid::Uuid::new_v4();
    journal_input(
        &mut journal,
        &listener,
        FeedInput::Begin {
            key,
            session_id: session,
        },
    )?;
    journal.finish()?;
    drop(journal);
    let local = Local::new(source.path().into());
    let target = tempfile::tempdir()?;
    fs::create_dir(target.path().join("live"))?;
    let remote = Remote {
        files: Local::new(target.path().into()),
        interrupt: AtomicBool::new(true),
    };
    let sync = HistorySync::new(&local, &remote, "control");
    let report = sync.sync_pending().await?;
    assert_eq!(report.pending, ["live/closed.control.ndjson"]);
    assert_eq!(report.open_journals, ["live/closed.control.ndjson"]);
    assert!(remote.list().await?.is_empty());
    let mut cmd = cli();
    let idle = std::net::TcpListener::bind("127.0.0.1:0")?;
    for venue in ["BYBIT", "BINANCE", "COINBASE", "HYPERLIQUID"] {
        cmd.env(
            format!("WHALES_{venue}"),
            format!("ws://{}", idle.local_addr()?),
        );
    }
    cmd.env("WHALES_LIVE", &live)
        .env("WHALES_RUN_SECONDS", "0")
        .env("WHALES_HEALTH_FILE", source.path().join("health"));
    assert!(cmd.output()?.status.success());
    let manifest = path.with_extension("manifest");
    let bytes = fs::read(&manifest)?;
    let value: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(value["sessions"][0]["session_id"], session.to_string());
    assert_eq!(value["sessions"][0]["normalized_events"], 0);
    assert_eq!(value["records"], 1);
    let report = sync.sync_pending().await?;
    assert_eq!(report.pending, ["live/closed.control.ndjson"]);
    assert!(report.open_journals.is_empty());
    assert_eq!(remote.list().await?, ["live/closed.control.ndjson"]);
    let report = sync.sync_pending().await?;
    assert_eq!(report.matched, ["live/closed.control.ndjson"]);
    assert_eq!(
        remote.read("live/closed.control.manifest").await?,
        Some(bytes.clone())
    );
    assert_eq!(
        remote.read("live/closed.control.ndjson").await?,
        Some(fs::read(&path)?)
    );
    assert!(cmd.output()?.status.success());
    assert_eq!(fs::read(manifest)?, bytes);
    let incomplete = live.join("unfinished.control.ndjson");
    let writer = JournalWriter::create(&incomplete, vec![], 1_000_000, Instant::now())?;
    drop(writer);
    let audit = cli()
        .env("BYBIT_HISTORY_ROOT", source.path())
        .arg("history-audit")
        .output()?;
    assert!(!audit.status.success());
    let report: Value = serde_json::from_slice(&audit.stdout)?;
    assert_eq!(
        report["conflicts"],
        serde_json::json!(["live/unfinished.control.ndjson"])
    );
    assert!(cmd.output()?.status.success());
    let gap = incomplete.with_extension("gap");
    let gap_bytes = fs::read(&gap)?;
    assert_eq!(
        serde_json::from_slice::<Value>(&gap_bytes)?["reason"],
        "unfinished_journal"
    );
    let report = sync.sync_pending().await?;
    assert_eq!(report.gaps, ["live/unfinished.control.gap"]);
    assert_eq!(report.uploaded, ["live/unfinished.control.gap"]);
    assert_eq!(
        remote.read("live/unfinished.control.gap").await?,
        Some(gap_bytes)
    );
    assert!(
        remote
            .read("live/unfinished.control.ndjson")
            .await?
            .is_none()
    );
    let listed = cli()
        .env("BYBIT_HISTORY_ROOT", source.path())
        .arg("history-list")
        .output()?;
    assert_eq!(
        serde_json::from_slice::<Value>(&listed.stdout)?,
        serde_json::json!(["live/closed.control.ndjson", "live/unfinished.control.gap"])
    );
    assert!(whales::replay_research(incomplete).is_err());
    let before = fs::read(&path)?;
    fs::write(&path, b"tampered")?;
    let audit = cli()
        .env("BYBIT_HISTORY_ROOT", source.path())
        .arg("history-audit")
        .output()?;
    assert!(!audit.status.success());
    let report: Value = serde_json::from_slice(&audit.stdout)?;
    assert_eq!(
        report["conflicts"],
        serde_json::json!(["live/closed.control.ndjson"])
    );
    assert_eq!(
        remote.read("live/closed.control.ndjson").await?,
        Some(before)
    );
    Ok(())
}

#[tokio::test]
async fn rotated_control_is_one_verified_history_item() -> Result {
    use std::{sync::Arc, time::Instant};
    use whales::{
        FeedInput, IngestHandler, IngestListener, InstrumentKey, JournalWriter, MarketKind,
        MarketVenue, journal_input, replay_research,
    };
    let source = tempfile::tempdir()?;
    let live = source.path().join("live");
    fs::create_dir(&live)?;
    let path = live.join("split.control.ndjson");
    let manifest = path.with_extension("manifest");
    let key = "live/split.control.ndjson";
    let target = tempfile::tempdir()?;
    fs::create_dir(target.path().join("live"))?;
    let local = Local::new(source.path().into());
    let remote = Remote {
        files: Local::new(target.path().into()),
        interrupt: AtomicBool::new(true),
    };
    let sync = HistorySync::new(&local, &remote, "rotated");
    let mut writer = JournalWriter::create_rotating(&path, vec![], 50000, 1024, Instant::now())?;
    let listener = IngestListener::new(Arc::new(IngestHandler::default()));
    for id in 0..10 {
        journal_input(
            &mut writer,
            &listener,
            FeedInput::Begin {
                key: InstrumentKey {
                    venue: MarketVenue::Bybit,
                    market: MarketKind::LinearPerpetual,
                    symbol: "BTCUSDT".into(),
                },
                session_id: uuid::Uuid::from_u128(id),
            },
        )?;
    }
    let report = sync.sync_pending().await?;
    assert_eq!(report.open_journals, [key]);
    assert!(remote.list().await?.is_empty());
    let mut total = 0;
    for name in local.list().await? {
        total += local.metadata(&name).await?.ok_or("metadata")?.size;
    }
    assert_eq!(report.pending_bytes, total);
    writer.finish()?;
    drop(writer);
    let bytes = fs::read(&manifest)?;
    let mut index: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(index["version"], 2);
    let replay = replay_research(path.clone())?;
    assert_eq!(replay.records, 10);
    assert_eq!(index["chain_sha256"], replay.final_sha256);
    let report = sync.sync_pending().await?;
    assert_eq!(report.pending, [key]);
    assert!(remote.read("live/split.control.manifest").await?.is_none());
    assert_eq!(
        remote.list().await?.len(),
        index["parts"].as_array().ok_or("parts")?.len()
    );
    let stray = target.path().join(format!("{key}.009999"));
    fs::write(&stray, b"unexpected")?;
    assert_eq!(sync.sync_pending().await?.conflicts, [key]);
    assert!(remote.read("live/split.control.manifest").await?.is_none());
    assert_eq!(fs::read(&stray)?, b"unexpected");
    fs::remove_file(stray)?;
    assert_eq!(sync.sync_pending().await?.matched, [key]);
    let remote_path = target.path().join(key);
    assert_eq!(
        replay_research(remote_path.clone())?.final_sha256,
        replay.final_sha256
    );
    let cached = serde_json::to_value(sync.sync_pending().await?)?;
    assert_eq!(cached["verified"], 0);
    assert_eq!(cached["cached"][0]["key"], key);
    assert!(cached["cached"][0]["verified_at"].is_string());
    let middle = path.with_added_extension("000001");
    let other = path.with_added_extension("000002");
    let original = fs::read(&middle)?;
    fs::remove_file(&middle)?;
    assert!(replay_research(path.clone()).is_err());
    assert_eq!(sync.sync_pending().await?.conflicts, [key]);
    fs::write(&middle, fs::read(&other)?)?;
    assert!(replay_research(path.clone()).is_err());
    fs::write(&middle, &original[..original.len() - 1])?;
    assert!(replay_research(path.clone()).is_err());
    fs::write(&middle, &original)?;
    index["parts"].as_array_mut().ok_or("parts")?.swap(1, 2);
    fs::write(&manifest, serde_json::to_vec(&index)?)?;
    assert!(replay_research(path.clone()).is_err());
    let mut index: Value = serde_json::from_slice(&bytes)?;
    index["sessions"][0]["inputs"] = 42.into();
    fs::write(&manifest, serde_json::to_vec(&index)?)?;
    assert!(replay_research(path.clone()).is_err());
    fs::remove_file(&manifest)?;
    assert!(replay_research(path.clone()).is_err());

    let mut cmd = cli();
    let idle = std::net::TcpListener::bind("127.0.0.1:0")?;
    for venue in ["BYBIT", "BINANCE", "COINBASE", "HYPERLIQUID"] {
        cmd.env(
            format!("WHALES_{venue}"),
            format!("ws://{}", idle.local_addr()?),
        );
    }
    cmd.env("WHALES_LIVE", &live)
        .env("WHALES_RUN_SECONDS", "0")
        .env("WHALES_HEALTH_FILE", source.path().join("health"));
    assert!(cmd.output()?.status.success());
    assert_eq!(fs::read(&manifest)?, bytes);
    fs::remove_file(&manifest)?;
    fs::remove_file(&middle)?;
    let orphan = live.join("orphan.control.ndjson");
    fs::write(orphan.with_added_extension("000001"), b"tail")?;
    fs::write(orphan.with_added_extension("000002"), b"end")?;
    assert!(cmd.output()?.status.success());
    assert!(orphan.with_extension("gap").exists());
    let marker: Value = serde_json::from_slice(&fs::read(orphan.with_extension("gap"))?)?;
    assert_eq!(marker["observed_bytes"], 7);
    let marker: Value = serde_json::from_slice(&fs::read(path.with_extension("gap"))?)?;
    assert_eq!(
        marker["observed_bytes"],
        index["stored_bytes"].as_u64().ok_or("bytes")? - original.len() as u64
    );
    assert!(!manifest.exists());
    assert!(path.with_extension("gap").exists());
    assert!(other.exists());
    assert_eq!(replay_research(remote_path)?.records, 10);
    Ok(())
}
