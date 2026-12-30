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
        if key.ends_with(".json") && self.interrupt.swap(false, Ordering::SeqCst) {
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
    assert_eq!(restarted.sync_pending().await?.verified, 1);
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
