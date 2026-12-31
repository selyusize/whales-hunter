use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    net::TcpListener,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use uuid::Uuid;
use whales::{RawFrame, Venue};
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

const IMAGE: &str =
    "bitnamilegacy/minio@sha256:451fe6858cb770cc9d0e77ba811ce287420f781c7c1b806a386f6896471a349c";

struct Minio(String);

impl Drop for Minio {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-fv", &self.0]).output();
    }
}

fn rotation(live: &Path, seq: u64) -> Result {
    let mut payload: Value = serde_json::from_str(include_str!("fixtures/bybit-trade.json"))?;
    payload["data"][0]["i"] = json!(seq.to_string());
    let mut raw = Vec::new();
    serde_json::to_writer(
        &mut raw,
        &RawFrame {
            venue: Venue::Bybit,
            session_id: Uuid::nil(),
            sequence: seq,
            received_at: time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(seq as i64),
            adapter_version: "fixture".into(),
            payload: payload.to_string(),
        },
    )?;
    raw.write_all(b"\n")?;
    let data = zstd::encode_all(raw.as_slice(), 3)?;
    fs::write(live.join(format!("{seq}.zst")), &data)?;
    fs::write(
        live.join(format!("{seq}.json")),
        serde_json::to_vec(&json!({
            "version":1,"key":format!("live/{seq}.zst"),"stored_bytes":data.len(),
            "session_id":Uuid::nil(),"first":seq,"last":seq,"bytes":raw.len(),
            "sha256":hex::encode(Sha256::digest(&data)),"end":if seq==1 {"rotation"} else {"disconnect"}
        }))?,
    )?;
    Ok(())
}

#[test]
#[ignore = "Изолированный Docker MinIO, запускать отдельно"]
fn minio_outage_restart_and_remote_only_replay() -> Result {
    let root = tempfile::tempdir()?;
    let live = root.path().join("live");
    fs::create_dir(&live)?;
    fs::create_dir(root.path().join("archives"))?;
    let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let user = Uuid::new_v4().simple().to_string()[..16].to_owned();
    let password = Uuid::new_v4().simple().to_string();
    let name = format!("whales-minio-{}", Uuid::new_v4());
    let create = Command::new("docker")
        .env("MINIO_ROOT_USER", &user)
        .env("MINIO_ROOT_PASSWORD", &password)
        .args([
            "create",
            "--name",
            &name,
            "-e",
            "MINIO_ROOT_USER",
            "-e",
            "MINIO_ROOT_PASSWORD",
            "-p",
            &format!("127.0.0.1:{port}:9000"),
            "--entrypoint",
            "/bin/bash",
            IMAGE,
            "-c",
            "mkdir -p /tmp/data/fixtures /tmp/data/alternate && exec minio server /tmp/data",
        ])
        .output()?;
    assert!(
        create.status.success(),
        "{}",
        String::from_utf8_lossy(&create.stderr)
    );
    let minio = Minio(name);
    let command = |local: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_whales"));
        cmd.env_clear()
            .env("WHALES_STORAGE_MODE", "hybrid")
            .env("WHALES_S3_BUCKET", "fixtures")
            .env("WHALES_S3_REGION", "us-east-1")
            .env("WHALES_S3_PREFIX", "one")
            .env("WHALES_S3_ENDPOINT", format!("http://127.0.0.1:{port}"))
            .env("WHALES_S3_ACCESS_KEY_ID", &user)
            .env("WHALES_S3_SECRET_ACCESS_KEY", &password);
        if local {
            cmd.env("BYBIT_HISTORY_ROOT", root.path());
        }
        cmd
    };
    let start = || -> Result {
        assert!(
            Command::new("docker")
                .args(["start", &minio.0])
                .output()?
                .status
                .success()
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let list = command(false).arg("history-list").output()?;
            if list.status.success() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "MinIO недоступен: {}",
                    String::from_utf8_lossy(&list.stderr)
                )
                .into());
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    };
    start()?;
    assert!(
        Command::new("docker")
            .args(["stop", "-t", "5", &minio.0])
            .output()?
            .status
            .success()
    );
    // Только loopback. Вместо рынка подаём два закрытых сегмента из фикстуры.
    let idle = TcpListener::bind("127.0.0.1:0")?;
    let endpoint = format!("ws://{}", idle.local_addr()?);
    let recorder = |seconds: &str| -> Result<std::process::Child> {
        let mut cmd = command(true);
        for venue in ["BYBIT", "BINANCE", "COINBASE", "HYPERLIQUID"] {
            cmd.env(format!("WHALES_{venue}"), &endpoint);
        }
        Ok(cmd
            .env("WHALES_LIVE", &live)
            .env("WHALES_RUN_SECONDS", seconds)
            .env("WHALES_HEALTH_FILE", root.path().join("health"))
            .stdout(fs::File::create(root.path().join("output"))?)
            .spawn()?)
    };
    let mut offline = recorder("1")?;
    rotation(&live, 1)?;
    rotation(&live, 2)?;
    fs::write(live.join("3.part"), b"open")?;
    assert!(offline.wait()?.success());
    let pending = command(true).arg("history-sync").output()?;
    assert!(!pending.status.success());
    let report: Value = serde_json::from_slice(&pending.stdout)?;
    assert_eq!(report["pending"], json!(["live/1.zst", "live/2.zst"]));
    let args = ["replay", "--history", "live/1.zst", "live/2.zst"];
    let local = command(true).args(args).output()?;
    assert!(local.status.success());
    let report: Value = serde_json::from_slice(&local.stdout)?;
    assert_eq!(report["entries"][0]["event"]["frame_sequence"], 1);
    assert_eq!(report["entries"][1]["event"]["frame_sequence"], 2);
    assert_eq!(report["entries"][2]["kind"], "gap");
    let mut restarted = recorder("35")?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !fs::read_to_string(root.path().join("output"))?.contains(r#""pending":2"#) {
        assert!(
            Instant::now() < deadline,
            "Нет отчёта об ожидающих сегментах"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    start()?;
    while !fs::read_to_string(root.path().join("output"))?.contains(r#""uploaded":2"#) {
        assert!(Instant::now() < deadline, "Не дождались фоновой выгрузки");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        Command::new("kill")
            .args(["-TERM", &restarted.id().to_string()])
            .status()?
            .success()
    );
    assert!(restarted.wait()?.success());
    for (bucket, prefix, uploads, cached) in [
        ("fixtures", "one", 0, 2),
        ("fixtures", "two", 2, 0),
        ("alternate", "one", 2, 0),
    ] {
        let sync = command(true)
            .env("WHALES_S3_PREFIX", prefix)
            .env("WHALES_S3_BUCKET", bucket)
            .arg("history-sync")
            .output()?;
        assert!(
            sync.status.success(),
            "{} {}",
            String::from_utf8_lossy(&sync.stdout),
            String::from_utf8_lossy(&sync.stderr)
        );
        let report: Value = serde_json::from_slice(&sync.stdout)?;
        assert_eq!(report["uploaded"].as_array().unwrap().len(), uploads);
        assert_eq!(report["verified"], 0);
        assert_eq!(report["cached"].as_array().ok_or("cached")?.len(), cached);
    }
    let list = command(false).arg("history-list").output()?;
    assert_eq!(
        serde_json::from_slice::<Value>(&list.stdout)?,
        json!(["live/1.zst", "live/2.zst"])
    );
    let audit = command(true).arg("history-audit").output()?;
    assert!(
        audit.status.success(),
        "{}",
        String::from_utf8_lossy(&audit.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&audit.stdout)?["matched"],
        json!(["live/1.zst", "live/2.zst"])
    );
    let repeated = command(true).args(args).arg("live/1.zst").output()?;
    assert_eq!(repeated.stdout, local.stdout);
    fs::write(live.join("1.zst"), b"corrupt")?;
    let only = command(true)
        .env("WHALES_S3_PREFIX", "empty")
        .args(["replay", "--history", "live/1.zst"])
        .output()?;
    let broken: Value = serde_json::from_slice(&only.stdout)?;
    assert_eq!(broken["entries"].as_array().unwrap().len(), 1);
    assert_eq!(broken["entries"][0]["kind"], "gap");
    let audit = command(true).arg("history-audit").output()?;
    assert!(!audit.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&audit.stdout)?["conflicts"],
        json!(["live/1.zst"])
    );
    assert_eq!(command(true).args(args).output()?.stdout, local.stdout);
    // Другая валидная локальная история под тем же ключом, затем потеря её данных.
    fs::copy(live.join("2.zst"), live.join("1.zst"))?;
    let mut different: Value = serde_json::from_slice(&fs::read(live.join("2.json"))?)?;
    different["key"] = json!("live/1.zst");
    fs::write(live.join("1.json"), serde_json::to_vec(&different)?)?;
    let conflict = command(true).arg("history-sync").output()?;
    assert_eq!(
        serde_json::from_slice::<Value>(&conflict.stdout)?["conflicts"],
        json!(["live/1.zst"])
    );
    fs::remove_file(live.join("1.zst"))?;
    let replay = command(true)
        .args(["replay", "--history", "live/1.zst"])
        .output()?;
    let mismatch: Value = serde_json::from_slice(&replay.stdout)?;
    assert_eq!(mismatch["entries"][0]["kind"], "gap");
    let clean = tempfile::tempdir()?;
    assert_eq!(
        command(false)
            .current_dir(clean.path())
            .args(args)
            .output()?
            .stdout,
        local.stdout
    );
    let missing = command(false).output()?;
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("WHALES_LIVE"));
    Ok(())
}
