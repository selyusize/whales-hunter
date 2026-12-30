use crate::{Error, HistorySync, Local, RecorderConfig, SyncReport, Venue, config, infrastructure};
use infrastructure::archive::{
    replay::{ArchiveReplay, History},
    s3,
};
use std::{
    fs::File,
    path::PathBuf,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::{sync::watch, task::JoinSet};
use tracing::Instrument;

pub async fn run() -> Result<(), Error> {
    let settings = config::load()?;
    let dir = PathBuf::from(
        std::env::var("WHALES_LIVE").map_err(|_| Error::Config("WHALES_LIVE".into()))?,
    );
    let budget = std::env::var("WHALES_BUDGET_GB")
        .unwrap_or_else(|_| "150".into())
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(1_000_000_000))
        .filter(|n| *n > 0)
        .ok_or_else(|| Error::Config("WHALES_BUDGET_GB".into()))?;
    let seconds = std::env::var("WHALES_RUN_SECONDS")
        .unwrap_or_else(|_| "259200".into())
        .parse::<u64>()
        .map_err(|_| Error::Config("WHALES_RUN_SECONDS".into()))?;
    let history = if settings.storage.mode == config::Mode::Hybrid {
        Some(Arc::new(storage(settings.storage)?))
    } else {
        None
    };
    let lock = File::create(dir.join(".recorder.lock"))?;
    lock.try_lock().map_err(|e| Error::Config(e.to_string()))?;
    for entry in std::fs::read_dir(&dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let path = entry.path();
        // Сбой между публикацией данных и манифеста. Восстанавливаем под блокировкой сборщика.
        if path.extension().is_some_and(|ext| ext == "zst")
            && !path.with_extension("json").try_exists()?
        {
            let temp = path.with_extension("tmp");
            if temp.symlink_metadata().is_ok_and(|m| m.is_file())
                && infrastructure::archive::reader::read_with_manifest(&path, &temp).is_ok()
            {
                std::fs::hard_link(&temp, path.with_extension("json"))?;
                File::open(&dir)?.sync_all()?;
                std::fs::remove_file(temp)?;
                tracing::info!(path=%path.display(), "Восстановлен манифест сегмента");
                continue;
            }
        }
        if path.extension().is_some_and(|ext| {
            ext == "part" || (ext == "zst" && !path.with_extension("json").exists())
        }) {
            tracing::warn!(path=%path.display(),state="gap","Незавершённый сегмент");
            File::create(path.with_extension("gap"))?.sync_all()?;
        }
    }
    let health = config::health_path();
    tokio::fs::write(&health, "connecting").await?;
    let archive_gate = Arc::new(Mutex::new(()));
    let (stop, shutdown) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let mut states = Vec::new();
    let mut profiles = std::collections::HashMap::new();
    if let Some(path) = std::env::var_os("WHALES_RESEARCH_PROFILES") {
        let configurations: Vec<crate::ResearchProfile> =
            serde_json::from_reader(std::io::BufReader::new(File::open(path)?))?;
        for entry in configurations {
            if entry.flow.duration_ms != 1000
                || entry.flow.step_ms != 1000
                || entry.flow.available_at_ms < entry.flow.trained_until_ms
                || entry.flow.trained_until_ms.rem_euclid(86_400_000) != 0
                || entry.flow.key.symbol.is_empty()
                || entry
                    .tick_size
                    .is_some_and(|tick| tick <= rust_decimal::Decimal::ZERO)
                || profiles.insert(entry.flow.key.clone(), entry).is_some()
            {
                return Err(Error::Config(
                    "Некорректный исследовательский профиль".into(),
                ));
            }
        }
    }
    let ingest = Arc::new(crate::observation::command::ingest::handler::Handler::new(
        profiles,
    ));
    let listener =
        Arc::new(crate::listener::observation::receive_frame::handler::Listener::new(ingest));
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    for (venue, endpoint) in [
        (Venue::Bybit, settings.bybit),
        (Venue::Binance, settings.binance),
        (Venue::Coinbase, settings.coinbase),
        (Venue::Hyperliquid, settings.hyperliquid),
    ] {
        let mut config = RecorderConfig::new(venue, endpoint, dir.clone(), shutdown.clone());
        if let Some(root) = config::option("BYBIT_HISTORY_ROOT") {
            config.archives = Some(PathBuf::from(root).join("archives"));
        }
        config.budget = budget;
        config.archive_gate = archive_gate.clone();
        states.push(config.ready.clone());
        tasks.spawn(crate::event_register::record(config, listener.clone()).in_current_span());
    }
    let uploader = history.as_ref().map(|history| {
        let history = history.clone();
        tokio::spawn(
            async move {
                let mut delay = 5;
                loop {
                    match upload(&history).await {
                        Ok(report) if report.pending.is_empty() => delay = 5,
                        Ok(_) => delay = (delay * 2).min(300),
                        Err(error) => {
                            tracing::warn!(%error,"Синхронизация истории отложена");
                            delay = (delay * 2).min(300);
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(delay)).await;
                }
            }
            .in_current_span(),
        )
    });
    let mut timer = tokio::time::interval(Duration::from_secs(1));
    let end = tokio::time::sleep(Duration::from_secs(seconds));
    tokio::pin!(end);
    let mut outcome = Ok(());
    loop {
        tokio::select! {
            _=term.recv()=>break,
            _=tokio::signal::ctrl_c()=>break,
            _=&mut end=>break,
            Some(result)=tasks.join_next()=>{outcome=result.map_err(Error::from).and_then(|value|value);break;}
            _=timer.tick()=>{
                let ready=states.iter().all(|s|s.load(Ordering::Acquire));
                if let Err(error)=tokio::fs::write(&health,if ready {"ready"}else{"connecting"}).await {
                    outcome=Err(error.into());
                    break;
                }
            }
        }
    }
    stop.send_replace(true);
    if let Err(error) = tokio::fs::write(&health, "stopped").await {
        outcome = outcome.and(Err(error.into()));
    }
    while let Some(result) = tasks.join_next().await {
        let finished = result.map_err(Error::from).and_then(|value| value);
        outcome = outcome.and(finished);
    }
    if let Some(task) = uploader {
        task.abort();
        let _ = task.await;
    }
    if let Some(history) = history
        && !matches!(
            tokio::time::timeout(Duration::from_secs(10), upload(&history)).await,
            Ok(Ok(_))
        )
    {
        tracing::warn!("Закрытые сегменты останутся в очереди до следующего запуска");
    }
    outcome
}

pub fn replay(input: crate::ReplayInput) -> Result<crate::ReplayReport, Error> {
    let source = ArchiveReplay(None);
    let handler = crate::observation::command::replay::handler::Handler::new(&source);
    crate::cli::replay::replay(input, &handler)
}

pub fn replay_csv(archives: Vec<PathBuf>) -> Result<crate::CsvReport, Error> {
    use crate::observation::command::replay_csv::{command::Command, handler::Handler};
    Handler::new(&infrastructure::bybit::trades_csv::BybitCsv).handle(Command { archives })
}

fn storage(settings: config::Storage) -> Result<History, Error> {
    let root = config::option("BYBIT_HISTORY_ROOT").map(PathBuf::from);
    let live = config::option("WHALES_LIVE")
        .map(PathBuf::from)
        .or_else(|| root.as_ref().map(|r| r.join("live")));
    let local = live.map(|live| Local {
        archives: root.map(|r| r.join("archives")).or_else(|| {
            live.ends_with("live")
                .then(|| live.with_file_name("archives"))
        }),
        live,
    });
    let remote = match settings.mode {
        config::Mode::Local => None,
        config::Mode::Hybrid => {
            use config::option;
            let required = |name: &str| option(name).ok_or_else(|| Error::Config(name.into()));
            Some(s3::connect(s3::Connection {
                bucket: option("WHALES_S3_BUCKET").unwrap_or(settings.s3.bucket),
                region: option("WHALES_S3_REGION").unwrap_or(settings.s3.region),
                prefix: option("WHALES_S3_PREFIX").unwrap_or(settings.s3.prefix),
                endpoint: option("WHALES_S3_ENDPOINT").or(settings.s3.endpoint),
                access_key: required("WHALES_S3_ACCESS_KEY_ID")?,
                secret_key: required("WHALES_S3_SECRET_ACCESS_KEY")?,
                token: option("WHALES_S3_SESSION_TOKEN"),
            })?)
        }
    };
    if remote.is_none() && !local.as_ref().is_some_and(|s| s.live.is_dir()) {
        return Err(Error::Config("Недоступен локальный каталог истории".into()));
    }
    Ok(History { local, remote })
}

async fn upload(history: &History) -> Result<SyncReport, Error> {
    let local = history
        .local
        .as_ref()
        .filter(|s| s.live.is_dir())
        .ok_or_else(|| Error::Config("Недоступен каталог live".into()))?;
    let remote = history
        .remote
        .as_ref()
        .ok_or_else(|| Error::Config("Для выгрузки нужен режим hybrid".into()))?;
    let report = HistorySync::new(local, remote, &remote.destination)
        .sync_pending()
        .await?;
    let stat = nix::sys::statvfs::statvfs(&local.live)?;
    let free_bytes = u128::from(stat.blocks_available()) * u128::from(stat.fragment_size());
    tracing::info!(
        operation = "history/sync",
        free_bytes,
        uploaded = report.uploaded.len(),
        matched = report.matched.len(),
        conflicts = report.conflicts.len(),
        pending = report.pending.len(),
        pending_bytes = report.pending_bytes,
        oldest_pending_seconds = report.oldest_pending_seconds,
        "Синхронизация истории"
    );
    Ok(report)
}

pub async fn sync_history() -> Result<SyncReport, Error> {
    upload(&storage(config::load()?.storage)?).await
}

pub async fn audit_history() -> Result<SyncReport, Error> {
    let history = storage(config::load()?.storage)?;
    let local = history
        .local
        .filter(|s| s.live.is_dir())
        .ok_or_else(|| Error::Config("Недоступен каталог live".into()))?;
    let remote = history
        .remote
        .ok_or_else(|| Error::Config("Для сверки нужен режим hybrid".into()))?;
    Ok(infrastructure::archive::sync::audit(&local, &remote).await?)
}

pub async fn list_history() -> Result<Vec<String>, Error> {
    Ok(storage(config::load()?.storage)?.list().await?)
}

pub async fn replay_history(mut input: crate::ReplayInput) -> Result<crate::ReplayReport, Error> {
    let mut keys = std::collections::HashSet::new();
    input.segments.retain(|key| keys.insert(key.clone()));
    let source = ArchiveReplay(Some(storage(config::load()?.storage)?));
    tokio::task::spawn_blocking(move || {
        let handler = crate::observation::command::replay::handler::Handler::new(&source);
        crate::cli::replay::replay(input, &handler)
    })
    .await?
}

pub fn reconcile_trades(input: crate::ReconcileInput) -> Result<crate::ReconcileReport, Error> {
    let source = ArchiveReplay(None);
    let recent = infrastructure::bybit::recent_trades::RecentJson;
    crate::observation::command::reconcile_trades::handler::Handler::new(&source, &recent)
        .handle(input)
}

pub async fn fetch_recent_trades(base: &str, symbol: &str) -> Result<Vec<u8>, Error> {
    infrastructure::bybit::recent_trades::fetch(base, symbol).await
}

pub fn detect_flow(input: crate::FlowRun) -> Result<crate::FlowReport, Error> {
    crate::observation::command::detect_flow::handler::Handler.handle(input)
}

pub fn compare_flow(input: crate::CompareFlowRun) -> Result<crate::CompareFlowReport, Error> {
    crate::observation::command::compare_flow::handler::Handler.handle(input)
}

pub fn reconcile_position(input: crate::PositionRun) -> Result<crate::PositionReport, Error> {
    crate::observation::command::reconcile_position::handler::Handler.handle(input)
}
pub fn compare_markets(input: crate::CompareMarketsRun) -> Result<crate::Comparison, Error> {
    crate::observation::command::compare_markets::handler::Handler.handle(input)
}
pub fn rank_addresses(input: crate::RankRun) -> Result<crate::RankReport, Error> {
    crate::observation::command::rank_addresses::handler::Handler.handle(input)
}
