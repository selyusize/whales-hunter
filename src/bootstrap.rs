use crate::{Error, RecorderConfig, Venue, config, infrastructure};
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
    let lock = File::create(dir.join(".recorder.lock"))?;
    lock.try_lock().map_err(|e| Error::Config(e.to_string()))?;
    for entry in std::fs::read_dir(&dir)? {
        let path = entry?.path();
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
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    for (venue, endpoint) in [
        (Venue::Bybit, settings.bybit),
        (Venue::Binance, settings.binance),
        (Venue::Coinbase, settings.coinbase),
        (Venue::Hyperliquid, settings.hyperliquid),
    ] {
        let mut config = RecorderConfig::new(venue, endpoint, dir.clone(), shutdown.clone());
        config.budget = budget;
        config.archive_gate = archive_gate.clone();
        states.push(config.ready.clone());
        if matches!(venue, Venue::Bybit) {
            tasks.spawn(infrastructure::bybit::socket::record(config).in_current_span());
        } else {
            tasks.spawn(infrastructure::stream::run(config).in_current_span());
        }
    }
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
    outcome
}

pub fn replay(input: crate::ReplayInput) -> Result<crate::ReplayReport, Error> {
    let source = infrastructure::archive::replay::ArchiveReplay;
    let handler = crate::observation::command::replay::handler::Handler::new(&source);
    crate::cli::replay::replay(input, &handler)
}

pub fn replay_csv(archives: Vec<PathBuf>) -> Result<crate::CsvReport, Error> {
    use crate::observation::command::replay_csv::{command::Command, handler::Handler};
    Handler::new(&infrastructure::bybit::trades_csv::BybitCsv).handle(Command { archives })
}
