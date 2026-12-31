use crate::{Error, HistorySync, Local, RecorderConfig, SyncReport, Venue, config, infrastructure};
use infrastructure::archive::{
    directory::Directory,
    manifest::SEGMENT_RESERVATION,
    replay::{ArchiveReplay, History},
    run::Run,
    s3,
    writer::require_capacity,
};
use infrastructure::journal::writer::JournalWriter;
use std::{
    fs::File,
    path::PathBuf,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::{sync::watch, task::JoinSet};
use tracing::Instrument;

pub async fn run() -> Result<(), Error> {
    run_recording(false, Some(1)).await
}

pub async fn run_rotating(limit: Option<u64>) -> Result<(), Error> {
    if limit == Some(0) {
        return Err(Error::Config(
            "record-rotating требует положительное число запусков".into(),
        ));
    }
    run_recording(true, limit).await
}

struct RecordingRoot {
    dir: PathBuf,
    directory: Directory,
    archives: Option<Directory>,
}

impl RecordingRoot {
    fn check(&self) -> Result<(), Error> {
        self.directory.check()?;
        if let Some(archives) = &self.archives {
            archives.check()?;
        }
        Ok(())
    }
}

struct StopSignals {
    term: tokio::signal::unix::Signal,
    interrupt: tokio::signal::unix::Signal,
}

impl StopSignals {
    async fn received(&mut self) {
        tokio::select! {
            _ = self.term.recv() => {},
            _ = self.interrupt.recv() => {},
        }
    }
}

async fn run_recording(rotating: bool, limit: Option<u64>) -> Result<(), Error> {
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
    if rotating && !(1..=259200).contains(&seconds) {
        return Err(Error::Config(
            "record-rotating: WHALES_RUN_SECONDS от 1 до 259200".into(),
        ));
    }
    if rotating
        && (settings.storage.mode != config::Mode::Local
            || std::env::var_os("WHALES_RESEARCH_JOURNAL").is_some())
    {
        return Err(Error::Config(
            "record-rotating требует local и автоматически назначает журнал".into(),
        ));
    }
    let archive_path =
        config::option("BYBIT_HISTORY_ROOT").map(|root| PathBuf::from(root).join("archives"));
    let archives = match archive_path {
        Some(path) => Some(Directory::open(&path)?),
        None if dir.ends_with("live") && dir.with_file_name("archives").try_exists()? => {
            Some(Directory::open(&dir.with_file_name("archives"))?)
        }
        None => None,
    };
    let root = RecordingRoot {
        directory: Directory::open(&dir)?,
        dir,
        archives,
    };
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.dir.join(".recorder.lock"))?;
    lock.try_lock().map_err(|e| Error::Config(e.to_string()))?;
    root.check()?;
    infrastructure::archive::gap::recover(&root.dir)?;
    infrastructure::archive::journal_catalog::recover(&root.dir)?;
    let mut signals = StopSignals {
        term: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?,
        interrupt: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?,
    };
    let mut completed = 0u64;
    let mut previous_end = None;
    loop {
        if completed > 0 {
            tokio::select! {
                biased;
                _ = signals.received() => return Ok(()),
                _ = tokio::task::yield_now() => {}
            }
        }
        root.check()?;
        if rotating {
            let journal_limit = (budget / 10).min(infrastructure::journal::format::MAX_BYTES);
            require_capacity(
                &root.dir,
                root.archives.as_ref().map(Directory::path),
                budget,
                4 * SEGMENT_RESERVATION + journal_limit + 4096,
            )?;
            root.check()?;
        }
        let run = rotating
            .then(|| Run::start(&root.dir, &root.directory, previous_end))
            .transpose()?;
        let journal_path = run
            .as_ref()
            .map(|run| run.journal_path(&root.dir))
            .or_else(|| std::env::var_os("WHALES_RESEARCH_JOURNAL").map(PathBuf::from));
        let duration_ended = run_once(
            settings.clone(),
            &root,
            budget,
            seconds,
            journal_path,
            &mut signals,
        )
        .await?;
        if let Some(run) = &run {
            previous_end = Some(run.finish(
                &root.dir,
                &root.directory,
                if duration_ended { "duration" } else { "signal" },
            )?);
        }
        completed = completed.checked_add(1).ok_or(Error::Integrity)?;
        if !duration_ended || limit.is_some_and(|limit| completed >= limit) {
            return Ok(());
        }
    }
}

async fn run_once(
    settings: config::Settings,
    root: &RecordingRoot,
    budget: u64,
    seconds: u64,
    journal_path: Option<PathBuf>,
    signals: &mut StopSignals,
) -> Result<bool, Error> {
    root.check()?;
    let dir = &root.dir;
    let history = if settings.storage.mode == config::Mode::Hybrid {
        Some(Arc::new(storage(settings.storage)?))
    } else {
        None
    };
    let configured_health = config::health_path();
    let health_parent = configured_health
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .canonicalize()?;
    let health_guard = Directory::open(&health_parent)?;
    let health = health_parent.join(configured_health.file_name().ok_or(Error::Integrity)?);
    health_guard.check()?;
    tokio::fs::write(&health, "connecting").await?;
    let archive_gate = Arc::new(Mutex::new(()));
    let (stop, shutdown) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let mut states = Vec::new();
    let source_status = crate::event_register::SourceStatuses::default();
    let status_path = health.with_extension("status.json");
    write_status(&status_path, "starting", &states, &source_status).await?;
    let configurations: Vec<crate::ResearchProfile> =
        match std::env::var_os("WHALES_RESEARCH_PROFILES") {
            Some(path) => serde_json::from_reader(std::io::BufReader::new(File::open(path)?))?,
            None => Vec::new(),
        };
    let profiles = profile_map(configurations.clone())?;
    let journal_limit = (budget / 10).min(infrastructure::journal::format::MAX_BYTES);
    let managed_journal = journal_path
        .as_ref()
        .map(|path| infrastructure::archive::journal_catalog::managed_path(dir, path))
        .transpose()?
        .flatten();
    let journal = match journal_path {
        Some(path) => {
            let origin = std::time::Instant::now();
            let writer = if let Some(path) = &managed_journal {
                let part_limit = config::option("WHALES_JOURNAL_PART_BYTES")
                    .map(|s| {
                        s.parse::<u64>()
                            .map_err(|_| Error::Config("WHALES_JOURNAL_PART_BYTES".into()))
                    })
                    .transpose()?
                    .unwrap_or(infrastructure::journal::format::DEFAULT_PART_BYTES);
                JournalWriter::create_rotating(
                    path,
                    configurations,
                    journal_limit,
                    part_limit,
                    origin,
                )?
            } else {
                JournalWriter::create(&path, configurations, journal_limit, origin)?
            };
            Some(Arc::new(Mutex::new(writer)))
        }
        None if profiles.is_empty() => None,
        None => {
            return Err(Error::Config(
                "WHALES_RESEARCH_PROFILES требует WHALES_RESEARCH_JOURNAL".into(),
            ));
        }
    };
    let ingest = Arc::new(crate::observation::command::ingest::handler::Handler::new(
        profiles,
    ));
    let listener =
        Arc::new(crate::listener::observation::receive_frame::handler::Listener::new(ingest));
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
        config.budget = if journal.is_some() {
            budget.checked_sub(journal_limit).ok_or(Error::Integrity)?
        } else {
            budget
        };
        config.archive_gate = archive_gate.clone();
        states.push((
            venue,
            config.connected.clone(),
            config.ready.clone(),
            config.recorded.clone(),
        ));
        tasks.spawn(
            crate::event_register::record_with_journal(
                config,
                listener.clone(),
                journal.clone(),
                Some(source_status.clone()),
            )
            .in_current_span(),
        );
    }
    let uploader = history.as_ref().map(|history| {
        let history = history.clone();
        tokio::spawn(
            async move {
                let mut delay = 5;
                loop {
                    match upload(&history).await {
                        Ok(report)
                            if report
                                .pending
                                .iter()
                                .all(|key| report.open_journals.contains(key)) =>
                        {
                            delay = 5
                        }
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
    let mut duration_ended = false;
    loop {
        tokio::select! {
            biased;
            _=signals.received()=>break,
            _=&mut end=>{duration_ended=true;break;},
            Some(result)=tasks.join_next()=>{outcome=result.map_err(Error::from).and_then(|value|value);break;}
            _=timer.tick()=>{
                if let Err(error)=root.check().and_then(|_| health_guard.check()){
                    outcome=Err(error);
                    break;
                }
                let ready=states.iter().all(|(_,_,ack,_)|ack.load(Ordering::Acquire));
                if let Err(error)=tokio::fs::write(&health,if ready {"ready"}else{"connecting"}).await {
                    outcome=Err(error.into());
                    break;
                }
                if let Err(error)=write_status(&status_path,"running",&states,&source_status).await {
                    outcome=Err(error);
                    break;
                }
            }
        }
    }
    stop.send_replace(true);
    if let Err(error) = health_guard.check() {
        outcome = outcome.and(Err(error));
    } else if let Err(error) = tokio::fs::write(&health, "stopped").await {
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
    if let Some(journal) = journal {
        if outcome.is_ok() {
            outcome = tokio::task::spawn_blocking(move || {
                journal.lock().map_err(|_| Error::Integrity)?.finish()
            })
            .await?;
        } else {
            drop(journal);
        }
        if managed_journal.is_some() && outcome.is_err() {
            let recovered = root
                .check()
                .and_then(|_| infrastructure::archive::journal_catalog::recover(dir));
            outcome = outcome.and(recovered);
        }
    }
    if let Some(history) = history
        && root.check().is_ok()
        && !matches!(
            tokio::time::timeout(Duration::from_secs(10), upload(&history)).await,
            Ok(Ok(_))
        )
    {
        tracing::warn!("Закрытые сегменты останутся в очереди до следующего запуска");
    }
    if let Err(error) = health_guard.check() {
        outcome = outcome.and(Err(error));
    } else if let Err(error) = write_status(
        &status_path,
        if outcome.is_ok() { "stopped" } else { "failed" },
        &states,
        &source_status,
    )
    .await
    {
        outcome = outcome.and(Err(error));
    }
    outcome?;
    root.check()?;
    Ok(duration_ended)
}

type VenueState = (
    Venue,
    Arc<std::sync::atomic::AtomicBool>,
    Arc<std::sync::atomic::AtomicBool>,
    Arc<std::sync::atomic::AtomicBool>,
);

async fn write_status(
    path: &std::path::Path,
    recorder: &str,
    states: &[VenueState],
    sources: &crate::event_register::SourceStatuses,
) -> Result<(), Error> {
    let venues: Vec<_> = states
        .iter()
        .map(|(venue, socket, ack, recorded)| {
            serde_json::json!({
                "venue": venue,
                "socket_connected": socket.load(Ordering::Acquire),
                "subscriptions_confirmed": ack.load(Ordering::Acquire),
                "raw_appended_in_session": recorded.load(Ordering::Acquire),
            })
        })
        .collect();
    let mut instruments: Vec<_> = sources
        .lock()
        .map_err(|_| Error::Integrity)?
        .values()
        .cloned()
        .collect();
    instruments.sort_by(|a, b| (a.key.venue, &a.key.symbol).cmp(&(b.key.venue, &b.key.symbol)));
    for row in &mut instruments {
        let subscribed = venues.iter().any(|venue| {
            venue["venue"] == serde_json::json!(row.key.venue)
                && venue["socket_connected"] == true
                && venue["subscriptions_confirmed"] == true
                && venue["raw_appended_in_session"] == true
        });
        if recorder != "running" || !subscribed {
            row.transport_ready = false;
            row.flow_usable = false;
            row.book_usable = false;
            row.detectors.single_eligible = false;
            row.detectors.net_eligible = false;
            row.detectors.impact_eligible = false;
        }
    }
    let data = serde_json::to_vec(&serde_json::json!({
        "version": 1,
        "recorder": recorder,
        "updated_at_unix_ms": time::OffsetDateTime::now_utc().unix_timestamp_nanos().div_euclid(1_000_000) as i64,
        "venues": venues,
        "instruments": instruments,
    }))?;
    let temp = path.with_extension("tmp");
    tokio::fs::write(&temp, data).await?;
    tokio::fs::rename(temp, path).await?;
    Ok(())
}

fn profile_map(
    configurations: Vec<crate::ResearchProfile>,
) -> Result<std::collections::HashMap<crate::InstrumentKey, crate::ResearchProfile>, Error> {
    let mut profiles = std::collections::HashMap::new();
    for entry in configurations {
        if !entry.valid() || profiles.insert(entry.flow.key.clone(), entry).is_some() {
            return Err(Error::Config(
                "Некорректный исследовательский профиль".into(),
            ));
        }
    }
    Ok(profiles)
}

#[derive(serde::Serialize)]
pub struct JournalTransition {
    pub sequence: u64,
    pub key: crate::InstrumentKey,
    pub session_id: uuid::Uuid,
    pub transport_ready: bool,
    pub book_quality: crate::Quality,
    pub trades_quality: crate::Quality,
    pub ticker_quality: crate::Quality,
    pub liquidation_quality: crate::Quality,
    pub heartbeat_quality: crate::Quality,
    pub flow_usable: bool,
    pub book_usable: bool,
    pub request_book_recovery: bool,
    pub request_trade_reconnect: bool,
    pub detectors: crate::observation::command::ingest::command::DetectorReadiness,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub named_detectors: std::collections::BTreeMap<
        String,
        crate::observation::command::ingest::command::DetectorReadiness,
    >,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub profile_errors: std::collections::BTreeMap<String, String>,
    pub late_trade: bool,
    pub reason: Option<String>,
}

#[derive(serde::Serialize)]
pub struct JournalReplayReport {
    pub version: u32,
    pub records: u64,
    pub profile_sha256: String,
    pub final_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport_commands_sent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport_commands_acknowledged: Option<u64>,
    pub raw_events_verified: Option<u64>,
    pub raw_gaps_observed: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dynamic_raw_frames_verified: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dynamic_raw_acks_verified: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_evidence: Option<crate::VerifiedEvidence>,
    pub observations: Vec<crate::ResearchObservation>,
    pub transitions: Vec<JournalTransition>,
}

pub fn replay_research(path: PathBuf) -> Result<JournalReplayReport, Error> {
    replay_research_with_archives(path, Vec::new())
}

pub fn replay_research_with_archives(
    path: PathBuf,
    segments: Vec<PathBuf>,
) -> Result<JournalReplayReport, Error> {
    use infrastructure::journal::format;
    let mut listener = None;
    let mut legacy = false;
    let mut without_facts = false;
    let mut without_exact_times = false;
    let origin = std::time::Instant::now();
    let mut observations = Vec::new();
    let mut transitions = Vec::new();
    let mut detector_states = std::collections::HashMap::new();
    let verify_raw = !segments.is_empty();
    let mut raw = infrastructure::journal::raw_verification::Capture::default();
    let mut transport = infrastructure::journal::transport::Proof::default();
    let mut evidence = infrastructure::journal::evidence::Capture::default();
    let proof = infrastructure::archive::journal_catalog::replay(&path, |entry| {
        let record = match entry {
            format::Entry::Header(header) => {
                legacy = header.engine == format::LEGACY_ENGINE;
                without_facts = matches!(
                    header.engine.as_str(),
                    format::LEGACY_ENGINE | format::PREVIOUS_ENGINE
                );
                without_exact_times = header.engine == format::FACTS_ENGINE;
                let profiles = profile_map(header.profiles)?;
                listener = Some(crate::IngestListener::new(Arc::new(
                    crate::IngestHandler::new(profiles),
                )));
                return Ok(());
            }
            format::Entry::Footer(_) => return Ok(()),
            format::Entry::Record(record) => record,
        };
        let listener = listener.as_ref().ok_or(Error::Integrity)?;
        if verify_raw {
            raw.observe(&record.input)?;
        }
        if transport.observe(&record.input, origin)? {
            if format::digest(&())? != record.result_sha256 {
                return Err(Error::Integrity);
            }
            return Ok(());
        }
        let evidence_record = verify_raw.then(|| record.clone());
        let mut result = listener.listen(record.input.restore(origin)?)?;
        if without_facts {
            for observation in &mut result.research_observations {
                observation.facts = None;
            }
        } else if without_exact_times {
            for observation in &mut result.research_observations {
                if let Some(facts) = &mut observation.facts {
                    facts.decision_at = None;
                    facts.window.largest_trade_received_at = None;
                    facts.window.last_included_received_at = None;
                }
            }
        }
        let digest = if legacy && !result.research_observations.is_empty() {
            // Проверяем прежнюю форму результата. Изменившиеся расчёты
            // по-прежнему дают ошибку, повтор не подменяет исходное решение.
            let mut original = result.clone();
            for row in &mut original.research_observations {
                if let Some(assessment) = &mut row.impact {
                    assessment.timing = None;
                }
            }
            format::digest(&original)?
        } else {
            format::digest(&result)?
        };
        if digest != record.result_sha256 {
            return Err(Error::Archive(format!(
                "Результат replay отличается на записи {}",
                record.sequence
            )));
        }
        if observations
            .len()
            .saturating_add(result.research_observations.len())
            > format::MAX_OBSERVATIONS
        {
            return Err(Error::Capacity);
        }
        if let Some(record) = evidence_record {
            evidence.observe(&record, &result)?;
        }
        let readiness = (result.detectors, result.named_detectors.clone());
        let detectors_changed =
            detector_states.insert(result.key.clone(), readiness.clone()) != Some(readiness);
        if result.changed
            || detectors_changed
            || result.reason.is_some()
            || !result.profile_errors.is_empty()
            || result.request_book_recovery
            || result.request_trade_reconnect
            || result.research_late_trade
        {
            if transitions.len() >= format::MAX_OBSERVATIONS {
                return Err(Error::Capacity);
            }
            transitions.push(JournalTransition {
                sequence: record.sequence,
                key: result.key,
                session_id: result.session_id,
                transport_ready: result.transport_ready,
                book_quality: result.book_quality,
                trades_quality: result.trades_quality,
                ticker_quality: result.ticker_quality,
                liquidation_quality: result.liquidation_quality,
                heartbeat_quality: result.heartbeat_quality,
                flow_usable: result.flow_usable,
                book_usable: result.book_usable,
                request_book_recovery: result.request_book_recovery,
                request_trade_reconnect: result.request_trade_reconnect,
                detectors: result.detectors,
                named_detectors: result.named_detectors,
                profile_errors: result.profile_errors,
                late_trade: result.research_late_trade,
                reason: result.reason,
            });
        }
        observations.extend(result.research_observations);
        Ok(())
    })?;
    let mut raw = verify_raw
        .then(|| raw.verify(segments, origin))
        .transpose()?;
    let verified_evidence = raw
        .as_mut()
        .and_then(|report| report.archive.take())
        .map(|archive| {
            evidence.finish(
                archive,
                proof.journal_sha256,
                proof.managed_key,
                observations.len(),
            )
        })
        .transpose()?;
    Ok(JournalReplayReport {
        version: format::VERSION,
        records: proof.records,
        profile_sha256: proof.profile_sha256,
        final_sha256: proof.final_sha256,
        transport_commands_sent: transport.has_commands().then_some(transport.sent),
        transport_commands_acknowledged: transport.has_commands().then_some(transport.acknowledged),
        raw_events_verified: raw.as_ref().map(|report| report.events),
        raw_gaps_observed: raw.as_ref().map(|report| report.gaps),
        dynamic_raw_frames_verified: raw.as_ref().and_then(|report| report.dynamic_frames),
        dynamic_raw_acks_verified: raw.as_ref().and_then(|report| report.dynamic_acks),
        verified_evidence,
        observations,
        transitions,
    })
}

pub fn replay(input: crate::ReplayInput) -> Result<crate::ReplayReport, Error> {
    let source = ArchiveReplay(None);
    let handler = crate::observation::command::replay::handler::Handler::new(&source);
    crate::cli::replay::replay(input, &handler)
}

pub fn replay_csv(archives: Vec<PathBuf>) -> Result<crate::CsvReport, Error> {
    replay_csv_with_coverage(archives, None)
}

pub fn replay_csv_with_coverage(
    archives: Vec<PathBuf>,
    manifest: Option<(PathBuf, String)>,
) -> Result<crate::CsvReport, Error> {
    use crate::observation::command::replay_csv::{command::Command, handler::Handler};
    use infrastructure::bybit::{csv_coverage::Coverage, trades_csv::BybitCsv};
    let coverage = manifest
        .as_ref()
        .map(|(path, pin)| Coverage::load(path, pin, archives.len()))
        .transpose()?;
    Handler::new(&BybitCsv(coverage)).handle(Command {
        archives,
        coverage_manifest_sha256: manifest.map(|(_, pin)| pin),
    })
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
        cached = report.cached.len(),
        conflicts = report.conflicts.len(),
        gaps = report.gaps.len(),
        open_journals = report.open_journals.len(),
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
        .as_ref()
        .map(|remote| remote as &dyn crate::HistoryStorage);
    Ok(infrastructure::archive::sync::audit(&local, remote).await?)
}

pub async fn list_history() -> Result<Vec<String>, Error> {
    Ok(storage(config::load()?.storage)?.list().await?)
}

pub async fn export_replay(mut input: crate::ReplayInput, history: bool) -> Result<(), Error> {
    let source = if history {
        let mut keys = std::collections::HashSet::new();
        input.segments.retain(|key| keys.insert(key.clone()));
        ArchiveReplay(Some(storage(config::load()?.storage)?))
    } else {
        ArchiveReplay(None)
    };
    tokio::task::spawn_blocking(move || {
        let handler = crate::observation::command::replay::handler::Handler::new(&source);
        crate::cli::replay::ndjson(input, &handler)
    })
    .await?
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

pub fn subscription_router<
    R: crate::observation::entity::subscription::repository::Repository + 'static,
>(
    repository: Arc<R>,
    credentials: crate::http::auth::CredentialRegistry,
) -> axum::Router {
    crate::http::routes::router(
        crate::observation::command::set_subscription::handler::Handler::new(repository.clone()),
        crate::observation::query::get_subscription::fetcher::Fetcher::new(repository),
        credentials,
    )
}

pub async fn serve_api() -> Result<(), Error> {
    let settings = config::load_api()?;
    let credentials = crate::http::auth::CredentialRegistry::from_json(&settings.credentials)
        .map_err(|_| Error::Config("WHALES_API_CREDENTIALS_FILE".into()))?;
    let repository = infrastructure::persistence::observation::subscription_repository::PostgresSubscriptionRepository::connect_local(&settings.pg_dsn)
        .await.map_err(|_| Error::Config("WHALES_API_PG_DSN или миграции PostgreSQL".into()))?;
    let history = Arc::new(infrastructure::persistence::observation::history_repository::PostgresHistoryRepository::new(repository.history_pool()));
    let history_state = crate::http::state::HistoryState {
        list: crate::observation::query::list_signals::fetcher::Fetcher::new(history.clone()),
        overview: crate::observation::aggregate::signal_overview::Aggregate::new(
            crate::observation::query::get_signal::fetcher::Fetcher::new(history.clone()),
            crate::observation::query::get_evidence::fetcher::Fetcher::new(history),
        ),
    };
    let routes = subscription_router(Arc::new(repository), credentials.clone()).merge(
        crate::http::routes::history_router(history_state, credentials),
    );
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let listener = tokio::net::TcpListener::bind(settings.bind).await?;
    axum::serve(listener, routes)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = term.recv() => {},
                _ = tokio::signal::ctrl_c() => {},
            }
        })
        .await?;
    Ok(())
}

pub async fn run_bybit_application(
    config: crate::RecorderConfig,
    catalog: crate::observation::entity::subscription::profile_catalog::ProfileCatalog,
    snapshots: tokio::sync::mpsc::Receiver<
        Vec<crate::observation::entity::subscription::subscription::Declaration>,
    >,
    journal: crate::JournalWriter,
    notices: tokio::sync::mpsc::Sender<
        crate::event_register::subscription_runtime::ApplicationNotice,
    >,
) -> Result<(), Error> {
    use crate::{
        listener::observation::apply_subscription::handler::Listener,
        observation::{
            command::apply_subscriptions::handler::Handler,
            entity::subscription::application::Application,
        },
    };
    let supported = catalog
        .supported()
        .into_iter()
        .filter(|((key, _), _)| key.venue == crate::MarketVenue::Bybit)
        .collect();
    let listener = Listener::new(Handler::new(Application::new(supported), catalog, None));
    crate::event_register::subscription_runtime::run(
        config,
        listener,
        None,
        crate::event_register::subscription_runtime::Snapshots::External(snapshots),
        journal,
        notices,
    )
    .await
}

pub async fn run_bybit_application_with_repository<R>(
    config: crate::RecorderConfig,
    catalog: crate::observation::entity::subscription::profile_catalog::ProfileCatalog,
    repository: Arc<R>,
    journal: crate::JournalWriter,
    notices: tokio::sync::mpsc::Sender<
        crate::event_register::subscription_runtime::ApplicationNotice,
    >,
) -> Result<(), Error>
where
    R: crate::observation::entity::subscription::repository::SnapshotRepository
        + crate::observation::entity::subscription::repository::ConfirmRepository
        + crate::observation::entity::subscription::repository::StatusRepository
        + 'static,
{
    use crate::{
        event_register::subscription_runtime::{self, Snapshots},
        listener::observation::apply_subscription::handler::Listener,
        observation::{
            command::apply_subscriptions::handler::Handler,
            entity::subscription::application::Application,
            query::subscription_snapshot::fetcher::Fetcher,
        },
    };
    let supported = catalog
        .supported()
        .into_iter()
        .filter(|((key, _), _)| key.venue == crate::MarketVenue::Bybit)
        .collect();
    let listener = Listener::new(Handler::new(
        Application::new(supported),
        catalog,
        Some(repository.clone()),
    ));
    let status = crate::listener::observation::publish_status::handler::Listener::new(
        crate::observation::command::publish_status::handler::Handler::new(repository.clone()),
    );
    let (sender, snapshots) = tokio::sync::mpsc::channel(1);
    let poller = tokio::spawn(async move {
        let fetcher = Fetcher::new(repository.as_ref());
        loop {
            let at = std::time::Instant::now();
            let Ok(Ok(rows)) =
                tokio::time::timeout(std::time::Duration::from_secs(2), fetcher.fetch()).await
            else {
                return;
            };
            if sender.try_send((at, rows)).is_err() {
                return;
            }
            tokio::select! {
                _ = sender.closed() => return,
                _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {},
            }
        }
    });
    let outcome = subscription_runtime::run(
        config,
        listener,
        Some(status),
        Snapshots::Captured(snapshots),
        journal,
        notices,
    )
    .await;
    poller.abort();
    let _ = poller.await;
    outcome
}
