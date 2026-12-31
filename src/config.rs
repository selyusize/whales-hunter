use crate::Error;
use serde::{Deserialize, Serialize};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex, atomic::AtomicBool},
};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Venue {
    Bybit,
    Binance,
    Coinbase,
    Hyperliquid,
}

impl std::fmt::Display for Venue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Bybit => "bybit",
            Self::Binance => "binance",
            Self::Coinbase => "coinbase",
            Self::Hyperliquid => "hyperliquid",
        })
    }
}

pub struct RecorderConfig {
    pub venue: Venue,
    pub endpoint: String,
    pub dir: PathBuf,
    pub archives: Option<PathBuf>,
    pub shutdown: watch::Receiver<bool>,
    pub ready: Arc<AtomicBool>,
    pub budget: u64,
    pub(crate) connected: Arc<AtomicBool>,
    pub(crate) recorded: Arc<AtomicBool>,
    pub(crate) archive_gate: Arc<Mutex<()>>,
}

impl RecorderConfig {
    pub fn new(
        venue: Venue,
        endpoint: String,
        dir: PathBuf,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            venue,
            endpoint,
            archives: dir
                .ends_with("live")
                .then(|| dir.with_file_name("archives")),
            dir,
            shutdown,
            ready: Arc::new(AtomicBool::new(false)),
            budget: 150_000_000_000,
            connected: Arc::new(AtomicBool::new(false)),
            recorded: Arc::new(AtomicBool::new(false)),
            archive_gate: Arc::new(Mutex::new(())),
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    #[serde(default)]
    pub storage: Storage,
    pub bybit: String,
    pub binance: String,
    pub coinbase: String,
    pub hyperliquid: String,
}

pub(crate) fn load() -> Result<Settings, Error> {
    let raw = match std::env::var_os("WHALES_CONFIG") {
        Some(path) => std::fs::read_to_string(path)?,
        None => include_str!("../config/observation.toml").to_owned(),
    };
    let mut settings: Settings =
        toml::from_str(&raw).map_err(|_| Error::Config("Некорректный файл конфигурации".into()))?;
    if let Some(mode) = option("WHALES_STORAGE_MODE") {
        settings.storage.mode = match mode.as_str() {
            "local" => Mode::Local,
            "hybrid" => Mode::Hybrid,
            _ => return Err(Error::Config("WHALES_STORAGE_MODE".into())),
        };
    }
    for (name, url) in [
        ("WHALES_BYBIT", &mut settings.bybit),
        ("WHALES_BINANCE", &mut settings.binance),
        ("WHALES_COINBASE", &mut settings.coinbase),
        ("WHALES_HYPERLIQUID", &mut settings.hyperliquid),
    ] {
        if let Ok(value) = std::env::var(name) {
            *url = value;
        }
        if !(url.starts_with("wss://") || url.starts_with("ws://127.0.0.1:"))
            || url.contains('@')
            || url.contains('?')
        {
            return Err(Error::Config(name.into()));
        }
    }
    Ok(settings)
}

pub fn health_path() -> PathBuf {
    std::env::var_os("WHALES_HEALTH_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp/whales.health"))
}

#[derive(Deserialize, Default, Copy, Clone, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Mode {
    #[default]
    Local,
    Hybrid,
}

#[derive(Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct Storage {
    pub mode: Mode,
    #[serde(default)]
    pub s3: S3Settings,
}

#[derive(Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct S3Settings {
    pub bucket: String,
    pub region: String,
    pub prefix: String,
    pub endpoint: Option<String>,
}

pub(crate) fn option(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

pub(crate) struct ApiSettings {
    pub bind: std::net::SocketAddr,
    pub credentials: Vec<u8>,
    pub pg_dsn: String,
}

pub(crate) fn load_api() -> Result<ApiSettings, Error> {
    use std::io::Read;
    let bind: std::net::SocketAddr = std::env::var("WHALES_API_BIND")
        .map_err(|_| Error::Config("WHALES_API_BIND".into()))?
        .parse()
        .map_err(|_| Error::Config("WHALES_API_BIND".into()))?;
    if !bind.ip().is_loopback() || bind.port() == 0 {
        return Err(Error::Config(
            "WHALES_API_BIND: нужен loopback и явный порт".into(),
        ));
    }
    let path = std::env::var_os("WHALES_API_CREDENTIALS_FILE")
        .ok_or_else(|| Error::Config("WHALES_API_CREDENTIALS_FILE".into()))?;
    let mut credentials = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| Error::Config("WHALES_API_CREDENTIALS_FILE".into()))?
        .take(65_537)
        .read_to_end(&mut credentials)
        .map_err(|_| Error::Config("WHALES_API_CREDENTIALS_FILE".into()))?;
    let pg_dsn = std::env::var("WHALES_API_PG_DSN")
        .map_err(|_| Error::Config("WHALES_API_PG_DSN".into()))?;
    Ok(ApiSettings {
        bind,
        credentials,
        pg_dsn,
    })
}
