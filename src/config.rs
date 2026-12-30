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
    pub shutdown: watch::Receiver<bool>,
    pub ready: Arc<AtomicBool>,
    pub budget: u64,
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
            dir,
            shutdown,
            ready: Arc::new(AtomicBool::new(false)),
            budget: 150_000_000_000,
            archive_gate: Arc::new(Mutex::new(())),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    pub bybit: String,
    pub binance: String,
    pub coinbase: String,
    pub hyperliquid: String,
}

pub(crate) fn load() -> Result<Settings, Error> {
    let mut settings: Settings = toml::from_str(include_str!("../config/observation.toml"))
        .map_err(|e| Error::Config(e.to_string()))?;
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
