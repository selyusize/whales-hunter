mod bootstrap;
mod config;
mod infrastructure;

pub use bootstrap::run;
pub use config::{RecorderConfig, Venue, health_path};
pub use infrastructure::{archive::reader::read_segment, bybit::socket::record};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Ошибка архива")]
    Io(#[from] std::io::Error),
    #[error("Ошибка JSON")]
    Json(#[from] serde_json::Error),
    #[error("Ошибка конфигурации: {0}")]
    Config(String),
    #[error("Недостаточно места для нового сегмента")]
    Capacity,
    #[error("Нарушена целостность сегмента")]
    Integrity,
    #[error("Ошибка задачи")]
    Task(#[from] tokio::task::JoinError),
    #[error("Не удалось получить состояние файловой системы")]
    Disk(#[from] nix::errno::Errno),
    #[error("Ошибка обхода каталога")]
    Directory(#[from] walkdir::Error),
}
