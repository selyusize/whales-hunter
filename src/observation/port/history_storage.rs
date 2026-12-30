use std::time::SystemTime;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("Ошибка файловой системы: {0}")]
    Io(#[from] std::io::Error),
    #[error("Нарушена целостность истории")]
    Integrity,
    #[error("Ошибка доступа к S3")]
    Unavailable,
    #[error("Недопустимый ключ истории")]
    Key,
}

pub struct Metadata {
    pub size: u64,
    pub modified: SystemTime,
}

#[async_trait::async_trait]
pub trait HistoryStorage: Send + Sync {
    async fn read(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError>;
    /// false означает, что объект уже существует. Перезапись запрещена.
    async fn create(&self, key: &str, data: Vec<u8>) -> Result<bool, StorageError>;
    async fn metadata(&self, key: &str) -> Result<Option<Metadata>, StorageError>;
    async fn list(&self) -> Result<Vec<String>, StorageError>;
}
