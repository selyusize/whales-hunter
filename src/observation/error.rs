#[derive(Debug, thiserror::Error)]
pub enum RepositoryError {
    #[error("Запись не найдена")]
    NotFound,
    #[error("Повтор ID с другим содержимым")]
    Conflict,
    #[error("Повреждённая запись: {0}")]
    Corrupt(String),
    #[error("Запись отклонена: {0}")]
    Rejected(&'static str),
    #[error("Хранилище недоступно: {0}")]
    Unavailable(String),
}

#[derive(Debug, thiserror::Error)]
pub enum DeliveryError {
    #[error("Публикация из воспроизведения запрещена")]
    Replay,
    #[error("Тип предназначен только для теневого подписчика")]
    ShadowOnly,
    #[error("Некорректное событие: {0}")]
    Invalid(&'static str),
    #[error("Несовместимый JSON события: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Ошибка outbox: {0}")]
    Repository(#[from] RepositoryError),
    #[error("Ошибка брокера: {0}")]
    Broker(String),
}

#[derive(Debug, thiserror::Error)]
pub enum SubscriptionError {
    #[error("Некорректная декларация: {0}")]
    Invalid(&'static str),
    #[error("Нет доступа к подписке")]
    Forbidden,
    #[error("Подписка или ревизия не найдена")]
    NotFound,
    #[error("Конфликт ревизий")]
    Conflict,
    #[error("Повреждённая декларация: {0}")]
    Corrupt(String),
    #[error("Хранилище подписок недоступно: {0}")]
    Unavailable(String),
}

#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    #[error("Некорректный запрос истории")]
    Invalid,
    #[error("Наблюдение не найдено")]
    NotFound,
    #[error("Повреждённое историческое наблюдение: {0}")]
    Corrupt(String),
    #[error("Хранилище истории недоступно: {0}")]
    Unavailable(String),
}
