#[tokio::main]
async fn main() -> Result<(), whales::Error> {
    let operation = std::env::args().nth(1);
    if matches!(operation.as_deref(), Some("history-sync" | "history-audit")) {
        let report = if operation.as_deref() == Some("history-audit") {
            whales::audit_history().await?
        } else {
            whales::sync_history().await?
        };
        println!("{}", serde_json::to_string(&report)?);
        if !report.pending.is_empty() || !report.conflicts.is_empty() {
            return Err(whales::Error::Archive(
                "Проверены не все копии истории".into(),
            ));
        }
        return Ok(());
    }
    if operation.as_deref() == Some("history-list") {
        println!("{}", serde_json::to_string(&whales::list_history().await?)?);
        return Ok(());
    }
    if operation.as_deref() == Some("replay") {
        let history = std::env::args_os()
            .nth(2)
            .is_some_and(|arg| arg == "--history");
        let segments: Vec<_> = std::env::args_os()
            .skip(if history { 3 } else { 2 })
            .map(std::path::PathBuf::from)
            .collect();
        if segments
            .iter()
            .any(|path| path.as_os_str().as_encoded_bytes().starts_with(b"--"))
        {
            return Err(whales::Error::Config(
                "replay принимает только пути. Для CSV доступен только анализ сделок A/B".into(),
            ));
        }
        if history {
            let report = whales::replay_history(whales::ReplayInput { segments }).await?;
            serde_json::to_writer(std::io::stdout().lock(), &report)?;
        } else if segments.iter().any(|path| {
            path.extension()
                .is_some_and(|ext| ext == "csv" || ext == "gz")
        }) {
            let report = whales::replay_csv(segments)?;
            serde_json::to_writer(std::io::stdout().lock(), &report)?;
        } else {
            let report = whales::replay(whales::ReplayInput { segments })?;
            serde_json::to_writer(std::io::stdout().lock(), &report)?;
        }
        println!();
        return Ok(());
    }
    if std::env::args().nth(1).as_deref() == Some("verify") {
        let path = std::env::args_os()
            .nth(2)
            .ok_or_else(|| whales::Error::Config("Укажите путь к сегменту".into()))?;
        let frames = whales::read_segment(std::path::Path::new(&path))?;
        println!("Проверено кадров: {}", frames.len());
        return Ok(());
    }
    if std::env::args().nth(1).as_deref() == Some("health") {
        let path = whales::health_path();
        if std::fs::read_to_string(&path)? == "ready"
            && std::fs::metadata(&path)?
                .modified()?
                .elapsed()
                .is_ok_and(|age| age.as_secs() < 5)
        {
            return Ok(());
        }
        return Err(whales::Error::Config("Потоки не готовы".into()));
    }
    if operation.is_some() {
        return Err(whales::Error::Config("Неизвестная команда".into()));
    }
    tracing_subscriber::fmt()
        .json()
        .with_current_span(true)
        .init();
    let span = tracing::info_span!(
        "recorder",
        service = "whales",
        operation = "observation/record"
    );
    tracing::Instrument::instrument(whales::run(), span).await
}
