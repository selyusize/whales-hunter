#[tokio::main]
async fn main() -> Result<(), whales::Error> {
    if std::env::args().nth(1).as_deref() == Some("replay") {
        let segments = std::env::args_os()
            .skip(2)
            .map(std::path::PathBuf::from)
            .collect();
        let report = whales::replay(whales::ReplayInput { segments })?;
        serde_json::to_writer(std::io::stdout().lock(), &report)?;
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
