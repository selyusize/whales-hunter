#[tokio::main]
async fn main() -> Result<(), whales::Error> {
    let operation = std::env::args().nth(1);
    if operation.as_deref() == Some("serve-api") {
        if std::env::args().nth(2).is_some() {
            return Err(whales::Error::Config("serve-api".into()));
        }
        return whales::http_api::serve_api().await;
    }
    if matches!(operation.as_deref(), Some("history-sync" | "history-audit")) {
        let report = if operation.as_deref() == Some("history-audit") {
            whales::audit_history().await?
        } else {
            whales::sync_history().await?
        };
        println!("{}", serde_json::to_string(&report)?);
        if !report.pending.is_empty()
            || !report.conflicts.is_empty()
            || (operation.as_deref() == Some("history-audit")
                && (!report.gaps.is_empty() || (report.verified == 0 && report.matched.is_empty())))
        {
            return Err(whales::Error::Archive(
                "История неполна или не все копии проверены".into(),
            ));
        }
        return Ok(());
    }
    if operation.as_deref() == Some("history-list") {
        println!("{}", serde_json::to_string(&whales::list_history().await?)?);
        return Ok(());
    }
    if operation.as_deref() == Some("recent-trades") {
        use std::io::Write;
        let mut args = std::env::args().skip(2);
        let symbol = args
            .next()
            .ok_or_else(|| whales::Error::Config("recent-trades SYMBOL".into()))?;
        if args.next().is_some() {
            return Err(whales::Error::Config("recent-trades SYMBOL".into()));
        }
        let base =
            std::env::var("WHALES_BYBIT_REST").unwrap_or_else(|_| "https://api.bybit.com".into());
        let raw = whales::fetch_recent_trades(&base, &symbol).await?;
        std::io::stdout().lock().write_all(&raw)?;
        return Ok(());
    }
    if operation.as_deref() == Some("reconcile-trades") {
        let mut args = std::env::args_os().skip(2);
        let symbol = args.next().and_then(|v| v.into_string().ok());
        let before = args.next().and_then(|v| v.into_string().ok());
        let after = args.next().and_then(|v| v.into_string().ok());
        let recent_json = args.next().map(std::path::PathBuf::from);
        let (Some(symbol), Some(before_id), Some(after_id), Some(recent_json)) =
            (symbol, before, after, recent_json)
        else {
            return Err(whales::Error::Config(
                "reconcile-trades SYMBOL BEFORE_ID AFTER_ID RECENT_JSON SEGMENTS...".into(),
            ));
        };
        let report = whales::reconcile_trades(whales::ReconcileInput {
            symbol,
            before_id,
            after_id,
            recent_json,
            segments: args.map(std::path::PathBuf::from).collect(),
        })?;
        serde_json::to_writer(std::io::stdout().lock(), &report)?;
        println!();
        return Ok(());
    }
    if let Some(command @ ("reconcile-position" | "compare-markets" | "rank-addresses")) =
        operation.as_deref()
    {
        let mut args = std::env::args_os().skip(2);
        let path = args
            .next()
            .ok_or_else(|| whales::Error::Config(format!("{command} INPUT_JSON")))?;
        if args.next().is_some() {
            return Err(whales::Error::Config(format!("{command} INPUT_JSON")));
        }
        let reader = std::io::BufReader::new(std::fs::File::open(path)?);
        match command {
            "reconcile-position" => serde_json::to_writer(
                std::io::stdout().lock(),
                &whales::reconcile_position(serde_json::from_reader(reader)?)?,
            )?,
            "compare-markets" => serde_json::to_writer(
                std::io::stdout().lock(),
                &whales::compare_markets(serde_json::from_reader(reader)?)?,
            )?,
            "rank-addresses" => serde_json::to_writer(
                std::io::stdout().lock(),
                &whales::rank_addresses(serde_json::from_reader(reader)?)?,
            )?,
            _ => return Err(whales::Error::Config("Неизвестная команда".into())),
        }
        println!();
        return Ok(());
    }
    if operation.as_deref() == Some("compare-flow") {
        let mut args = std::env::args_os().skip(2);
        let path = args
            .next()
            .ok_or_else(|| whales::Error::Config("compare-flow INPUT_JSON".into()))?;
        if args.next().is_some() {
            return Err(whales::Error::Config("compare-flow INPUT_JSON".into()));
        }
        let input = serde_json::from_reader(std::io::BufReader::new(std::fs::File::open(path)?))?;
        let report = whales::compare_flow(input)?;
        serde_json::to_writer(std::io::stdout().lock(), &report)?;
        println!();
        return Ok(());
    }
    if operation.as_deref() == Some("detect-flow") {
        let mut args = std::env::args_os().skip(2);
        let path = args
            .next()
            .ok_or_else(|| whales::Error::Config("detect-flow INPUT_JSON".into()))?;
        if args.next().is_some() {
            return Err(whales::Error::Config("detect-flow INPUT_JSON".into()));
        }
        let input = serde_json::from_reader(std::io::BufReader::new(std::fs::File::open(path)?))?;
        let report = whales::detect_flow(input)?;
        serde_json::to_writer(std::io::stdout().lock(), &report)?;
        println!();
        return Ok(());
    }
    if operation.as_deref() == Some("replay-research") {
        let mut args = std::env::args_os().skip(2);
        let path = args.next().ok_or_else(|| {
            whales::Error::Config("replay-research JOURNAL [RAW_SEGMENTS...]".into())
        })?;
        let report = whales::replay_research_with_archives(
            std::path::PathBuf::from(path),
            args.map(std::path::PathBuf::from).collect(),
        )?;
        serde_json::to_writer(std::io::stdout().lock(), &report)?;
        println!();
        return Ok(());
    }
    if operation.as_deref() == Some("replay") {
        let mut args = std::env::args_os().skip(2).peekable();
        let ndjson = args.next_if(|arg| arg == "--ndjson").is_some();
        let history = args.next_if(|arg| arg == "--history").is_some();
        let coverage = if !history && args.next_if(|arg| arg == "--csv-coverage").is_some() {
            let usage =
                || whales::Error::Config("replay --csv-coverage MANIFEST SHA256 CSV...".into());
            let path = args.next().ok_or_else(usage)?;
            let pin = args
                .next()
                .and_then(|s| s.into_string().ok())
                .ok_or_else(usage)?;
            Some((std::path::PathBuf::from(path), pin))
        } else {
            None
        };
        let segments: Vec<_> = args.map(std::path::PathBuf::from).collect();
        if segments
            .iter()
            .any(|path| path.as_os_str().as_encoded_bytes().starts_with(b"--"))
        {
            return Err(whales::Error::Config(
                "replay принимает только пути. Для CSV доступен только анализ сделок A/B".into(),
            ));
        }
        if ndjson {
            if coverage.is_some()
                || segments.iter().any(|path| {
                    !path
                        .extension()
                        .is_some_and(|ext| ext == "zst" || ext == "gap")
                })
            {
                return Err(whales::Error::Config(
                    "replay --ndjson [--history] SEGMENT.zst|MARKER.gap ...".into(),
                ));
            }
            return whales::export_replay(whales::ReplayInput { segments }, history).await;
        }
        if history {
            let report = whales::replay_history(whales::ReplayInput { segments }).await?;
            serde_json::to_writer(std::io::stdout().lock(), &report)?;
        } else if coverage.is_some()
            || segments.iter().any(|path| {
                path.extension()
                    .is_some_and(|ext| ext == "csv" || ext == "gz")
            })
        {
            let report = whales::replay_csv_with_coverage(segments, coverage)?;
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
    let rotation_limit = if operation.as_deref() == Some("record-rotating") {
        let mut args = std::env::args().skip(2);
        let limit = args
            .next()
            .map(|arg| {
                arg.parse::<u64>()
                    .map_err(|_| whales::Error::Config("record-rotating [RUNS]".into()))
            })
            .transpose()?;
        if args.next().is_some() {
            return Err(whales::Error::Config("record-rotating [RUNS]".into()));
        }
        Some(limit)
    } else {
        None
    };
    if operation.is_some() && rotation_limit.is_none() {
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
    tracing::Instrument::instrument(
        async {
            match rotation_limit {
                Some(limit) => whales::run_rotating(limit).await,
                None => whales::run().await,
            }
        },
        span,
    )
    .await
}
