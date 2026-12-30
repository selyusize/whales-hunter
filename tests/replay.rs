use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};
use whales::{MarketData, ReplayEntry, ReplayInput, Venue, replay};

mod common;

fn segment(dir: &Path, payloads: &[Value]) -> Result<PathBuf, Box<dyn std::error::Error>> {
    common::archive(dir, Venue::Bybit, "shutdown", payloads)
}

fn trade(id: usize, price: &str) -> Value {
    json!({"i":id.to_string(),"T":1700000000000i64,"s":"BTCUSDT","S":"Buy",
        "p":price,"v":"0.02","seq":7,"BT":false})
}

fn packet(trades: &[Value]) -> Value {
    json!({"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1700000000001i64,"data":trades})
}

#[test]
fn same_seq_distinct_trades() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let trades: Vec<_> = (0..1025).map(|id| trade(id, "100.01")).collect();
    let first = packet(&trades[..1024]);
    let second = packet(&trades[1024..]);
    let path = segment(dir.path(), &[first.clone(), second, first])?;
    let input = || ReplayInput {
        segments: vec![path.clone()],
    };
    let report = replay(input())?;
    assert_eq!(report.entries.len(), 1025);
    assert_eq!(report.duplicate_trades, 1024);
    assert_eq!(report.conflicting_trades, 0);
    for (id, entry) in report.entries.iter().enumerate() {
        let ReplayEntry::Event { event } = entry else {
            return Err("нет сделки".into());
        };
        let MarketData::Trade(trade) = &event.data else {
            return Err("нет сделки".into());
        };
        assert_eq!(trade.id, id.to_string());
        assert_eq!(event.exchange_sequence, Some(7));
    }
    assert_eq!(report, replay(input())?);
    Ok(())
}

#[test]
fn conflicting_trade_id() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = segment(
        dir.path(),
        &[packet(&[trade(1, "100.01")]), packet(&[trade(1, "100.02")])],
    )?;
    let report = replay(ReplayInput {
        segments: vec![path],
    })?;
    assert_eq!(report.conflicting_trades, 1);
    assert!(matches!(
        report.entries.as_slice(),
        [ReplayEntry::Event { .. }, ReplayEntry::Gap { .. }]
    ));
    Ok(())
}

#[test]
fn truncated_tail() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = segment(dir.path(), &[packet(&[trade(1, "100.01")])])?;
    let mut content = std::fs::read(&path)?;
    content.pop();
    std::fs::write(&path, content)?;
    let report = replay(ReplayInput {
        segments: vec![path],
    })?;
    assert!(matches!(
        report.entries.as_slice(),
        [ReplayEntry::Gap { .. }]
    ));
    Ok(())
}

#[test]
fn preserves_book_ticker_and_liquidation_metadata() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let book: Value = serde_json::from_str(include_str!("fixtures/book.json"))?;
    let mut ticker: Value = serde_json::from_str(include_str!("fixtures/ticker.json"))?;
    ticker["type"] = json!("delta");
    ticker["data"]["fundingRate"] = json!("-0.000123456789");
    let liquidation: Value = serde_json::from_str(include_str!("fixtures/liquidation.json"))?;
    let path = segment(
        dir.path(),
        &[book, ticker, liquidation.clone(), liquidation],
    )?;
    let report = replay(ReplayInput {
        segments: vec![path],
    })?;
    assert_eq!(report.entries.len(), 4);
    let [
        ReplayEntry::Event { event: book },
        ReplayEntry::Event { event: ticker },
        ReplayEntry::Event { event: liq_a },
        ReplayEntry::Event { event: liq_b },
    ] = report.entries.as_slice()
    else {
        return Err("некорректная последовательность".into());
    };
    let MarketData::Book(update) = &book.data else {
        return Err("нет стакана".into());
    };
    assert_eq!(book.exchange_sequence, Some(12));
    assert_eq!(update.engine_time_ms, Some(1699999999999));
    assert_eq!(update.bids[0].price.to_string(), "99");
    let MarketData::Ticker(update) = &ticker.data else {
        return Err("нет тикера".into());
    };
    assert_eq!(ticker.exchange_sequence, Some(150));
    assert_eq!(
        update.mark_price.ok_or("нет markPrice")?.to_string(),
        "2000.01"
    );
    assert_eq!(
        update.funding_rate.ok_or("нет fundingRate")?.to_string(),
        "-0.000123456789"
    );
    assert_eq!(update.index_price, None);
    assert_eq!(liq_a.data, liq_b.data);
    assert_ne!(liq_a.frame_sequence, liq_b.frame_sequence);
    let MarketData::Liquidation(liquidation) = &liq_a.data else {
        return Err("нет ликвидации".into());
    };
    assert_eq!(liquidation.liquidated_side, whales::Side::Buy);
    assert_eq!(report.duplicate_trades, 0);
    let encoded = serde_json::to_string(&report)?;
    assert!(!encoded.contains("\"kind\":\"delta\""));
    assert!(encoded.contains("\"mark_price\":\"2000.01\""));
    Ok(())
}

#[test]
fn rejects_missing_fields_without_losing_recorded_order() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let mut broken = trade(1, "100.01");
    broken.as_object_mut().ok_or("не объект")?.remove("p");
    let path = segment(
        dir.path(),
        &[
            packet(&[trade(0, "100.01")]),
            packet(&[broken]),
            packet(&[trade(2, "100.01")]),
        ],
    )?;
    let input = || ReplayInput {
        segments: vec![path.clone()],
    };
    let report = replay(input())?;
    assert_eq!(report, replay(input())?);
    assert!(matches!(
        report.entries.as_slice(),
        [
            ReplayEntry::Event { .. },
            ReplayEntry::Gap { .. },
            ReplayEntry::Event { .. }
        ]
    ));
    Ok(())
}

#[test]
fn explicit_session_disconnect_is_a_gap() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = segment(dir.path(), &[packet(&[trade(1, "100.01")])])?;
    let manifest = path.with_extension("json");
    let mut value: Value = serde_json::from_slice(&std::fs::read(&manifest)?)?;
    value["end"] = json!("queue");
    std::fs::write(manifest, serde_json::to_vec(&value)?)?;
    let report = replay(ReplayInput {
        segments: vec![path],
    })?;
    assert!(matches!(
        report.entries.as_slice(),
        [ReplayEntry::Event { .. }, ReplayEntry::Gap { .. }]
    ));
    Ok(())
}

#[test]
fn cli_replays_without_exchange_credentials() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = segment(dir.path(), &[packet(&[trade(1, "100.010000000001")])])?;
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .env_clear()
        .arg("replay")
        .arg(path)
        .output()?;
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(
        report["entries"][0]["event"]["data"]["price"],
        "100.010000000001"
    );
    assert_eq!(report["entries"][0]["event"]["quote"], "USDT");
    assert_eq!(report["entries"][0]["event"]["data"]["block_trade"], false);
    assert_eq!(report["duplicate_trades"], 0);
    Ok(())
}

const CSV: &str = "timestamp,symbol,side,size,price,trdMatchID,extra
1797724800.0001,BTCUSDT,Buy,1,60000,a,x
1797724800.9999,BTCUSDT,Buy,0.5,80000,b,x
1797724800.9999,BTCUSDT,Sell,1,25000,c,x
1797724801,BTCUSDT,Sell,2,50000,d,x
1797724802,BTCUSDT,Buy,1,99999.999999,e,x
1797724803,BTCUSDT,Buy,1,100000,f,x
1797724803,BTCUSDT,Sell,1,25000.000001,g,x
";

fn replay_files(paths: &[&Path]) -> std::io::Result<std::process::Output> {
    std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .env_clear()
        .arg("replay")
        .args(paths)
        .output()
}

#[test]
fn csv_replay_is_trade_only_and_uses_exact_utc_seconds() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("BTCUSDT2026-12-20.csv");
    std::fs::write(&path, CSV)?;
    let output = replay_files(&[&path])?;
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["missing"], json!(["received_at", "BT", "orderbook"]));
    let day = &report["days"][0];
    assert_eq!(day["p999_trade"], "100000");
    assert_eq!(day["rows"], 7);
    assert_eq!(day["large_trades"], 2);
    assert_eq!(day["qualifying_seconds"], 2);
    assert_eq!(day["missed_seconds"], 1);
    assert_eq!(day["sha256"], hex::encode(Sha256::digest(CSV.as_bytes())));
    assert_eq!(output.stdout, replay_files(&[&path])?.stdout);
    for mode in ["--latency", "--detector-c", "--detector-d"] {
        assert!(!replay_files(&[Path::new(mode), &path])?.status.success());
    }
    Ok(())
}

#[test]
fn csv_rejects_bad_rows_and_mixed_sources() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("BTCUSDT2026-12-20.csv");
    for invalid in [
        CSV.replace(",b,", ",a,"),
        CSV.replace("BTCUSDT", "ETHUSDT"),
        CSV.replace("1797724801", "1797811200"),
        CSV.replace("trdMatchID", "unknown"),
        CSV.replace("60000", "-1"),
        CSV.replace("1797724801,BTC", "1797724800.9998,BTC"),
        CSV.replace("1,60000", "2,79228162514264337593543950335"),
        CSV.replace("1,60000", "0.9,0.0000000000000000000000000001"),
        CSV.replace("Buy", "Unknown"),
        CSV.lines().next().ok_or("нет заголовка")?.to_owned(),
    ] {
        std::fs::write(&path, invalid)?;
        let output = replay_files(&[&path])?;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
    }
    std::fs::write(&path, CSV)?;
    assert!(!replay_files(&[&path, &path])?.status.success());
    assert!(
        !replay_files(&[&segment(dir.path(), &[packet(&[trade(1, "100")])])?, &path])?
            .status
            .success()
    );
    Ok(())
}

#[test]
fn gzip_pilot_uses_previous_day_and_half_open_cooldown() -> Result<(), Box<dyn std::error::Error>> {
    use flate2::{Compression, write::GzEncoder};
    let dir = tempfile::tempdir()?;
    let train = dir.path().join("BTCUSDT2026-12-20.csv");
    let test = dir.path().join("BTCUSDT2026-12-21.csv.gz");
    let header = "timestamp,symbol,side,size,price,trdMatchID\n";
    let mut history = header.to_string();
    for i in 0..87 {
        history.push_str(&format!("{},BTCUSDT,Buy,1,100,{i}\n", 1797724800 + i));
    }
    std::fs::write(&train, history)?;
    let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
    gzip.write_all(header.as_bytes())?;
    for (i, side, size, price) in [
        (0, "Buy", "1", "100"),
        (5, "Buy", "2", "101"),
        (30, "Sell", "1", "101"),
        (36, "Sell", "0.1", "102"),
        (86394, "Buy", "2", "103"),
    ] {
        writeln!(gzip, "{},BTCUSDT,{side},{size},{price},{i}", 1797811200 + i)?;
    }
    let bytes = gzip.finish()?;
    std::fs::write(&test, &bytes)?;
    let output = replay_files(&[&train, &test])?;
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(
        report["days"][1]["sha256"],
        hex::encode(Sha256::digest(&bytes))
    );
    for method in ["single", "net"] {
        let row = &report["pilots"][0][method];
        assert_eq!(row["threshold"], "100");
        assert_eq!(row["episodes"], 2);
        assert_eq!(row["with_flow"], 1);
        assert_eq!(row["against_flow"], 1);
    }
    std::fs::write(&test, &bytes[..bytes.len() - 1])?;
    assert!(!replay_files(&[&train, &test])?.status.success());
    Ok(())
}

#[test]
fn csv_sliding_counts_repeated_windows_but_does_not_invent_arrival_times()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let train = dir.path().join("BTCUSDT2026-12-20.csv");
    let test = dir.path().join("BTCUSDT2026-12-21.csv");
    let header = "timestamp,symbol,side,size,price,trdMatchID\n";
    let mut history = header.to_string();
    for i in 0..120 {
        history.push_str(&format!("{}.500,BTCUSDT,Buy,1,100,{i}\n", 1797724800 + i));
    }
    std::fs::write(&train, history)?;
    std::fs::write(
        &test,
        format!("{header}1797811260.500,BTCUSDT,Buy,1,200,a\n"),
    )?;
    let output = replay_files(&[&train, &test])?;
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout)?;
    let c = &report["window_comparisons"][0];
    assert_eq!(c["fixed"]["single"]["raw_windows"], 1);
    assert_eq!(c["sliding"]["single"]["raw_windows"], 10);
    assert_eq!(c["sliding"]["single"]["episodes"], 1);
    assert_eq!(c["sliding"]["single"]["repeated_windows"], 9);
    assert_eq!(c["sliding"]["single"]["first_window_end_ms"], 60_600);
    assert_eq!(c["fixed"]["single"]["first_window_end_ms"], 61_000);
    assert!(c["late_trades"].is_null());
    Ok(())
}

#[test]
fn cross_segment_continuity_is_checked_before_decode_and_dedup()
-> Result<(), Box<dyn std::error::Error>> {
    use time::OffsetDateTime;
    let dir = tempfile::tempdir()?;
    let first = dir.path().join("first");
    let last = dir.path().join("last");
    std::fs::create_dir(&first)?;
    std::fs::create_dir(&last)?;
    let first = common::archive_range(
        &first,
        Venue::Bybit,
        "rotation",
        &[packet(&[trade(1, "100.01")])],
        OffsetDateTime::UNIX_EPOCH,
        1,
    )?;
    for (next_sequence, expected_gap) in [(2, false), (3, true), (1, true)] {
        let last = common::archive_range(
            &last,
            Venue::Bybit,
            "shutdown",
            &[packet(&[trade(2, "100.01")])],
            OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1),
            next_sequence,
        )?;
        let report = replay(ReplayInput {
            segments: vec![first.clone(), last.clone()],
        })?;
        assert_eq!(
            report
                .entries
                .iter()
                .any(|entry| matches!(entry, ReplayEntry::Gap { .. })),
            expected_gap
        );
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
            .env_clear()
            .arg("replay")
            .arg(&first)
            .arg(&last)
            .output()?;
        assert!(output.status.success());
        let serialized: Value = serde_json::from_slice(&output.stdout)?;
        assert_eq!(
            serialized["entries"]
                .as_array()
                .ok_or("entries")?
                .iter()
                .any(|entry| entry["kind"] == "gap"),
            expected_gap
        );
    }
    Ok(())
}

#[test]
fn ack_only_segment_and_interleaved_venue_do_not_break_sequence()
-> Result<(), Box<dyn std::error::Error>> {
    use time::OffsetDateTime;
    let dir = tempfile::tempdir()?;
    let first = dir.path().join("first");
    let middle = dir.path().join("middle");
    let last = dir.path().join("last");
    std::fs::create_dir(&first)?;
    std::fs::create_dir(&middle)?;
    std::fs::create_dir(&last)?;
    let first = common::archive_range(
        &first,
        Venue::Bybit,
        "rotation",
        &[json!({"op":"subscribe","req_id":"1","success":true})],
        OffsetDateTime::UNIX_EPOCH,
        1,
    )?;
    let other = common::archive_range(
        &middle,
        Venue::Binance,
        "shutdown",
        &[json!({"id":1,"result":null})],
        OffsetDateTime::UNIX_EPOCH,
        1,
    )?;
    let last = common::archive_range(
        &last,
        Venue::Bybit,
        "shutdown",
        &[packet(&[trade(2, "100.01")])],
        OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1),
        2,
    )?;
    let report = replay(ReplayInput {
        segments: vec![first, other, last],
    })?;
    assert!(matches!(
        report.entries.as_slice(),
        [ReplayEntry::Event { .. }]
    ));
    Ok(())
}

fn covered_csv(
    path: &Path,
    manifest: &Value,
    archives: &[&Path],
) -> std::io::Result<std::process::Output> {
    let bytes = manifest.to_string();
    std::fs::write(path, &bytes)?;
    let pin = hex::encode(Sha256::digest(bytes.as_bytes()));
    let mut args = vec![Path::new("--csv-coverage"), path, Path::new(&pin)];
    args.extend_from_slice(archives);
    replay_files(&args)
}

#[test]
fn csv_coverage_distinguishes_unknown_seconds_from_empty_windows()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let train = dir.path().join("BTCUSDT2026-12-20.csv");
    let test = dir.path().join("BTCUSDT2026-12-21.csv");
    let path = dir.path().join("coverage.json");
    let header = "timestamp,symbol,side,size,price,trdMatchID\n";
    let mut rows = header.to_string();
    for i in 0..120 {
        rows.push_str(&format!("{}.500,BTCUSDT,Buy,1,100,{i}\n", 1797724800 + i));
    }
    std::fs::write(&train, &rows)?;
    let next =
        format!("{header}1797811260.500,BTCUSDT,Buy,1,500,a\n1797811261.500,BTCUSDT,Buy,1,200,b\n");
    std::fs::write(&test, &next)?;
    let plain: Value = serde_json::from_slice(&replay_files(&[&train])?.stdout)?;
    assert_eq!(plain["days"][0]["unknown_seconds"], 86400);
    assert_eq!(plain["coverage_proven"], false);
    assert!(plain["days"][0]["fixed_baseline"]["single"].is_null());
    let mut manifest = json!({"version":1,"days":[
        {"symbol":"BTCUSDT","date":"2026-12-20","sha256":hex::encode(Sha256::digest(&rows)),"covered_seconds":[[0,85536]]},
        {"symbol":"BTCUSDT","date":"2026-12-21","sha256":hex::encode(Sha256::digest(&next)),"covered_seconds":[[0,60],[61,86400]]}
    ]});
    let output = covered_csv(&path, &manifest, &[&train, &test])?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout)?;
    let day = &report["days"][0];
    assert_eq!(day["unknown_seconds"], 864);
    assert_eq!(day["fixed_baseline"]["single"], "100");
    assert_eq!(day["sliding_baseline"]["covered_windows"], 855351);
    assert!(day["sliding_baseline"]["single"].is_null()); // 855351 / 863991 < 99%
    assert_eq!(report["coverage_proven"], false);
    assert_eq!(report["live_profile_ready"], false);
    assert_eq!(report["pilots"][0]["single"]["episodes"], 1);
    assert_eq!(
        report["window_comparisons"][0]["fixed"]["single"]["first_window_end_ms"],
        62000
    );
    manifest["days"][0]["covered_seconds"] = json!([[0, 85535]]);
    let below: Value =
        serde_json::from_slice(&covered_csv(&path, &manifest, &[&train, &test])?.stdout)?;
    assert!(below["days"][0]["fixed_baseline"]["net"].is_null());
    assert_eq!(below["pilots"], json!([]));
    manifest["days"][0]["covered_seconds"] = json!([[0, 86400]]);
    let full: Value =
        serde_json::from_slice(&covered_csv(&path, &manifest, &[&train, &test])?.stdout)?;
    let sliding = &full["window_comparisons"][0]["sliding"]["single"];
    assert_eq!(sliding["first_window_end_ms"], 62000);
    assert_eq!(sliding["raw_windows"], 6);
    assert_eq!(
        full["days"][1]["sliding_baseline"]["covered_windows"],
        863972
    );
    assert!(full["days"][1]["fixed_baseline"]["single"].is_null());
    Ok(())
}

#[test]
fn csv_coverage_binds_manifest_and_compressed_bytes() -> Result<(), Box<dyn std::error::Error>> {
    use flate2::{Compression, write::GzEncoder};
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("BTCUSDT2026-12-20.csv.gz");
    let path = dir.path().join("coverage.json");
    let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
    gzip.write_all(CSV.as_bytes())?;
    let bytes = gzip.finish()?;
    std::fs::write(&file, &bytes)?;
    let mut manifest = json!({"version":1,"days":[{"symbol":"BTCUSDT","date":"2026-12-20",
        "sha256":hex::encode(Sha256::digest(&bytes)), "covered_seconds":[[0,86400]]}]});
    let output = covered_csv(&path, &manifest, &[&file])?;
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["coverage_proven"], true);
    assert_eq!(report["days"][0]["unknown_seconds"], 0);
    assert!(
        !replay_files(&[
            Path::new("--csv-coverage"),
            &path,
            Path::new(&"0".repeat(64)),
            &file
        ])?
        .status
        .success()
    );
    for invalid in [
        json!([[0, 10], [9, 86400]]),
        json!([[1, 1]]),
        json!([[0, 86401]]),
    ] {
        let mut bad = manifest.clone();
        bad["days"][0]["covered_seconds"] = invalid;
        assert!(!covered_csv(&path, &bad, &[&file])?.status.success());
    }
    for (field, value) in [("symbol", "ETHUSDT"), ("date", "2026-12-21")] {
        let mut bad = manifest.clone();
        bad["days"][0][field] = value.into();
        assert!(!covered_csv(&path, &bad, &[&file])?.status.success());
    }
    manifest["days"][0]["sha256"] = hex::encode(Sha256::digest(CSV.as_bytes())).into();
    assert!(!covered_csv(&path, &manifest, &[&file])?.status.success());
    Ok(())
}

#[test]
fn csv_sliding_threshold_survives_zero_fixed_threshold() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let train = dir.path().join("BTCUSDT2026-12-20.csv");
    let test = dir.path().join("BTCUSDT2026-12-21.csv");
    let path = dir.path().join("coverage.json");
    let header = "timestamp,symbol,side,size,price,trdMatchID\n";
    let mut rows = header.to_string();
    // 50 непустых секунд, но 50 × 19 непустых скользящих окон.
    for i in 1..=50 {
        let ts = 1797724800 + i * 3;
        for offset in [0, 9] {
            rows.push_str(&format!("{ts}.{offset},BTCUSDT,Buy,1,100,{i}-{offset}\n"));
        }
    }
    std::fs::write(&train, &rows)?;
    let next = format!("{header}1797811260.500,BTCUSDT,Buy,1,200,a\n");
    std::fs::write(&test, &next)?;
    let manifest = json!({"version":1,"days":[
        {"symbol":"BTCUSDT","date":"2026-12-20","sha256":hex::encode(Sha256::digest(&rows)),"covered_seconds":[[0,86400]]},
        {"symbol":"BTCUSDT","date":"2026-12-21","sha256":hex::encode(Sha256::digest(&next)),"covered_seconds":[[0,86400]]}
    ]});
    let report: Value =
        serde_json::from_slice(&covered_csv(&path, &manifest, &[&train, &test])?.stdout)?;
    assert_eq!(report["pilots"], json!([]));
    assert!(report["days"][0]["fixed_baseline"]["single"].is_null());
    assert_eq!(report["days"][0]["sliding_baseline"]["single"], "100");
    assert_eq!(
        report["window_comparisons"][0]["sliding"]["single"]["episodes"],
        1
    );
    Ok(())
}

#[test]
fn oversized_manifest_becomes_gap() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = segment(dir.path(), &[packet(&[trade(1, "100.01")])])?;
    std::fs::OpenOptions::new()
        .append(true)
        .open(path.with_extension("json"))?
        .write_all(&[b' '; 65536])?;
    let report = replay(ReplayInput {
        segments: vec![path],
    })?;
    assert!(matches!(
        report.entries.as_slice(),
        [ReplayEntry::Gap { .. }]
    ));
    Ok(())
}

#[test]
fn ndjson_streams_entries_and_finishes_with_dedup_counts() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let path = segment(
        dir.path(),
        &[
            packet(&[trade(1, "100.01"), trade(1, "100.01")]),
            packet(&[trade(1, "100.02"), trade(2, "100.03")]),
        ],
    )?;
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .args(["replay", "--ndjson"])
        .arg(path)
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows = std::str::from_utf8(&output.stdout)?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<Vec<Value>, _>>()?;
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["kind"], "event");
    assert_eq!(rows[1]["kind"], "gap");
    assert_eq!(rows[2]["kind"], "event");
    assert_eq!(
        rows[3],
        json!({"kind":"summary","duplicate_trades":1,"conflicting_trades":1,"dedup_limit_per_stream":16384})
    );
    Ok(())
}

#[test]
fn ndjson_history_evicts_only_the_busy_stream() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let live = dir.path().join("live");
    std::fs::create_dir(&live)?;
    let mut eth = packet(&[trade(0, "20")]);
    eth["topic"] = json!("publicTrade.ETHUSDT");
    eth["data"][0]["s"] = json!("ETHUSDT");
    let mut packets = vec![eth.clone(), packet(&[trade(0, "100")])];
    let trades: Vec<_> = (1..=16_384).map(|id| trade(id, "100")).collect();
    packets.extend(trades.chunks(512).map(packet));
    packets.extend([eth, packet(&[trade(0, "100")])]);
    segment(&live, &packets)?;
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .env_clear()
        .env("BYBIT_HISTORY_ROOT", dir.path())
        .args([
            "replay",
            "--ndjson",
            "--history",
            "live/bybit.zst",
            "live/bybit.zst",
        ])
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut lines = std::str::from_utf8(&output.stdout)?.lines();
    let summary: Value = serde_json::from_str(lines.next_back().ok_or("нет итогов")?)?;
    assert_eq!(summary["duplicate_trades"], 1);
    assert_eq!(summary["conflicting_trades"], 0);
    let last: Value = serde_json::from_str(lines.next_back().ok_or("нет событий")?)?;
    assert_eq!(last["event"]["symbol"], "BTCUSDT");
    assert_eq!(lines.count(), 16_386);
    Ok(())
}
