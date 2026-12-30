mod common;
use common::archive;
use serde_json::{Value, json};
use std::path::Path;
use whales::{ReconcileInput, ReconcileStatus, Venue, reconcile_trades};

fn ws(id: &str, t: i64, seq: u64, price: &str) -> Value {
    json!({"topic":"publicTrade.BTCUSDT","ts":t+1,"data":[{"i":id,"T":t,"s":"BTCUSDT","S":"Buy","p":price,"v":"0.02","seq":seq,"BT":false}]})
}
fn rest(id: &str, t: i64, seq: u64, price: &str) -> Value {
    json!({"execId":id,"symbol":"BTCUSDT","price":price,"size":"0.02","side":"Buy","time":t.to_string(),"isBlockTrade":false,"seq":seq.to_string()})
}
fn input(dir: &Path, rows: Vec<Value>) -> Result<ReconcileInput, Box<dyn std::error::Error>> {
    let before = dir.join("before");
    let after = dir.join("after");
    std::fs::create_dir(&before)?;
    std::fs::create_dir(&after)?;
    let first = archive(
        &before,
        Venue::Bybit,
        "disconnect",
        &[ws("a", 1000, 7, "100.01")],
    )?;
    let last = archive(
        &after,
        Venue::Bybit,
        "shutdown",
        &[ws("c", 1002, 8, "100.03")],
    )?;
    let recent_json = dir.join("recent.json");
    std::fs::write(
        &recent_json,
        serde_json::to_vec(
            &json!({"retCode":0,"retMsg":"OK","result":{"category":"linear","list":rows},"time":2000}),
        )?,
    )?;
    Ok(ReconcileInput {
        symbol: "BTCUSDT".into(),
        before_id: "a".into(),
        after_id: "c".into(),
        recent_json,
        segments: vec![first, last],
    })
}

#[test]
fn matching_boundaries_return_only_bounded_missing_trades_without_claiming_completeness()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let input = input(
        dir.path(),
        vec![
            rest("outside", 1004, 9, "100.04"),
            rest("c", 1002, 8, "100.03"),
            rest("b", 1001, 8, "100.020000000001"),
            rest("a", 1000, 7, "100.01"),
        ],
    )?;
    let report = reconcile_trades(input)?;
    assert_eq!(report.status, ReconcileStatus::AnchorsMatched);
    assert!(report.ws_gap_observed);
    assert!(!report.completeness_proven);
    assert_eq!(report.source, "bybit_recent_rest");
    assert_eq!(report.candidates.len(), 1);
    assert_eq!(report.candidates[0].trade.id, "b");
    assert_eq!(
        report.candidates[0].trade.price.to_string(),
        "100.020000000001"
    );
    assert_eq!(report.candidates[0].exchange_sequence, 8);
    assert_eq!(report.response_sha256.len(), 64);
    Ok(())
}

#[test]
fn missing_boundary_and_conflicting_trade_fail_closed() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let report = reconcile_trades(input(
        dir.path(),
        vec![rest("b", 1001, 8, "100.02"), rest("c", 1002, 8, "100.03")],
    )?)?;
    assert_eq!(report.status, ReconcileStatus::MissingBoundary);
    assert!(report.candidates.is_empty() && !report.completeness_proven);
    let dir = tempfile::tempdir()?;
    let report = reconcile_trades(input(
        dir.path(),
        vec![
            rest("a", 1000, 7, "999"),
            rest("b", 1001, 8, "100.02"),
            rest("c", 1002, 8, "100.03"),
        ],
    )?)?;
    assert_eq!(report.status, ReconcileStatus::ConflictingTrade);
    assert!(report.candidates.is_empty() && !report.completeness_proven);
    Ok(())
}

#[test]
fn shared_time_and_seq_at_boundary_does_not_prove_order() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let report = reconcile_trades(input(
        dir.path(),
        vec![
            rest("a", 1000, 7, "100.01"),
            rest("b", 1000, 7, "100.02"),
            rest("c", 1002, 8, "100.03"),
        ],
    )?)?;
    assert_eq!(report.status, ReconcileStatus::AmbiguousOrder);
    assert!(report.candidates.is_empty());
    Ok(())
}

#[tokio::test]
async fn requests_public_rest_window_without_credentials() -> Result<(), Box<dyn std::error::Error>>
{
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", server.local_addr()?);
    let response = serde_json::to_string(
        &json!({"retCode":0,"result":{"category":"linear","list":[rest("a",1000,7,"100.01")]},"time":2000}),
    )?;
    let expected = response.as_bytes().to_vec();
    let task = tokio::spawn(async move {
        let (mut socket, _) = server.accept().await?;
        let mut request = Vec::new();
        let mut buffer = [0; 1024];
        while !request.ends_with(b"\r\n\r\n") {
            let count = socket.read(&mut buffer).await?;
            if count == 0 || request.len() > 8192 {
                return Err(std::io::Error::other("неполный запрос"));
            }
            request.extend_from_slice(&buffer[..count]);
        }
        let request = String::from_utf8_lossy(&request).to_lowercase();
        assert!(
            request
                .contains("get /v5/market/recent-trade?category=linear&symbol=btcusdt&limit=1000")
        );
        assert!(!request.contains("authorization:"));
        assert!(!request.contains("api-key"));
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",response.len(),response).as_bytes()).await?;
        Ok::<_, std::io::Error>(())
    });
    let raw = whales::fetch_recent_trades(&endpoint, "BTCUSDT").await?;
    task.await??;
    assert_eq!(raw, expected);
    Ok(())
}

#[test]
fn cli_reports_evidence_and_never_treats_rest_rows_as_live_signals()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let input = input(
        dir.path(),
        vec![
            rest("a", 1000, 7, "100.01"),
            rest("b", 1001, 8, "100.02"),
            rest("c", 1002, 8, "100.03"),
        ],
    )?;
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .env_clear()
        .args(["reconcile-trades", "BTCUSDT", "a", "c"])
        .arg(input.recent_json)
        .args(input.segments)
        .output()?;
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["status"], "anchors_matched");
    assert_eq!(report["completeness_proven"], false);
    assert_eq!(report["candidates"][0]["trade"]["id"], "b");
    Ok(())
}

#[test]
fn rejects_rest_window_that_omits_known_ws_trade_or_repeats_id()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let request = input(
        dir.path(),
        vec![rest("a", 1000, 7, "100.01"), rest("c", 1002, 8, "100.03")],
    )?;
    archive(
        &dir.path().join("before"),
        Venue::Bybit,
        "disconnect",
        &[ws("a", 1000, 7, "100.01"), ws("b", 1001, 8, "100.02")],
    )?;
    let report = reconcile_trades(request)?;
    assert_eq!(report.status, ReconcileStatus::InconsistentWindow);
    assert!(report.candidates.is_empty());
    let dir = tempfile::tempdir()?;
    let report = reconcile_trades(input(
        dir.path(),
        vec![
            rest("a", 1000, 7, "100.01"),
            rest("b", 1001, 8, "100.02"),
            rest("b", 1001, 8, "100.02"),
            rest("c", 1002, 8, "100.03"),
        ],
    )?)?;
    assert_eq!(report.status, ReconcileStatus::ConflictingTrade);
    assert!(report.candidates.is_empty());
    Ok(())
}

#[test]
fn rest_error_does_not_become_empty_success() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let request = input(dir.path(), vec![])?;
    std::fs::write(
        &request.recent_json,
        serde_json::to_vec(
            &json!({"retCode":10006,"retMsg":"rate limit","time":2000,"result":{"category":"linear","list":[]}}),
        )?,
    )?;
    assert!(reconcile_trades(request).is_err());
    Ok(())
}

#[test]
fn missing_segment_is_explicit_ws_gap_between_matched_boundaries()
-> Result<(), Box<dyn std::error::Error>> {
    use time::OffsetDateTime;
    let dir = tempfile::tempdir()?;
    let mut request = input(
        dir.path(),
        vec![rest("a", 1000, 7, "100.01"), rest("c", 1002, 8, "100.03")],
    )?;
    let before = dir.path().join("before");
    let after = dir.path().join("after");
    let first = common::archive_range(
        &before,
        Venue::Bybit,
        "rotation",
        &[ws("a", 1000, 7, "100.01")],
        OffsetDateTime::UNIX_EPOCH,
        1,
    )?;
    for (next_sequence, expected_gap) in [(2, false), (3, true)] {
        let last = common::archive_range(
            &after,
            Venue::Bybit,
            "shutdown",
            &[ws("c", 1002, 8, "100.03")],
            OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1),
            next_sequence,
        )?;
        request.segments = vec![first.clone(), last];
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
            .env_clear()
            .args(["reconcile-trades", "BTCUSDT", "a", "c"])
            .arg(&request.recent_json)
            .args(&request.segments)
            .output()?;
        assert!(output.status.success());
        let report: Value = serde_json::from_slice(&output.stdout)?;
        assert_eq!(report["status"], "anchors_matched");
        assert_eq!(report["ws_gap_observed"], expected_gap);
        assert_eq!(report["completeness_proven"], false);
    }
    Ok(())
}
