use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::Write,
    path::{Path, PathBuf},
};
use time::OffsetDateTime;
use uuid::Uuid;
use whales::{MarketData, RawFrame, ReplayEntry, ReplayInput, Venue, replay};

fn segment(dir: &Path, payloads: &[Value]) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let path = dir.join("segment.zst");
    let session_id = Uuid::nil();
    let mut raw = Vec::new();
    for (index, payload) in payloads.iter().enumerate() {
        serde_json::to_writer(
            &mut raw,
            &RawFrame {
                venue: Venue::Bybit,
                session_id,
                sequence: index as u64 + 1,
                received_at: OffsetDateTime::UNIX_EPOCH,
                adapter_version: "test".into(),
                payload: payload.to_string(),
            },
        )?;
        raw.write_all(b"\n")?;
    }
    let compressed = zstd::encode_all(raw.as_slice(), 3)?;
    std::fs::write(&path, &compressed)?;
    std::fs::write(
        path.with_extension("json"),
        serde_json::to_vec(&json!({
            "session_id": session_id,
            "first": 1,
            "last": payloads.len(),
            "bytes": raw.len(),
            "sha256": hex::encode(Sha256::digest(&compressed)),
            "end": "shutdown",
        }))?,
    )?;
    Ok(path)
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
    let report = replay(ReplayInput {
        segments: vec![path],
    })?;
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
