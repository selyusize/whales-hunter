mod common;
use common::archive;
use serde_json::{Value, json};
use whales::{ReplayInput, Venue, replay};
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn fixture(venue: Venue) -> Value {
    serde_json::from_str(match venue {
        Venue::Bybit => include_str!("fixtures/bybit-trade.json"),
        Venue::Coinbase => include_str!("fixtures/coinbase-match.json"),
        Venue::Binance => include_str!("fixtures/binance-aggregate.json"),
        Venue::Hyperliquid => include_str!("fixtures/hyperliquid-trades.json"),
    })
    .unwrap()
}

fn run(streams: &[(Venue, &str, Vec<Value>)]) -> Result<Value> {
    let dir = tempfile::tempdir()?;
    let segments = streams
        .iter()
        .map(|(venue, end, rows)| archive(dir.path(), *venue, end, rows))
        .collect::<Result<Vec<_>>>()?;
    let input = || ReplayInput {
        segments: segments.clone(),
    };
    let report = replay(input())?;
    assert_eq!(report, replay(input())?);
    for entry in &report.entries {
        if let whales::ReplayEntry::Event { event } = entry {
            let copy: whales::MarketEvent = serde_json::from_slice(&serde_json::to_vec(event)?)?;
            assert_eq!(event.as_ref(), &copy);
        }
    }
    Ok(serde_json::to_value(report)?)
}

#[test]
fn coinbase_maker_sell_is_taker_buy() -> Result {
    let first = fixture(Venue::Coinbase);
    let mut second = first.clone();
    second["side"] = json!("buy");
    second["trade_id"] = json!(43);
    let report = run(&[(Venue::Coinbase, "shutdown", vec![first, second])])?;
    let event = &report["entries"][0]["event"];
    assert_eq!(event["data"]["side"], "buy");
    assert_eq!(event["data"]["qty"], "0.02");
    assert_eq!(event["data"]["taker_order_id"], "order-a");
    assert_eq!(event["data"]["maker_order_id"], "maker-1");
    assert_eq!(event["data"]["id"], "42");
    assert_eq!(event["exchange_sequence"], 987);
    assert_eq!(event["exchange_at"], "2026-12-20T00:00:00.123456Z");
    assert_eq!(report["entries"][1]["event"]["data"]["side"], "sell");
    Ok(())
}

#[test]
fn last_match_is_not_new() -> Result {
    let mut last = fixture(Venue::Coinbase);
    last["type"] = json!("last_match");
    let report = run(&[(
        Venue::Coinbase,
        "shutdown",
        vec![
            serde_json::from_str(include_str!("fixtures/coinbase-ack.json"))?,
            last,
            fixture(Venue::Coinbase),
        ],
    )])?;
    assert_eq!(report["entries"].as_array().unwrap().len(), 1);
    assert_eq!(report["entries"][0]["event"]["frame_sequence"], 3);
    assert_eq!(report["duplicate_trades"], 0);
    Ok(())
}

#[test]
fn binance_aggregate_counted_once() -> Result {
    let first = fixture(Venue::Binance);
    let mut second = first.clone();
    second["m"] = json!(false);
    second["a"] = json!(43);
    let report = run(&[(
        Venue::Binance,
        "shutdown",
        vec![json!({"id":1,"result":null}), first.clone(), first, second],
    )])?;
    assert_eq!(report["duplicate_trades"], 1);
    let event = &report["entries"][0]["event"];
    assert_eq!(event["exchange_time_ms"], 1797724800127i64);
    let trade = &event["data"];
    assert_eq!(trade["executed_at_ms"], 1797724800123i64);
    assert_eq!(trade["side"], "sell");
    assert_eq!(trade["qty"], "0.02");
    assert_eq!(trade["aggregation"], "aggregate");
    assert_eq!(trade["first_trade_id"], 220);
    assert_eq!(trade["last_trade_id"], 223);
    assert_eq!(report["entries"][1]["event"]["data"]["side"], "buy");
    Ok(())
}

#[test]
fn hyperliquid_two_users_one_trade() -> Result {
    let first = fixture(Venue::Hyperliquid);
    let mut second = first.clone();
    second["data"][0]["time"] = json!(1797724800124i64);
    second["data"][0]["side"] = json!("A");
    let report = run(&[(
        Venue::Hyperliquid,
        "shutdown",
        vec![
            serde_json::from_str(include_str!("fixtures/hyperliquid-ack.json"))?,
            first.clone(),
            first,
            second,
        ],
    )])?;
    assert_eq!(report["entries"].as_array().unwrap().len(), 2);
    assert_eq!(report["duplicate_trades"], 1);
    let trade = &report["entries"][0]["event"]["data"];
    assert_eq!(trade["qty"], "0.02");
    assert_eq!(trade["side"], "buy");
    assert_eq!(trade["id"], "42");
    assert_eq!(trade["users"], json!(["buyer-ref", "seller-ref"]));
    assert_eq!(trade["hash"], "tx-1");
    assert_eq!(report["entries"][1]["event"]["data"]["side"], "sell");
    Ok(())
}

#[test]
fn usd_is_not_usdt() -> Result {
    let report = run(&[
        (
            Venue::Coinbase,
            "disconnect",
            vec![fixture(Venue::Coinbase)],
        ),
        (Venue::Bybit, "shutdown", vec![fixture(Venue::Bybit)]),
        (Venue::Binance, "shutdown", vec![fixture(Venue::Binance)]),
    ])?;
    let entries = &report["entries"];
    assert_eq!(entries[0]["event"]["quote"], "USD");
    assert_eq!(entries[0]["event"]["market"], "spot");
    assert_eq!(entries[1]["kind"], "gap");
    assert_eq!(entries[2]["event"]["venue"], "bybit");
    assert_eq!(entries[2]["event"]["quote"], "USDT");
    assert_eq!(entries[3]["event"]["venue"], "binance");
    assert_eq!(report["conflicting_trades"], 0);
    Ok(())
}

#[test]
fn coinbase_book_heartbeat_and_corrupt_frames() -> Result {
    let report = run(&[(
        Venue::Coinbase,
        "shutdown",
        vec![
            json!({"type":"snapshot","product_id":"BTC-USD","bids":[["49999","0.1"]],"asks":[["50000","1"]]}),
            json!({"type":"l2update","product_id":"BTC-USD","changes":[["sell","50000","0"],["buy","49999","0.2"]],"time":"2026-12-20T00:00:00.123456Z"}),
            json!({"type":"heartbeat","product_id":"BTC-USD","sequence":990,"last_trade_id":43,"time":"2026-12-20T00:00:01Z"}),
            json!({"type":"error","message":"denied"}),
            json!({"type":"match","product_id":"ETH-USD"}),
        ],
    )])?;
    let entries = &report["entries"];
    assert_eq!(entries[0]["event"]["data"]["update_kind"], "snapshot");
    assert!(entries[0]["event"]["data"]["update_id"].is_null());
    assert_eq!(entries[1]["event"]["data"]["asks"][0]["qty"], "0");
    assert_eq!(entries[1]["event"]["data"]["bids"][0]["qty"], "0.2");
    assert_eq!(entries[2]["event"]["data"]["last_trade_id"], 43);
    assert_eq!(entries[3]["kind"], "gap");
    assert_eq!(entries[4]["kind"], "gap");
    Ok(())
}

#[test]
fn malformed_frames_conflicts_and_multi_row_packets() -> Result {
    let mut broken = fixture(Venue::Binance);
    broken.as_object_mut().unwrap().remove("q");
    let mut first = fixture(Venue::Hyperliquid);
    let mut row = first["data"][0].clone();
    row["coin"] = json!("ETH");
    first["data"].as_array_mut().unwrap().push(row);
    let mut changed = fixture(Venue::Hyperliquid);
    changed["data"][0]["users"][1] = json!("other");
    let report = run(&[
        (Venue::Binance, "shutdown", vec![broken]),
        (Venue::Hyperliquid, "shutdown", vec![first, changed]),
    ])?;
    assert_eq!(report["entries"][0]["kind"], "gap");
    assert_eq!(report["entries"][2]["event"]["event_index"], 1);
    assert_eq!(report["entries"][2]["event"]["base"], "ETH");
    assert_eq!(report["entries"][3]["kind"], "gap");
    assert_eq!(report["conflicting_trades"], 1);
    Ok(())
}

#[test]
fn grouping_scores_hidden_labels_and_exact_notional() -> Result {
    let rows = |labels: [&str; 6]| {
        let mut rows = Vec::new();
        for (i, (micros, label)) in [0, 500, 700, 4000, 8000, 8500]
            .into_iter()
            .zip(labels)
            .enumerate()
        {
            let mut row = fixture(Venue::Coinbase);
            row["time"] = json!(format!("2026-12-20T00:00:00.{micros:06}Z"));
            row["trade_id"] = json!(i + 1);
            row["taker_order_id"] = json!(label);
            if i >= 4 {
                row["size"] = json!("0.04");
            }
            rows.push(row);
        }
        rows
    };
    // Эталон AB, CD, EF. По времени и цене восстановятся ABC, D, EF.
    let report = run(&[(
        Venue::Coinbase,
        "shutdown",
        rows(["x", "x", "y", "y", "z", "z"]),
    )])?;
    let score = &report["coinbase_grouping"];
    assert_eq!(score["correct_pairs"], 2);
    assert_eq!(score["merged_pairs"], 2);
    assert_eq!(score["split_pairs"], 1);
    assert_eq!(score["precision"], "0.50");
    assert_eq!(score["recall"], "0.67");
    assert_eq!(score["exact_notional_share"], "0.50");
    let changed = run(&[(
        Venue::Coinbase,
        "shutdown",
        rows(["a", "b", "c", "d", "e", "f"]),
    )])?;
    assert_eq!(changed["coinbase_grouping"]["merged_pairs"], 4);
    assert_eq!(changed["coinbase_grouping"]["recall"], Value::Null);
    Ok(())
}

#[test]
fn common_coverage_excludes_unknown_from_net() -> Result {
    let mut hl = fixture(Venue::Hyperliquid);
    hl["data"][0]["side"] = json!("?");
    let mut next = fixture(Venue::Hyperliquid);
    next["data"][0]["tid"] = json!(44);
    let mut last = fixture(Venue::Hyperliquid);
    last["data"][0]["tid"] = json!(45);
    last["data"][0]["side"] = json!("A");
    let mut outside = fixture(Venue::Hyperliquid);
    outside["data"][0]["tid"] = json!(46);
    let mut bybit = fixture(Venue::Bybit);
    bybit["data"][0]["i"] = json!("43");
    let mut binance = fixture(Venue::Binance);
    binance["a"] = json!(43);
    binance["q"] = json!("0.01");
    binance["f"] = json!(224);
    binance["l"] = json!(225);
    let report = run(&[
        (
            Venue::Coinbase,
            "shutdown",
            vec![
                fixture(Venue::Coinbase),
                fixture(Venue::Coinbase),
                json!({"type":"heartbeat","product_id":"BTC-USD","sequence":990,"last_trade_id":42,"time":"2026-12-20T00:00:01Z"}),
            ],
        ),
        (
            Venue::Binance,
            "shutdown",
            vec![fixture(Venue::Binance), fixture(Venue::Binance), binance],
        ),
        (
            Venue::Bybit,
            "shutdown",
            vec![fixture(Venue::Bybit), fixture(Venue::Bybit), bybit],
        ),
        (
            Venue::Hyperliquid,
            "shutdown",
            vec![hl, next, last, outside],
        ),
    ])?;
    let coverage = &report["coverage"];
    assert_eq!(coverage["seconds"], 3);
    let rows = coverage["streams"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    let row = rows.iter().find(|r| r["venue"] == "hyperliquid").unwrap();
    assert_eq!(row["undirected"], 1);
    assert_eq!(row["active_seconds"], 3);
    assert_eq!(
        row["net_qty"]
            .as_str()
            .unwrap()
            .parse::<rust_decimal::Decimal>()?,
        rust_decimal::Decimal::ZERO
    );
    let row = rows.iter().find(|r| r["venue"] == "binance").unwrap();
    assert_eq!(row["net_qty"], "-0.03");
    assert_eq!(row["trades"], 2);
    Ok(())
}

#[test]
fn same_second_does_not_prove_overlapping_observation() -> Result {
    let dir = tempfile::tempdir()?;
    let mut segments = Vec::new();
    for (i, venue) in [
        Venue::Bybit,
        Venue::Binance,
        Venue::Coinbase,
        Venue::Hyperliquid,
    ]
    .into_iter()
    .enumerate()
    {
        segments.push(common::archive_at(
            dir.path(),
            venue,
            "shutdown",
            &[fixture(venue)],
            time::OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(i as i64),
        )?);
    }
    let report = serde_json::to_value(replay(ReplayInput { segments })?)?;
    assert!(report.get("coverage").is_none());
    Ok(())
}

#[test]
fn group_boundary_respects_price_side_and_breaks() -> Result {
    let mut rows = Vec::new();
    for (i, (side, price)) in [
        ("sell", "50000"),
        ("sell", "50005"),
        ("sell", "50011"),
        ("buy", "50011"),
        ("buy", "50011"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut row = fixture(Venue::Coinbase);
        row["trade_id"] = json!(i + 1);
        row["price"] = json!(price);
        row["side"] = json!(side);
        if i == 4 {
            rows.push(json!({"type":"error"}));
        }
        rows.push(row);
    }
    let report = run(&[(Venue::Coinbase, "shutdown", rows)])?;
    assert_eq!(report["coinbase_grouping"]["correct_pairs"], 1);
    assert_eq!(report["coinbase_grouping"]["split_pairs"], 9);
    Ok(())
}

#[test]
fn direct_provider_is_explicit_and_separate_from_trade_id() -> Result {
    for venue in [
        Venue::Bybit,
        Venue::Binance,
        Venue::Coinbase,
        Venue::Hyperliquid,
    ] {
        let report = run(&[(venue, "shutdown", vec![fixture(venue)])])?;
        let event = &report["entries"][0]["event"];
        assert_eq!(event["provider_id"], venue.to_string());
        assert_eq!(event["venue"], venue.to_string());
        assert_eq!(event["data"]["id"], "42");
    }
    Ok(())
}

#[test]
fn binance_disconnect_does_not_split_coinbase_group() -> Result {
    let first = fixture(Venue::Coinbase);
    let mut second = first.clone();
    second["trade_id"] = json!(43);
    let a = tempfile::tempdir()?;
    let b = tempfile::tempdir()?;
    let report = replay(ReplayInput {
        segments: vec![
            archive(a.path(), Venue::Coinbase, "rotation", &[first])?,
            archive(
                a.path(),
                Venue::Binance,
                "disconnect",
                &[fixture(Venue::Binance)],
            )?,
            common::archive_range(
                b.path(),
                Venue::Coinbase,
                "shutdown",
                &[second],
                time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1),
                2,
            )?,
        ],
    })?;
    let json = serde_json::to_value(report)?;
    assert_eq!(json["coinbase_grouping"]["correct_pairs"], 1);
    assert_eq!(json["entries"][2]["venue"], "binance");
    Ok(())
}

#[test]
fn gap_cannot_create_common_coverage() -> Result {
    use time::{Duration, OffsetDateTime};
    let a = tempfile::tempdir()?;
    let b = tempfile::tempdir()?;
    let start = OffsetDateTime::UNIX_EPOCH;
    let mut later = fixture(Venue::Coinbase);
    later["trade_id"] = json!(43);
    let mut segments = vec![
        common::archive_at(
            a.path(),
            Venue::Coinbase,
            "disconnect",
            &[fixture(Venue::Coinbase)],
            start,
        )?,
        common::archive_at(
            b.path(),
            Venue::Coinbase,
            "shutdown",
            &[later],
            start + Duration::seconds(10),
        )?,
    ];
    for venue in [Venue::Binance, Venue::Bybit, Venue::Hyperliquid] {
        segments.push(common::archive_at(
            a.path(),
            venue,
            "shutdown",
            &[fixture(venue)],
            start + Duration::seconds(5),
        )?);
    }
    let report = serde_json::to_value(replay(ReplayInput { segments })?)?;
    assert!(report.get("coverage").is_none());
    Ok(())
}

#[test]
fn coverage_starts_and_ends_on_each_instrument() -> Result {
    let bybit = |symbol: &str, id: usize| {
        let mut row = fixture(Venue::Bybit);
        row["topic"] = json!(format!("publicTrade.{symbol}"));
        row["data"][0]["s"] = json!(symbol);
        row["data"][0]["i"] = json!(id.to_string());
        row
    };
    let mut binance = fixture(Venue::Binance);
    binance["a"] = json!(43);
    let mut hl = fixture(Venue::Hyperliquid);
    hl["data"][0]["tid"] = json!(43);
    for last in ["BTCUSDT", "ETHUSDT"] {
        let report = run(&[
            (
                Venue::Bybit,
                "shutdown",
                vec![bybit("BTCUSDT", 1), bybit("ETHUSDT", 2), bybit(last, 3)],
            ),
            (
                Venue::Binance,
                "shutdown",
                vec![
                    fixture(Venue::Binance),
                    fixture(Venue::Binance),
                    binance.clone(),
                ],
            ),
            (
                Venue::Coinbase,
                "shutdown",
                vec![
                    fixture(Venue::Coinbase),
                    fixture(Venue::Coinbase),
                    json!({"type":"heartbeat","product_id":"BTC-USD","sequence":990,"last_trade_id":42,"time":"2026-12-20T00:00:01Z"}),
                ],
            ),
            (
                Venue::Hyperliquid,
                "shutdown",
                vec![
                    fixture(Venue::Hyperliquid),
                    fixture(Venue::Hyperliquid),
                    hl.clone(),
                ],
            ),
        ])?;
        if last == "ETHUSDT" {
            assert!(report.get("coverage").is_none());
        } else {
            let coverage = &report["coverage"];
            assert_eq!(coverage["seconds"], 1);
            let eth = coverage["streams"]
                .as_array()
                .ok_or("streams")?
                .iter()
                .find(|row| row["symbol"] == "ETHUSDT")
                .ok_or("ETHUSDT")?;
            assert_eq!(eth["trades"], 1);
            assert_eq!(eth["first_received_at"], "1970-01-01T00:00:01Z");
            assert_eq!(eth["last_received_at"], eth["first_received_at"]);
            assert_eq!(eth["provider_id"], "bybit");
            assert_eq!(eth["market"], "linear_perpetual");
        }
    }
    Ok(())
}
