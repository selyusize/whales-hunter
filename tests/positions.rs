use rust_decimal::Decimal;
use whales::{
    EvidenceSource, Execution, InstrumentKey, MarketData, MarketEvent, MarketKind, MarketVenue,
    PositionChangeKind, PositionFill, PositionQuality, PositionRun, PositionSnapshot, RankRun,
    Side, Trade, classify, rank_addresses, reconcile_position,
};

fn d(n: i64) -> Decimal {
    Decimal::from(n)
}
fn key() -> InstrumentKey {
    InstrumentKey {
        venue: MarketVenue::Hyperliquid,
        market: MarketKind::Perpetual,
        symbol: "BTC".into(),
    }
}
fn snap(value: i64, at: i64) -> PositionSnapshot {
    PositionSnapshot {
        qty: d(value),
        observed_ms: at,
        available_ms: at,
    }
}
fn fill(id: &str, side: Side, qty: i64, source: EvidenceSource, at: i64) -> PositionFill {
    PositionFill {
        id: id.into(),
        account_ref: "account-a".into(),
        key: key(),
        side,
        qty: d(qty),
        price: d(100),
        executed_ms: at,
        available_ms: at,
        source,
        start_position: None,
    }
}
fn run(
    before: Option<PositionSnapshot>,
    after: Option<PositionSnapshot>,
    fills: Vec<PositionFill>,
) -> PositionRun {
    PositionRun {
        account_ref: "account-a".into(),
        key: key(),
        cutoff_ms: 3000,
        source_complete: true,
        before,
        after,
        fills,
    }
}
#[test]
fn signed_position_transitions() {
    for (before, after, kind, closed, opened) in [
        (0, 4, PositionChangeKind::Opened, 0, 4),
        (4, 7, PositionChangeKind::Increased, 0, 3),
        (7, 2, PositionChangeKind::Reduced, 5, 0),
        (2, 0, PositionChangeKind::Closed, 2, 0),
        (2, -3, PositionChangeKind::Flipped, 2, 3),
        (-3, -7, PositionChangeKind::Increased, 0, 4),
        (-7, -2, PositionChangeKind::Reduced, 5, 0),
        (-2, 4, PositionChangeKind::Flipped, 2, 4),
        (0, 0, PositionChangeKind::Unchanged, 0, 0),
    ] {
        let c = classify(d(before), d(after));
        assert_eq!(c.kind, kind);
        assert_eq!(c.closed_qty, d(closed));
        assert_eq!(c.opened_qty, d(opened));
    }
}
#[test]
fn unknown_initial_state_and_unreconciled_fills() -> Result<(), whales::Error> {
    let unknown = reconcile_position(run(None, Some(snap(3, 2000)), vec![]))?;
    assert_eq!(unknown.quality, PositionQuality::Unknown);
    assert!(unknown.change.is_none());
    let wrong = reconcile_position(run(
        Some(snap(2, 1000)),
        Some(snap(-3, 2000)),
        vec![fill("a", Side::Sell, 4, EvidenceSource::PublicTrade, 1500)],
    ))?;
    assert_eq!(wrong.quality, PositionQuality::Unreconciled);
    assert!(wrong.confirmed.is_none());
    Ok(())
}
#[test]
fn same_execution_in_public_and_user_fills_is_one() -> Result<(), whales::Error> {
    let a = fill("a", Side::Sell, 5, EvidenceSource::PublicTrade, 1500);
    let mut b = a.clone();
    b.source = EvidenceSource::UserFills;
    b.start_position = Some(d(2));
    b.available_ms = 1700;
    let result = reconcile_position(run(Some(snap(2, 1000)), Some(snap(-3, 2000)), vec![a, b]))?;
    let confirmed = result.confirmed.ok_or(whales::Error::Integrity)?;
    assert_eq!(result.quality, PositionQuality::Reconciled);
    assert_eq!(confirmed.kind, PositionChangeKind::Flipped);
    assert_eq!(result.unique_fills, 1);
    assert_eq!(result.duplicates, 1);
    Ok(())
}
#[test]
fn gaps_conflicts_and_future_confirmation_are_not_proof() -> Result<(), whales::Error> {
    let a = fill("a", Side::Sell, 5, EvidenceSource::PublicTrade, 1500);
    let mut conflict = a.clone();
    conflict.qty = d(4);
    conflict.source = EvidenceSource::UserFills;
    let result = reconcile_position(run(
        Some(snap(2, 1000)),
        Some(snap(-3, 2000)),
        vec![a.clone(), conflict],
    ))?;
    assert_eq!(result.quality, PositionQuality::Unreconciled);
    let mut gap = run(Some(snap(2, 1000)), Some(snap(-3, 2000)), vec![a.clone()]);
    gap.source_complete = false;
    assert_eq!(
        reconcile_position(gap)?.quality,
        PositionQuality::SnapshotOnly
    );
    let mut late = a;
    late.available_ms = 3100;
    let result = reconcile_position(run(Some(snap(2, 1000)), Some(snap(-3, 2000)), vec![late]))?;
    assert_eq!(result.quality, PositionQuality::Unreconciled);
    assert_eq!(result.unique_fills, 0);
    Ok(())
}

#[test]
fn rank_uses_only_previous_day_and_no_duplicate_notional() -> Result<(), Box<dyn std::error::Error>>
{
    let day = 86_400_000;
    let event = |id: &str, buyer: &str, seller: &str, at: i64, qty: i64| MarketEvent {
        venue: MarketVenue::Hyperliquid,
        provider_id: MarketVenue::Hyperliquid,
        market: MarketKind::Perpetual,
        symbol: "BTC".into(),
        base: "BTC".into(),
        quote: "USD".into(),
        session_id: uuid::Uuid::nil(),
        frame_sequence: 1,
        event_index: 0,
        adapter_version: "fixture".into(),
        received_at: Some(time::OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(at)),
        exchange_at: None,
        exchange_time_ms: Some(at),
        exchange_sequence: None,
        data: MarketData::Trade(Trade {
            execution: Execution::OnChain {
                hash: format!("h-{id}"),
                users: [buyer.into(), seller.into()],
            },
            id: id.into(),
            side: Side::Buy,
            price: d(100),
            qty: d(qty),
            executed_at_ms: at,
            block_trade: None,
        }),
    };
    let a = event(
        "a",
        "0x1111111111111111111111111111111111111111",
        "0x2222222222222222222222222222222222222222",
        day - 1000,
        10,
    );
    let future = event(
        "b",
        "0x3333333333333333333333333333333333333333",
        "0x2222222222222222222222222222222222222222",
        day + 1,
        1000,
    );
    let result = rank_addresses(RankRun {
        cutoff_ms: day,
        source_complete: true,
        events: vec![a.clone(), a, future],
    })?;
    assert_eq!(result.venue_notional, d(1000));
    assert_eq!(result.unique_trades, 1);
    assert_eq!(result.selected.len(), 2);
    assert!(result.selected.iter().all(|item| item.account_ref
        != "0x1111111111111111111111111111111111111111"
        && item.account_ref != "0x3333333333333333333333333333333333333333"));
    Ok(())
}

#[test]
fn position_cli_uses_same_handler() -> Result<(), Box<dyn std::error::Error>> {
    let input = tempfile::NamedTempFile::new()?;
    serde_json::to_writer(
        &input,
        &run(
            Some(snap(0, 1000)),
            Some(snap(2, 2000)),
            vec![fill("x", Side::Buy, 2, EvidenceSource::UserFills, 1500)],
        ),
    )?;
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .arg("reconcile-position")
        .arg(input.path())
        .output()?;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(value["quality"], "reconciled");
    assert_eq!(value["confirmed"]["kind"], "opened");
    Ok(())
}
#[test]
fn mirrored_changes_are_reconciled_in_fifty_synthetic_cases() -> Result<(), whales::Error> {
    for n in 1i64..=50 {
        let before = if n % 2 == 0 { n } else { -n };
        let after = -before;
        let side = if after > before {
            Side::Buy
        } else {
            Side::Sell
        };
        let trade = fill(
            "flip",
            side,
            (before - after).abs(),
            EvidenceSource::UserFills,
            1500,
        );
        let result = reconcile_position(run(
            Some(snap(before, 1000)),
            Some(snap(after, 2000)),
            vec![trade],
        ))?;
        assert_eq!(
            result.confirmed.ok_or(whales::Error::Integrity)?.kind,
            PositionChangeKind::Flipped
        );
        assert_eq!(result.available_ms, Some(2000));
    }
    Ok(())
}
#[test]
fn inconsistent_start_position_and_account_are_unreconciled() -> Result<(), whales::Error> {
    let mut invalid = fill("a", Side::Buy, 5, EvidenceSource::UserFills, 1500);
    invalid.start_position = Some(d(1));
    let report = reconcile_position(run(
        Some(snap(0, 1000)),
        Some(snap(5, 2000)),
        vec![invalid.clone()],
    ))?;
    assert_eq!(report.quality, PositionQuality::Unreconciled);
    invalid.start_position = None;
    invalid.account_ref = "wrong-account".into();
    let report = reconcile_position(run(Some(snap(0, 1000)), Some(snap(5, 2000)), vec![invalid]))?;
    assert_eq!(report.quality, PositionQuality::Unreconciled);
    Ok(())
}
#[test]
fn empty_address_archive_is_not_verified_coverage() -> Result<(), whales::Error> {
    let report = rank_addresses(RankRun {
        cutoff_ms: 86_400_000,
        source_complete: true,
        events: vec![],
    })?;
    assert!(!report.ready);
    assert!(report.selected.is_empty());
    Ok(())
}
