use rust_decimal::Decimal;
use whales::{
    CompareMarketsRun, MarketComparisonKind, MarketImpulse, MarketKind, MarketQuality,
    MarketSnapshot, MarketVenue, Side, compare_markets,
};
fn d(n: i64) -> Decimal {
    Decimal::from(n)
}
fn sample(
    venue: MarketVenue,
    provider: &str,
    at: i64,
    available: i64,
    side: Option<Side>,
) -> MarketSnapshot {
    let (symbol, quote, market) = match venue {
        MarketVenue::Bybit | MarketVenue::Binance => {
            ("BTCUSDT", "USDT", MarketKind::LinearPerpetual)
        }
        MarketVenue::Coinbase => ("BTC-USD", "USD", MarketKind::Spot),
        MarketVenue::Hyperliquid => ("BTC", "USD", MarketKind::Perpetual),
    };
    MarketSnapshot {
        primary: venue,
        provider: provider.into(),
        base: "BTC".into(),
        symbol: symbol.into(),
        quote: quote.into(),
        market,
        observed_ms: at,
        available_ms: available,
        quality: MarketQuality::Ready,
        clock_uncertainty_ms: 50,
        coverage_from_ms: Some(-10_000),
        coverage_until_ms: Some(available),
        impulse: side.map(|side| MarketImpulse {
            id: format!("{venue:?}-{at}"),
            occurred_ms: at,
            available_ms: available,
            side,
            percentile: d(100),
            mid_move_bps: d(2),
            dominance: Decimal::new(8, 1),
        }),
    }
}
fn compare(
    markets: Vec<MarketSnapshot>,
    cutoff_ms: i64,
) -> Result<whales::Comparison, whales::Error> {
    compare_markets(CompareMarketsRun { cutoff_ms, markets })
}
#[test]
fn late_confirmation_never_changes_previous_result() -> Result<(), whales::Error> {
    let target = sample(MarketVenue::Bybit, "bybit", 2000, 2500, Some(Side::Buy));
    let binance = sample(MarketVenue::Binance, "binance", 1800, 2600, Some(Side::Buy));
    let spot = sample(MarketVenue::Coinbase, "coinbase", 1700, 2200, None);
    let prefix = compare(vec![target.clone(), spot.clone()], 2500)?;
    let early = compare(vec![target.clone(), spot.clone(), binance.clone()], 2500)?;
    assert_eq!(prefix, early);
    assert_eq!(early.kind, MarketComparisonKind::InsufficientData);
    let late = compare(vec![target, spot, binance], 2700)?;
    assert_eq!(late.kind, MarketComparisonKind::DerivativesAligned);
    assert_eq!(late.independent_confirmations, 1);
    assert_eq!(late.sources[0].lag_exchange_ms, Some(200));
    assert_eq!(late.sources[0].lead_available_ms, Some(-100));
    Ok(())
}
#[test]
fn duplicate_primary_does_not_create_two_votes() -> Result<(), whales::Error> {
    let target = sample(MarketVenue::Bybit, "bybit", 2000, 2500, Some(Side::Buy));
    let direct = sample(MarketVenue::Binance, "binance", 1750, 2200, Some(Side::Buy));
    let mut duplicate = direct.clone();
    duplicate.provider = "aggregator".into();
    let result = compare(vec![target, direct, duplicate], 2500)?;
    assert_eq!(result.independent_confirmations, 1);
    assert_eq!(result.kind, MarketComparisonKind::DerivativesAligned);
    Ok(())
}
#[test]
fn absent_market_is_not_local_and_healthy_neutral_is_local() -> Result<(), whales::Error> {
    let target = sample(MarketVenue::Bybit, "bybit", 2000, 2500, Some(Side::Buy));
    let bin = sample(MarketVenue::Binance, "binance", 1900, 2300, None);
    assert_eq!(
        compare(vec![target.clone(), bin.clone()], 2500)?.kind,
        MarketComparisonKind::InsufficientData
    );
    let spot = sample(MarketVenue::Coinbase, "coinbase", 1900, 2300, None);
    assert_eq!(
        compare(vec![target, bin, spot], 2500)?.kind,
        MarketComparisonKind::Local
    );
    Ok(())
}
#[test]
fn opposing_and_incompatible_sources_are_not_agreement() -> Result<(), whales::Error> {
    let target = sample(MarketVenue::Bybit, "bybit", 2000, 2500, Some(Side::Buy));
    let bin = sample(
        MarketVenue::Binance,
        "binance",
        1900,
        2300,
        Some(Side::Sell),
    );
    let mut wrong = sample(
        MarketVenue::Coinbase,
        "coinbase",
        1800,
        2200,
        Some(Side::Buy),
    );
    wrong.quote = "USDT".into();
    let result = compare(vec![target, bin, wrong], 2500)?;
    assert_eq!(result.kind, MarketComparisonKind::Divergent);
    assert_eq!(result.independent_confirmations, 0);
    Ok(())
}
#[test]
fn no_local_without_preceding_coverage() -> Result<(), whales::Error> {
    let target = sample(MarketVenue::Bybit, "bybit", 2000, 2500, Some(Side::Buy));
    let bin = sample(MarketVenue::Binance, "binance", 1900, 2300, None);
    let mut spot = sample(MarketVenue::Coinbase, "coinbase", 1900, 2300, None);
    spot.coverage_from_ms = Some(1500);
    assert_eq!(
        compare(vec![target, bin, spot], 2500)?.kind,
        MarketComparisonKind::InsufficientData
    );
    Ok(())
}
#[test]
fn compare_markets_cli_uses_same_handler() -> Result<(), Box<dyn std::error::Error>> {
    let file = tempfile::NamedTempFile::new()?;
    serde_json::to_writer(
        &file,
        &CompareMarketsRun {
            cutoff_ms: 2500,
            markets: vec![
                sample(MarketVenue::Bybit, "bybit", 2000, 2500, Some(Side::Buy)),
                sample(MarketVenue::Binance, "binance", 1800, 2200, Some(Side::Buy)),
            ],
        },
    )?;
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .arg("compare-markets")
        .arg(file.path())
        .output()?;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let json: serde_json::Value = serde_json::from_slice(&result.stdout)?;
    assert_eq!(json["kind"], "derivatives_aligned");
    Ok(())
}
#[test]
fn tied_providers_have_permutation_invariant_comparison() -> Result<(), whales::Error> {
    let target = sample(MarketVenue::Bybit, "bybit", 2000, 2500, Some(Side::Buy));
    let direct = sample(MarketVenue::Binance, "binance", 1800, 2200, Some(Side::Buy));
    let mut mirror = direct.clone();
    mirror.provider = "mirror".into();
    mirror.clock_uncertainty_ms = 500;
    mirror.coverage_from_ms = Some(1700);
    let first = compare(vec![target.clone(), direct.clone(), mirror.clone()], 2500)?;
    let second = compare(vec![mirror, target, direct], 2500)?;
    assert_eq!(first, second);
    assert_eq!(first.sources[0].provider.as_deref(), Some("binance"));
    Ok(())
}
