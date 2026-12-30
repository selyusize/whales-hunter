use rust_decimal::Decimal;
use whales::{
    Execution, FlowDetector, FlowInput, FlowObservation, FlowProfile, FlowRun, InstrumentKey,
    MarketKind, MarketVenue, Side, Trade, Window, detect_flow, threshold,
};

fn key() -> InstrumentKey {
    InstrumentKey {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: "BTCUSDT".into(),
    }
}

fn trade(id: usize, side: Side, amount: u32, at: i64) -> Trade {
    Trade {
        execution: Execution::Individual,
        id: id.to_string(),
        side,
        price: Decimal::from(amount),
        qty: Decimal::ONE,
        executed_at_ms: at,
        block_trade: Some(false),
    }
}

fn run(observations: Vec<FlowObservation>) -> FlowRun {
    FlowRun {
        key: key(),
        start_ms: 1000,
        duration_ms: 1000,
        step_ms: 1000,
        source_complete: true,
        allowance_ms: 750,
        profile: FlowProfile {
            key: key(),
            duration_ms: 1000,
            step_ms: 1000,
            trained_until_ms: 1000,
            available_at_ms: 1000,
            single: Some(Decimal::from(100_000)),
            net: Some(Decimal::from(100_000)),
        },
        observations,
    }
}

fn event(trade: Trade, received_ms: i64) -> FlowObservation {
    FlowObservation {
        received_ms,
        input: FlowInput::Trade { trade },
    }
}

fn tick(at: i64) -> FlowObservation {
    FlowObservation {
        received_ms: at,
        input: FlowInput::Tick,
    }
}

#[test]
fn split_burst() -> Result<(), whales::Error> {
    let mut events = (0..12)
        .map(|i| event(trade(i, Side::Buy, 10_000, 1100), 1200))
        .collect::<Vec<_>>();
    events.extend((12..14).map(|i| event(trade(i, Side::Sell, 5_000, 1300), 1400)));
    events.push(tick(2750));
    let report = detect_flow(run(events))?;
    assert_eq!(report.net, Decimal::from(110_000));
    assert_eq!(report.signals.len(), 1);
    assert_eq!(report.signals[0].detector, FlowDetector::Net);
    assert_eq!(report.signals[0].side, Side::Buy);
    Ok(())
}

#[test]
fn boundary_is_half_open() -> Result<(), whales::Error> {
    let mut window = Window::new(key(), 1000, 1000, 750, 1000)?;
    window.push(trade(1, Side::Buy, 50_000, 1000))?;
    window.push(trade(2, Side::Buy, 50_000, 1999))?;
    assert!(window.push(trade(3, Side::Buy, 50_000, 2000)).is_err());
    assert_eq!(window.net(), Decimal::from(100_000));
    Ok(())
}

#[test]
fn late_trade_is_a_correction() -> Result<(), whales::Error> {
    let report = detect_flow(run(vec![
        event(trade(1, Side::Buy, 120_000, 1500), 1800),
        tick(2750),
        event(trade(2, Side::Sell, 200_000, 1600), 2751),
    ]))?;
    assert_eq!(report.net, Decimal::from(120_000));
    assert_eq!(report.corrections.len(), 1);
    assert_eq!(report.signals.len(), 2);
    Ok(())
}

#[test]
fn zero_volume_is_not_a_signal() -> Result<(), whales::Error> {
    let report = detect_flow(run(vec![tick(2750)]))?;
    assert!(report.signals.is_empty());
    assert_eq!(report.dominance, None);
    assert_eq!(threshold(&[Decimal::ZERO; 4]), None);
    Ok(())
}

#[test]
fn future_data_cannot_change_past() -> Result<(), whales::Error> {
    let prefix = vec![event(trade(1, Side::Buy, 140_000, 1500), 1800), tick(2750)];
    let first = detect_flow(run(prefix.clone()))?;
    let mut extended = prefix;
    extended.push(event(trade(2, Side::Sell, 999_000, 2001), 3000));
    let later = detect_flow(run(extended))?;
    assert_eq!(first.signals, later.signals);
    assert_eq!(first.net, later.net);
    let mut future = run(vec![
        event(trade(1, Side::Buy, 140_000, 1500), 1800),
        tick(2750),
    ]);
    future.profile.trained_until_ms = 2000;
    assert!(detect_flow(future)?.signals.is_empty());
    Ok(())
}

#[test]
fn incomplete_or_unclosed_window_cannot_signal() -> Result<(), whales::Error> {
    let input = event(trade(1, Side::Buy, 140_000, 1500), 1800);
    assert!(detect_flow(run(vec![input.clone()]))?.signals.is_empty());
    let report = detect_flow(run(vec![
        input,
        FlowObservation {
            received_ms: 1900,
            input: FlowInput::Gap,
        },
        tick(2750),
    ]))?;
    assert!(!report.complete);
    assert!(report.signals.is_empty());
    Ok(())
}

#[test]
fn percentile_and_exact_boundary() -> Result<(), whales::Error> {
    let mut history = vec![Decimal::from(1); 1000];
    history[998] = Decimal::from(10);
    history[999] = Decimal::from(100);
    assert_eq!(threshold(&history), Some(Decimal::from(10)));
    let report = detect_flow(run(vec![
        event(trade(1, Side::Sell, 100_000, 1500), 2749),
        event(trade(2, Side::Buy, 200_000, 1700), 2750),
    ]))?;
    assert_eq!(report.net, Decimal::from(-100_000));
    assert_eq!(report.corrections.len(), 1);
    assert_eq!(report.signals.len(), 2);
    Ok(())
}

#[test]
fn duplicate_is_not_counted_and_conflict_invalidates_window() -> Result<(), whales::Error> {
    let first = event(trade(1, Side::Buy, 60_000, 1500), 1800);
    let report = detect_flow(run(vec![first.clone(), first.clone(), tick(2750)]))?;
    assert_eq!(report.net, Decimal::from(60_000));
    let report = detect_flow(run(vec![
        first,
        event(trade(1, Side::Buy, 90_000, 1500), 1900),
        tick(2750),
    ]))?;
    assert!(!report.complete);
    assert!(report.signals.is_empty());
    Ok(())
}

#[test]
fn availability_is_actual_first_closure_not_theoretical_deadline() -> Result<(), whales::Error> {
    let report = detect_flow(run(vec![
        event(trade(1, Side::Buy, 100_000, 1500), 1800),
        tick(3100),
        tick(4000),
    ]))?;
    assert_eq!(report.signals[0].available_at_ms, 3100);
    Ok(())
}

#[test]
fn gap_at_closure_suppresses_signal() -> Result<(), whales::Error> {
    let report = detect_flow(run(vec![
        event(trade(1, Side::Buy, 100_000, 1500), 1800),
        FlowObservation {
            received_ms: 2750,
            input: FlowInput::Gap,
        },
    ]))?;
    assert!(report.signals.is_empty());
    assert!(!report.complete);
    Ok(())
}

#[test]
fn baseline_requires_coverage_and_no_future_samples() -> Result<(), whales::Error> {
    use whales::{BaselineSample, baseline_profile};
    let mut samples: Vec<_> = (0..86_400)
        .map(|i| BaselineSample {
            start_ms: i * 1000,
            largest: Decimal::from(5),
            net: Decimal::from(-8),
        })
        .collect();
    samples.truncate(85_536);
    let valid = baseline_profile(key(), 86_400_000, 1000, 86_400_750, &samples)?;
    assert_eq!(valid.single, Some(Decimal::from(5)));
    assert_eq!(valid.net, Some(Decimal::from(8)));
    samples.pop();
    let incomplete = baseline_profile(key(), 86_400_000, 1000, 86_400_750, &samples)?;
    assert_eq!(incomplete.single, None);
    assert_eq!(incomplete.net, None);
    samples.push(BaselineSample {
        start_ms: 86_400_000,
        largest: Decimal::ONE,
        net: Decimal::ONE,
    });
    assert!(baseline_profile(key(), 86_400_000, 1000, 86_400_750, &samples).is_err());
    Ok(())
}

#[test]
fn cli_uses_same_detector() -> Result<(), Box<dyn std::error::Error>> {
    let file = tempfile::NamedTempFile::new()?;
    serde_json::to_writer(
        &file,
        &run(vec![
            event(trade(1, Side::Sell, 150_000, 1800), 1900),
            tick(2800),
        ]),
    )?;
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .arg("detect-flow")
        .arg(file.path())
        .output()?;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let json: serde_json::Value = serde_json::from_slice(&result.stdout)?;
    assert_eq!(json["signals"].as_array().ok_or("signals")?.len(), 2);
    assert_eq!(json["signals"][0]["side"], "sell");
    assert_eq!(json["signals"][0]["available_at_ms"], 2800);
    Ok(())
}

#[test]
fn unavailable_profile_and_unobserved_source_are_not_ready() -> Result<(), whales::Error> {
    let events = vec![event(trade(1, Side::Buy, 150_000, 1500), 1800), tick(2750)];
    let mut input = run(events.clone());
    input.profile.available_at_ms = 1001;
    assert!(detect_flow(input)?.signals.is_empty());
    let mut input = run(events.clone());
    input.profile.step_ms = 100;
    assert!(detect_flow(input)?.signals.is_empty());
    let mut input = run(events);
    input.source_complete = false;
    assert!(!detect_flow(input)?.complete);
    Ok(())
}

#[test]
fn timed_comparison_counts_late_rows_and_merges_overlaps() -> Result<(), whales::Error> {
    use whales::{CompareFlowRun, compare_flow};
    let fixed = run(Vec::new()).profile;
    let mut sliding = fixed.clone();
    sliding.step_ms = 100;
    let report = compare_flow(CompareFlowRun {
        key: key(),
        from_ms: 1000,
        until_ms: 4000,
        allowance_ms: 750,
        source_complete: true,
        fixed,
        sliding,
        observations: vec![
            event(trade(1, Side::Buy, 150_000, 2500), 2550),
            tick(3350),
            event(trade(2, Side::Sell, 150_000, 2500), 3800),
            event(trade(2, Side::Sell, 150_000, 2500), 3801),
            tick(5000),
        ],
    })?;
    assert_eq!(report.fixed.windows, 3);
    assert_eq!(report.sliding.windows, 21);
    assert_eq!(report.fixed.raw_signals, 2);
    assert_eq!(report.fixed.distinct_late_trades, 1);
    assert_eq!(report.sliding.distinct_late_trades, 1);
    assert_eq!(report.fixed.late_window_rows, 1);
    assert_eq!(report.sliding.late_window_rows, 5);
    let json = serde_json::to_value(&report)?;
    assert_eq!(json["sliding"]["late_duplicate_rows"], 5);
    assert_eq!(json["fixed"]["late_duplicate_rows"], 1);
    assert!(report.sliding.repeated_signals > 0);
    assert_eq!(report.fixed.episodes[0].first.available_at_ms, 3800);
    assert_eq!(report.sliding.episodes[0].first.available_at_ms, 3350);
    Ok(())
}
#[test]
fn offline_profile_expires_same_as_ingest() -> Result<(), whales::Error> {
    let mut input = run(vec![
        event(trade(1, Side::Buy, 150_000, 86_401_100), 86_401_200),
        tick(86_402_750),
    ]);
    input.start_ms = 86_401_000;
    input.profile.trained_until_ms = 0;
    input.profile.available_at_ms = 0;
    assert!(detect_flow(input)?.signals.is_empty());
    Ok(())
}
#[test]
fn block_trade_does_not_count_as_pressure() -> Result<(), whales::Error> {
    let mut block = trade(1, Side::Buy, 200_000, 1500);
    block.block_trade = Some(true);
    let mut regular = trade(2, Side::Sell, 120_000, 1600);
    regular.block_trade = Some(false);
    let result = detect_flow(run(vec![event(block.clone(), 1800), tick(2750)]))?;
    assert_eq!(result.net, Decimal::ZERO);
    assert!(result.signals.is_empty());
    let result = detect_flow(run(vec![
        event(block, 1800),
        event(regular, 1900),
        tick(2750),
    ]))?;
    assert_eq!(result.net, Decimal::from(-120_000));
    assert!(
        result
            .signals
            .iter()
            .all(|signal| signal.side == Side::Sell)
    );
    Ok(())
}
#[test]
fn unknown_bybit_block_flag_is_separate_and_not_pressure() -> Result<(), whales::Error> {
    let mut unknown = trade(1, Side::Buy, 200_000, 1500);
    unknown.block_trade = None;
    let result = detect_flow(run(vec![event(unknown, 1800), tick(2750)]))?;
    assert_eq!(result.unknown_block_notional, Decimal::from(200_000));
    assert!(!result.pressure_known);
    assert!(result.signals.is_empty());
    Ok(())
}

#[test]
fn late_duplicates_keep_first_arrival_and_do_not_rewrite_signals() -> Result<(), whales::Error> {
    let report = detect_flow(run(vec![
        event(trade(1, Side::Buy, 120_000, 1500), 1600),
        tick(2750),
        event(trade(1, Side::Buy, 120_000, 1500), 2751),
        event(trade(2, Side::Sell, 200_000, 1600), 2752),
        event(trade(2, Side::Sell, 200_000, 1600), 2753),
        event(trade(2, Side::Sell, 210_000, 1600), 2754),
        event(trade(1, Side::Sell, 140_000, 1500), 2755),
        event(trade(1, Side::Sell, 140_000, 1500), 2756),
    ]))?;
    assert_eq!(report.corrections.len(), 2);
    assert_eq!(report.corrections[0].received_ms, Some(2752));
    assert_eq!(report.corrections[0].trade.price, Decimal::from(200_000));
    assert_eq!(report.corrections[1].received_ms, Some(2755));
    assert_eq!(report.errors.len(), 1);
    assert!(report.complete);
    assert_eq!(report.net, Decimal::from(120_000));
    assert_eq!(report.signals.len(), 2);
    Ok(())
}

#[test]
fn late_hyperliquid_id_includes_execution_time() -> Result<(), whales::Error> {
    let mut instrument = key();
    instrument.venue = MarketVenue::Hyperliquid;
    let mut window = Window::new(instrument, 1000, 1000, 750, 1000)?;
    window.advance(2750);
    for at in [1200, 1200, 1300] {
        window.push(trade(1, Side::Buy, 100, at))?;
    }
    assert_eq!(window.trades().count(), 0);
    assert_eq!(window.corrections().len(), 2);
    Ok(())
}
