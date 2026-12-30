use rust_decimal::Decimal;
use std::collections::BTreeMap;
use whales::{
    BookHistory, BookState, ContextHistory, ContextValue, Execution, ImpactMissing, InstrumentKey,
    Liquidation, MarketKind, MarketVenue, Side, Trade, Window, context_at, impact_assessment,
    measure,
};

fn key() -> InstrumentKey {
    InstrumentKey {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: "BTCUSDT".into(),
    }
}

fn d(n: i64) -> Decimal {
    Decimal::from(n)
}

fn book(bid: i64, bq: i64, ask: i64, aq: i64, depth: usize) -> BookState {
    let bids = (0..depth)
        .map(|i| (d(bid - i as i64), d(if i == 0 { bq } else { 1 })))
        .collect::<BTreeMap<_, _>>();
    let asks = (0..depth)
        .map(|i| (d(ask + i as i64), d(if i == 0 { aq } else { 1 })))
        .collect::<BTreeMap<_, _>>();
    BookState {
        bids: bids.into(),
        asks: asks.into(),
        update_id: None,
    }
}

fn trade(id: usize, side: Side, price: i64, at: i64) -> Trade {
    Trade {
        execution: Execution::Individual,
        id: id.to_string(),
        side,
        price: d(price),
        qty: d(1000),
        executed_at_ms: at,
        block_trade: Some(false),
    }
}

fn window(trades: Vec<Trade>) -> Result<Window, whales::Error> {
    let mut w = Window::new(key(), 1000, 1000, 750, 1000)?;
    for trade in trades {
        w.push(trade)?;
    }
    w.advance(2750);
    Ok(w)
}

#[test]
fn same_price_ofi() -> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    books.record(900, 950, book(100, 10, 102, 9, 10))?;
    books.record(1100, 1200, book(100, 13, 102, 7, 10))?;
    let result = measure(&window(vec![trade(1, Side::Buy, 102, 1100)])?, &books).ok_or("impact")?;
    assert_eq!(result.ofi, d(5));
    assert!(result.normalized_ofi.is_some());
    assert!(result.opposing_depth_before.is_some());
    Ok(())
}

#[test]
fn price_move_uses_different_queues_and_depth_can_be_unknown()
-> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    books.record(900, 950, book(100, 10, 102, 9, 1))?;
    books.record(1100, 1200, book(101, 13, 103, 7, 1))?;
    let result = measure(&window(vec![trade(1, Side::Buy, 102, 1100)])?, &books).ok_or("impact")?;
    assert_eq!(result.ofi, d(22));
    assert_eq!(result.opposing_depth_before, None);
    assert_eq!(result.flow_to_depth, None);
    assert!(!result.passage);
    Ok(())
}

#[test]
fn replenishment_and_wall_removal_are_distinct() -> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    for (i, aq) in [9, 2, 9, 2, 9].into_iter().enumerate() {
        let at = 900 + i as i64 * 200;
        books.record(at, at, book(100, 10, 102, aq, 10))?;
    }
    let result = measure(
        &window(vec![
            trade(1, Side::Buy, 102, 1100),
            trade(2, Side::Buy, 102, 1500),
        ])?,
        &books,
    )
    .ok_or("impact")?;
    assert!(result.possible_absorption);
    assert_eq!(result.replenishments, 2);
    let no_trade = measure(&window(vec![])?, &books).ok_or("impact")?;
    assert!(!no_trade.possible_absorption);
    assert!(no_trade.unmatched_decreases > 0);
    Ok(())
}

#[test]
fn passage_requires_prices_shift_and_visible_depth() -> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    books.record(900, 950, book(100, 10, 102, 9, 12))?;
    books.record(1800, 1900, book(103, 10, 105, 5, 12))?;
    let result = measure(
        &window(vec![
            trade(1, Side::Buy, 102, 1100),
            trade(2, Side::Buy, 103, 1200),
            trade(3, Side::Buy, 104, 1300),
        ])?,
        &books,
    )
    .ok_or("impact")?;
    assert!(result.passage);
    assert_eq!(result.distinct_prices, 3);
    assert!(
        result
            .opposing_depth_decrease
            .is_some_and(|n| n > Decimal::ZERO)
    );
    Ok(())
}

#[test]
fn book_gap_and_future_frames_cannot_change_past() -> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    books.record(900, 950, book(100, 10, 102, 9, 10))?;
    books.record(1100, 1200, book(100, 13, 102, 7, 10))?;
    let w = window(vec![trade(1, Side::Buy, 102, 1100)])?;
    let first = measure(&w, &books).ok_or("first")?;
    books.record(1300, 2800, book(100, 20, 102, 1, 10))?;
    assert_eq!(measure(&w, &books).ok_or("later")?, first);
    let mut gapped = BookHistory::new(key(), Some(d(1)));
    gapped.record(900, 950, book(100, 10, 102, 9, 10))?;
    gapped.gap(1500);
    assert_eq!(
        impact_assessment(&w, &gapped).missing,
        Some(ImpactMissing::BookGap)
    );
    Ok(())
}

#[test]
fn buy_liquidation_is_long_and_late_oi_is_invisible() -> Result<(), Box<dyn std::error::Error>> {
    let mut context = ContextHistory::new(key());
    context.liquidations_ready(90_000);
    context.record_value(ContextValue::OpenInterest, 40_000, 40_000, d(100))?;
    context.record_value(ContextValue::OpenInterest, 99_000, 99_000, d(120))?;
    context.record_value(ContextValue::Mark, 99_000, 99_000, d(101))?;
    context.record_value(ContextValue::Index, 99_000, 99_000, d(100))?;
    context.record_liquidation(
        98_000,
        99_000,
        Liquidation {
            liquidated_side: Side::Buy,
            bankruptcy_price: d(100),
            qty: d(2),
            executed_at_ms: 98_000,
        },
    )?;
    let first = context_at(100_000, &context);
    assert_eq!(first.long_liquidations, Some(d(200)));
    assert_eq!(first.short_liquidations, Some(Decimal::ZERO));
    assert_eq!(first.oi_change, Some(d(20)));
    assert_eq!(first.basis_bps, Some(d(100)));
    context.record_value(ContextValue::OpenInterest, 99_500, 101_000, d(999))?;
    context.record_liquidation(
        99_000,
        101_000,
        Liquidation {
            liquidated_side: Side::Sell,
            bankruptcy_price: d(100),
            qty: d(5),
            executed_at_ms: 99_000,
        },
    )?;
    assert_eq!(context_at(100_000, &context), first);
    Ok(())
}

fn market_event(
    session: uuid::Uuid,
    sequence: u64,
    now: i64,
    data: whales::MarketData,
    base: std::time::Instant,
) -> whales::FeedInput {
    whales::FeedInput::TimedEvent {
        event: Box::new(whales::MarketEvent {
            venue: MarketVenue::Bybit,
            provider_id: MarketVenue::Bybit,
            market: MarketKind::LinearPerpetual,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            session_id: session,
            frame_sequence: sequence,
            event_index: 0,
            adapter_version: "test".into(),
            received_at: Some(time::OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(now)),
            exchange_at: None,
            exchange_time_ms: Some(now),
            exchange_sequence: Some(sequence),
            data,
        }),
        at: base + std::time::Duration::from_millis(now as u64),
    }
}

fn research_listener() -> whales::IngestListener {
    let flow = whales::FlowProfile {
        key: key(),
        duration_ms: 1000,
        step_ms: 1000,
        trained_until_ms: 0,
        available_at_ms: 0,
        single: Some(d(100_000)),
        net: Some(d(100_000)),
    };
    let profile = whales::ResearchProfile {
        flow,
        tick_size: Some(d(1)),
    };
    whales::IngestListener::new(std::sync::Arc::new(whales::IngestHandler::new(
        [(key(), profile)].into(),
    )))
}

fn book_event(state: BookState, update_id: u64, at: i64) -> whales::MarketData {
    let levels = |rows: &BTreeMap<Decimal, Decimal>| {
        rows.iter()
            .map(|(price, qty)| whales::Level {
                price: *price,
                qty: *qty,
            })
            .collect()
    };
    whales::MarketData::Book(whales::BookUpdate {
        update_kind: whales::UpdateKind::Snapshot,
        update_id: Some(update_id),
        bids: levels(&state.bids),
        asks: levels(&state.asks),
        engine_time_ms: Some(at),
    })
}

#[test]
fn ingest_book_loss_blocks_c_but_keeps_b_and_late_does_not_repeat()
-> Result<(), Box<dyn std::error::Error>> {
    use whales::{FeedInput, MarketData, SourceChannel};
    for lost_book in [false, true] {
        let listener = research_listener();
        let base = std::time::Instant::now();
        let session = uuid::Uuid::new_v4();
        listener.listen(market_event(
            session,
            1,
            500,
            MarketData::Trade(trade(1, Side::Buy, 100, 500)),
            base,
        ))?;
        listener.listen(market_event(
            session,
            2,
            900,
            book_event(book(100, 10, 102, 9, 10), 2, 900),
            base,
        ))?;
        listener.listen(market_event(
            session,
            3,
            1100,
            MarketData::Trade(trade(2, Side::Buy, 102, 1100)),
            base,
        ))?;
        listener.listen(market_event(
            session,
            4,
            1200,
            book_event(book(100, 13, 102, 7, 10), 4, 1200),
            base,
        ))?;
        if lost_book {
            listener.listen(FeedInput::Gap {
                key: key(),
                session_id: session,
                channel: SourceChannel::Book,
            })?;
        }
        let closed = listener.listen(FeedInput::Tick {
            key: key(),
            session_id: session,
            at: base + std::time::Duration::from_millis(2750),
        })?;
        assert_eq!(closed.research_observations.len(), 1);
        let observation = &closed.research_observations[0];
        assert_eq!(observation.signals.len(), 2);
        let assessment = observation.impact.as_ref().ok_or("assessment")?;
        if lost_book {
            assert_eq!(assessment.missing, Some(ImpactMissing::BookGap));
        } else {
            assert_eq!(assessment.impact.as_ref().ok_or("impact")?.ofi, d(5));
        }
        let late = listener.listen(market_event(
            session,
            5,
            3000,
            MarketData::Trade(trade(3, Side::Sell, 105, 1300)),
            base,
        ))?;
        assert!(late.research_late_trade);
        assert!(late.research_observations.is_empty());
    }
    Ok(())
}

#[test]
fn ingest_trade_gap_invalidates_pending_window() -> Result<(), Box<dyn std::error::Error>> {
    use whales::{FeedInput, MarketData, SourceChannel};
    let listener = research_listener();
    let base = std::time::Instant::now();
    let session = uuid::Uuid::new_v4();
    listener.listen(market_event(
        session,
        1,
        500,
        MarketData::Trade(trade(1, Side::Buy, 100, 500)),
        base,
    ))?;
    listener.listen(market_event(
        session,
        2,
        1100,
        MarketData::Trade(trade(2, Side::Buy, 102, 1100)),
        base,
    ))?;
    listener.listen(FeedInput::Gap {
        key: key(),
        session_id: session,
        channel: SourceChannel::Trades,
    })?;
    let result = listener.listen(FeedInput::Tick {
        key: key(),
        session_id: session,
        at: base + std::time::Duration::from_millis(2750),
    })?;
    assert!(!result.flow_usable);
    assert!(result.research_observations.is_empty());
    Ok(())
}

#[test]
fn restorations_at_different_prices_are_not_single_price_absorption()
-> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    for (i, (ask, qty)) in [(102, 9), (102, 2), (102, 9), (103, 9), (103, 2), (103, 9)]
        .into_iter()
        .enumerate()
    {
        let at = 900 + i as i64 * 150;
        books.record(at, at, book(100, 10, ask, qty, 10))?;
    }
    // A restoration at each of two prices is not two restorations at one price.
    let result = measure(
        &window(vec![
            trade(1, Side::Buy, 102, 1100),
            trade(2, Side::Buy, 103, 1400),
        ])?,
        &books,
    )
    .ok_or("impact")?;
    assert!(!result.possible_absorption);
    Ok(())
}

#[test]
fn late_pre_window_book_is_not_used_for_start_depth() -> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    books.record(900, 950, book(100, 10, 102, 9, 10))?;
    books.record(990, 1100, book(100, 13, 102, 7, 10))?;
    books.record(1200, 1300, book(100, 15, 102, 6, 10))?;
    let result = impact_assessment(&window(vec![trade(1, Side::Buy, 102, 1200)])?, &books);
    assert_eq!(result.missing, Some(ImpactMissing::LateStartBook));
    Ok(())
}

#[test]
fn bands_require_full_visible_range() -> Result<(), Box<dyn std::error::Error>> {
    let w = window(vec![trade(1, Side::Buy, 10001, 1100)])?;
    for depth in [10, 50] {
        let mut books = BookHistory::new(key(), Some(d(1)));
        books.record(900, 950, book(9999, 10, 10001, 9, depth))?;
        books.record(1100, 1200, book(9999, 13, 10001, 7, depth))?;
        let impact = measure(&w, &books).ok_or("impact")?;
        assert_eq!(impact.bid_depth_5bps.is_some(), depth >= 50);
        assert_eq!(impact.ask_depth_10bps.is_some(), depth >= 50);
    }
    Ok(())
}

#[test]
fn book_restart_does_not_measure_across_discontinuity() -> Result<(), Box<dyn std::error::Error>> {
    use whales::{FeedInput, MarketData};
    let listener = research_listener();
    let base = std::time::Instant::now();
    let session = uuid::Uuid::new_v4();
    listener.listen(market_event(
        session,
        1,
        500,
        MarketData::Trade(trade(1, Side::Buy, 100, 500)),
        base,
    ))?;
    listener.listen(market_event(
        session,
        2,
        900,
        book_event(book(100, 10, 102, 9, 10), 2, 900),
        base,
    ))?;
    listener.listen(market_event(
        session,
        3,
        1100,
        MarketData::Trade(trade(2, Side::Buy, 102, 1100)),
        base,
    ))?;
    listener.listen(market_event(
        session,
        4,
        1200,
        book_event(book(100, 13, 102, 7, 10), 1, 1200),
        base,
    ))?;
    let result = listener.listen(FeedInput::Tick {
        key: key(),
        session_id: session,
        at: base + std::time::Duration::from_millis(2750),
    })?;
    assert_eq!(result.research_observations.len(), 1);
    assert_eq!(
        result.research_observations[0]
            .impact
            .as_ref()
            .ok_or("impact")?
            .missing,
        Some(ImpactMissing::BookGap)
    );
    Ok(())
}

#[test]
fn yesterday_profile_cannot_be_reused_after_next_utc_day() -> Result<(), Box<dyn std::error::Error>>
{
    use whales::{FeedInput, MarketData};
    let listener = research_listener();
    let base = std::time::Instant::now();
    let session = uuid::Uuid::new_v4();
    let day = 86_400_000;
    listener.listen(market_event(
        session,
        1,
        day + 500,
        MarketData::Trade(trade(1, Side::Buy, 100, day + 500)),
        base,
    ))?;
    listener.listen(market_event(
        session,
        2,
        day + 1100,
        MarketData::Trade(trade(2, Side::Buy, 150, day + 1100)),
        base,
    ))?;
    let result = listener.listen(FeedInput::Tick {
        key: key(),
        session_id: session,
        at: base + std::time::Duration::from_millis((day + 2750) as u64),
    })?;
    assert!(result.flow_usable);
    assert!(result.research_observations.is_empty());
    Ok(())
}
#[test]
fn late_execution_does_not_explain_prior_two_removals() -> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    for (i, aq) in [9, 2, 9, 2, 9].into_iter().enumerate() {
        let at = 900 + i as i64 * 200;
        books.record(at, at, book(100, 10, 102, aq, 10))?;
    }
    let result = measure(&window(vec![trade(1, Side::Buy, 102, 1800)])?, &books).ok_or("impact")?;
    assert!(!result.possible_absorption);
    assert!(result.unmatched_decreases >= 2);
    Ok(())
}
#[test]
fn duplicate_book_update_is_ignored_by_ingest() -> Result<(), Box<dyn std::error::Error>> {
    use whales::MarketData;
    let listener = research_listener();
    let base = std::time::Instant::now();
    let session = uuid::Uuid::new_v4();
    listener.listen(market_event(
        session,
        1,
        500,
        MarketData::Trade(trade(1, Side::Buy, 100, 500)),
        base,
    ))?;
    let first = book_event(book(100, 10, 102, 9, 10), 2, 900);
    listener.listen(market_event(session, 2, 900, first.clone(), base))?;
    let duplicate = listener.listen(market_event(session, 3, 950, first, base))?;
    assert!(duplicate.ignored);
    assert!(duplicate.book_usable);
    Ok(())
}

#[test]
fn ticker_snapshot_resets_missing_context_but_delta_keeps_it()
-> Result<(), Box<dyn std::error::Error>> {
    use whales::{FeedInput, MarketData, TickerUpdate, UpdateKind};
    for kind in [UpdateKind::Delta, UpdateKind::Snapshot] {
        let listener = research_listener();
        let base = std::time::Instant::now();
        let session = uuid::Uuid::nil();
        let full = TickerUpdate {
            update_kind: UpdateKind::Snapshot,
            mark_price: Some(d(101)),
            index_price: Some(d(100)),
            funding_rate: None,
            open_interest: Some(d(100)),
            single_open_interest: None,
        };
        let mut seq = 0;
        let mut send = |now, data| {
            seq += 1;
            listener.listen(market_event(session, seq, now, data, base))
        };
        send(1000, MarketData::Ticker(full.clone()))?;
        send(60_500, MarketData::Trade(trade(1, Side::Buy, 100, 60_500)))?;
        send(61_100, MarketData::Trade(trade(2, Side::Buy, 102, 61_100)))?;
        send(
            61_500,
            MarketData::Ticker(TickerUpdate {
                open_interest: Some(d(120)),
                ..full.clone()
            }),
        )?;
        // Обе версии пришли в одну миллисекунду. Порядок задаётся входным потоком.
        send(
            61_500,
            MarketData::Ticker(TickerUpdate {
                update_kind: kind,
                mark_price: Some(d(102)),
                index_price: None,
                open_interest: None,
                ..full.clone()
            }),
        )?;
        let result = listener.listen(FeedInput::Tick {
            key: key(),
            session_id: session,
            at: base + std::time::Duration::from_millis(62_750),
        })?;
        let ctx = &result
            .research_observations
            .first()
            .ok_or("нет наблюдения")?
            .context;
        assert_eq!(ctx.basis_bps, (kind == UpdateKind::Delta).then_some(d(200)));
        assert_eq!(ctx.oi_change, (kind == UpdateKind::Delta).then_some(d(20)));
        send(63_100, MarketData::Trade(trade(3, Side::Buy, 102, 63_100)))?;
        send(
            63_200,
            MarketData::Ticker(TickerUpdate {
                update_kind: UpdateKind::Delta,
                mark_price: None,
                open_interest: Some(d(130)),
                ..full.clone()
            }),
        )?;
        let next = listener.listen(FeedInput::Tick {
            key: key(),
            session_id: session,
            at: base + std::time::Duration::from_millis(64_750),
        })?;
        let ctx = &next
            .research_observations
            .first()
            .ok_or("нет второго наблюдения")?
            .context;
        assert_eq!(ctx.basis_bps, Some(d(200)));
        assert_eq!(ctx.oi_change, Some(d(30)));
    }
    Ok(())
}

#[test]
fn bybit_publication_time_cannot_replace_engine_time() -> Result<(), Box<dyn std::error::Error>> {
    for engine in [None, Some(1200)] {
        let session = uuid::Uuid::nil();
        let base = std::time::Instant::now();
        let listener = research_listener();
        let mut last = book_event(book(100, 13, 102, 7, 10), 4, 1200);
        if let whales::MarketData::Book(update) = &mut last {
            update.engine_time_ms = engine;
        }
        for (seq, now, data) in [
            (
                1,
                500,
                whales::MarketData::Trade(trade(1, Side::Buy, 100, 500)),
            ),
            (2, 900, book_event(book(100, 10, 102, 9, 10), 2, 900)),
            (
                3,
                1100,
                whales::MarketData::Trade(trade(2, Side::Buy, 102, 1100)),
            ),
            (4, 1250, last),
        ] {
            listener.listen(market_event(session, seq, now, data, base))?;
        }
        let result = listener.listen(whales::FeedInput::Tick {
            key: key(),
            session_id: session,
            at: base + std::time::Duration::from_millis(2750),
        })?;
        let obs = result
            .research_observations
            .first()
            .ok_or("нет наблюдения")?;
        assert_eq!(obs.signals.len(), 2);
        let assessment = obs.impact.as_ref().ok_or("нет оценки")?;
        let json = serde_json::to_value(assessment)?;
        assert_eq!(assessment.impact.is_some(), engine.is_some());
        assert_eq!(result.detectors.impact_eligible, engine.is_some());
        if engine.is_some() {
            assert_eq!(json["timing"]["source"], "bybit_cts");
            assert_eq!(json["timing"]["resolution_ms"], 1);
        } else {
            assert_eq!(json["missing"], "missing_engine_time");
        }
    }
    Ok(())
}

#[test]
fn equal_book_times_do_not_imply_a_trade_interval() -> Result<(), Box<dyn std::error::Error>> {
    let mut books = BookHistory::new(key(), Some(d(1)));
    books.record(900, 950, book(100, 10, 102, 9, 10))?;
    books.record(1100, 1200, book(100, 13, 102, 7, 10))?;
    books.record(1100, 1201, book(100, 13, 102, 5, 10))?;
    let result = impact_assessment(&window(vec![trade(1, Side::Buy, 102, 1100)])?, &books);
    assert_eq!(
        serde_json::to_value(result)?["missing"],
        "ambiguous_book_time"
    );
    Ok(())
}
