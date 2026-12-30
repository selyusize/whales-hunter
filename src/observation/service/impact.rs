use crate::observation::entity::{
    book::book::BookState,
    book_history::book_history::{BookEntry, BookHistory, BookSample},
    impact::impact::{BookTimeSource, BookTiming, Impact, ImpactAssessment, ImpactMissing},
    market_event::market_event::{MarketVenue, Side},
    window::window::Window,
};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashSet};

pub fn measure(window: &Window, books: &BookHistory) -> Option<Impact> {
    impact_assessment(window, books).impact
}

pub fn impact_assessment(window: &Window, books: &BookHistory) -> ImpactAssessment {
    match assess(window, books) {
        Ok(impact) => ImpactAssessment {
            timing: Some(BookTiming {
                source: match books.key.venue {
                    MarketVenue::Bybit => BookTimeSource::BybitCts,
                    MarketVenue::Coinbase => BookTimeSource::CoinbaseTime,
                    _ => BookTimeSource::ExchangeTime,
                },
                resolution_ms: 1,
            }),
            impact: Some(impact),
            missing: None,
        },
        Err(missing) => ImpactAssessment {
            timing: None,
            impact: None,
            missing: Some(missing),
        },
    }
}

fn assess(window: &Window, books: &BookHistory) -> Result<Impact, ImpactMissing> {
    if !window.complete() {
        return Err(ImpactMissing::WindowIncomplete);
    }
    if !window.pressure_known() {
        return Err(ImpactMissing::UnknownBlockFlag);
    }
    if window.key() != &books.key {
        return Err(ImpactMissing::InstrumentMismatch);
    }
    let start = window.start_ms();
    let end = start
        .checked_add(window.duration_ms())
        .ok_or(ImpactMissing::Arithmetic)?;
    let cutoff = window
        .closed_at_ms()
        .ok_or(ImpactMissing::WindowIncomplete)?;
    let untimed = if books.key.venue == MarketVenue::Bybit {
        ImpactMissing::MissingEngineTime
    } else {
        ImpactMissing::MissingExchangeTime
    };
    let mut baseline = Err(ImpactMissing::MissingStartBook);
    for (index, entry) in books.entries.iter().enumerate() {
        if entry.received_ms() > start {
            break;
        }
        match entry {
            BookEntry::Gap(_) => baseline = Err(ImpactMissing::MissingStartBook),
            BookEntry::Untimed(_) => baseline = Err(untimed),
            BookEntry::Sample(sample) if sample.exchange_ms <= start => baseline = Ok(index),
            _ => {}
        }
    }
    let index = baseline?;
    let mut samples = Vec::new();
    for entry in books
        .entries
        .iter()
        .skip(index)
        .take_while(|entry| entry.received_ms() <= cutoff)
    {
        match entry {
            BookEntry::Gap(_) => return Err(ImpactMissing::BookGap),
            BookEntry::Untimed(_) => return Err(untimed),
            BookEntry::Sample(sample)
                if sample.exchange_ms < start && sample.received_ms > start =>
            {
                return Err(ImpactMissing::LateStartBook);
            }
            BookEntry::Sample(sample) if sample.exchange_ms < end => samples.push(sample),
            _ => {}
        }
    }
    let first = *samples.first().ok_or(ImpactMissing::MissingStartBook)?;
    let last = *samples.last().ok_or(ImpactMissing::MissingEndBook)?;
    if start.saturating_sub(first.exchange_ms) > 5000
        || end.saturating_sub(last.exchange_ms) > 5000
        || start.saturating_sub(first.received_ms) > 5000
        || cutoff.saturating_sub(last.received_ms) > 5000
    {
        return Err(ImpactMissing::StaleBook);
    }
    if samples.len() < 2 {
        return Err(ImpactMissing::MissingEndBook);
    }
    if samples
        .windows(2)
        .any(|p| p[0].exchange_ms == p[1].exchange_ms)
    {
        return Err(ImpactMissing::AmbiguousBookTime);
    }
    calculate(window, books.tick_size, &samples).ok_or(ImpactMissing::Arithmetic)
}

fn top(state: &BookState) -> Option<(Decimal, Decimal, Decimal, Decimal)> {
    let (&bid, &bq) = state.bids.last_key_value()?;
    let (&ask, &aq) = state.asks.first_key_value()?;
    Some((bid, bq, ask, aq))
}

fn levels(state: &BookState, side: Side) -> Vec<(Decimal, Decimal)> {
    match side {
        Side::Buy => state.asks.iter().map(|(p, q)| (*p, *q)).collect(),
        Side::Sell => state.bids.iter().rev().map(|(p, q)| (*p, *q)).collect(),
        Side::Unknown => Vec::new(),
    }
}

fn notional(mut iter: impl Iterator<Item = (Decimal, Decimal)>) -> Option<Decimal> {
    iter.try_fold(Decimal::ZERO, |sum, (price, qty)| {
        let amount = price
            .checked_mul(qty)
            .filter(|n| n.scale() == price.scale() + qty.scale())?;
        sum.checked_add(amount)
            .filter(|n| n.scale() == sum.scale().max(amount.scale()))
    })
}

fn depth10(state: &BookState, side: Side) -> Option<Decimal> {
    let levels = levels(state, side);
    (levels.len() >= 10).then_some(())?;
    notional(levels.into_iter().take(10)).filter(|n| *n > Decimal::ZERO)
}

fn band(state: &BookState, side: Side, mid: Decimal, bps: u32) -> Option<Decimal> {
    let levels = levels(state, side);
    if levels.len() < 50 {
        return None;
    }
    let delta = mid
        .checked_mul(Decimal::from(bps))?
        .checked_div(Decimal::from(10_000))?;
    let boundary = match side {
        Side::Buy => mid.checked_add(delta)?,
        Side::Sell => mid.checked_sub(delta)?,
        Side::Unknown => return None,
    };
    let covered = |price: Decimal| match side {
        Side::Buy => price >= boundary,
        Side::Sell => price <= boundary,
        Side::Unknown => false,
    };
    if !covered(levels.last()?.0) {
        return None;
    }
    notional(levels.into_iter().take_while(|(price, _)| match side {
        Side::Buy => *price <= boundary,
        Side::Sell => *price >= boundary,
        Side::Unknown => false,
    }))
}

fn visible_qty(state: &BookState, side: Side, price: Decimal) -> Option<Decimal> {
    let book: &BTreeMap<Decimal, Decimal> = match side {
        Side::Buy => &state.asks,
        Side::Sell => &state.bids,
        Side::Unknown => return None,
    };
    let covered = match side {
        Side::Buy => price <= *book.last_key_value()?.0,
        Side::Sell => price >= *book.first_key_value()?.0,
        Side::Unknown => false,
    };
    covered.then(|| book.get(&price).copied().unwrap_or(Decimal::ZERO))
}

fn calculate(window: &Window, tick: Option<Decimal>, samples: &[&BookSample]) -> Option<Impact> {
    let initial = &samples.first()?.state;
    let final_book = &samples.last()?.state;
    let (b0, _, a0, _) = top(initial)?;
    let (b1, _, a1, _) = top(final_book)?;
    let mid0 = b0.checked_add(a0)?.checked_div(Decimal::TWO)?;
    let mid1 = b1.checked_add(a1)?.checked_div(Decimal::TWO)?;
    let spread = a0.checked_sub(b0)?;
    let side = if window.net() > Decimal::ZERO {
        Side::Buy
    } else if window.net() < Decimal::ZERO {
        Side::Sell
    } else {
        Side::Unknown
    };
    let prices: HashSet<_> = window
        .trades()
        .filter(|trade| trade.side == side)
        .map(|trade| trade.price)
        .collect();
    let mut trades = window.trades().collect::<Vec<_>>();
    trades.sort_by_key(|trade| trade.executed_at_ms);
    let mut ofi = Decimal::ZERO;
    let mut depth_sum = Decimal::ZERO;
    let mut restorations = BTreeMap::<Decimal, usize>::new();
    let mut unmatched_decreases = 0usize;
    let mut largest_unmatched_decrease = None::<Decimal>;
    let mut depleted = HashSet::new();
    for sample in samples {
        let (_, bq, _, aq) = top(&sample.state)?;
        depth_sum = depth_sum.checked_add(bq.checked_add(aq)?)?;
    }
    for pair in samples.windows(2) {
        let start = trades.partition_point(|trade| trade.executed_at_ms <= pair[0].exchange_ms);
        let end = trades.partition_point(|trade| trade.executed_at_ms <= pair[1].exchange_ms);
        let executed = trades[start..end]
            .iter()
            .map(|trade| (trade.side == Side::Buy, trade.price))
            .collect::<HashSet<_>>();

        let previous = &pair[0].state;
        let current = &pair[1].state;
        let (b, qb, a, qa) = top(current)?;
        let (pb, pqb, pa, pqa) = top(previous)?;
        if b >= pb {
            ofi = ofi.checked_add(qb)?;
        }
        if b <= pb {
            ofi = ofi.checked_sub(pqb)?;
        }
        if a <= pa {
            ofi = ofi.checked_sub(qa)?;
        }
        if a >= pa {
            ofi = ofi.checked_add(pqa)?;
        }
        for aggressor in [Side::Buy, Side::Sell] {
            for (price, before) in levels(previous, aggressor).into_iter().take(10) {
                let Some(after) = visible_qty(current, aggressor, price) else {
                    continue;
                };
                let traded = executed.contains(&(aggressor == Side::Buy, price));
                if after < before {
                    if !traded {
                        unmatched_decreases += 1;
                        let removed = price.checked_mul(before.checked_sub(after)?)?;
                        largest_unmatched_decrease = Some(
                            largest_unmatched_decrease
                                .map_or(removed, |previous| previous.max(removed)),
                        );
                    }
                    if aggressor == side && traded {
                        depleted.insert(price);
                    }
                }
                if after > before && aggressor == side && depleted.remove(&price) {
                    *restorations.entry(price).or_default() += 1;
                }
            }
            if aggressor == side {
                for (price, after) in levels(current, aggressor).into_iter().take(10) {
                    if after > Decimal::ZERO
                        && visible_qty(previous, aggressor, price) == Some(Decimal::ZERO)
                        && prices.contains(&price)
                        && depleted.remove(&price)
                    {
                        *restorations.entry(price).or_default() += 1;
                    }
                }
            }
        }
    }
    let opposing_depth_before = depth10(initial, side);
    let remaining = opposing_depth_before.and_then(|_| {
        levels(initial, side)
            .into_iter()
            .take(10)
            .try_fold(Decimal::ZERO, |sum, (price, _)| {
                sum.checked_add(price.checked_mul(visible_qty(final_book, side, price)?)?)
            })
    });
    let opposing_depth_decrease = opposing_depth_before
        .zip(remaining)
        .and_then(|(before, after)| before.checked_sub(after));
    let flow_to_depth =
        opposing_depth_before.and_then(|depth| window.net().abs().checked_div(depth));
    let opposing_quote_shift = match side {
        Side::Buy => a1.checked_sub(a0),
        Side::Sell => b0.checked_sub(b1),
        Side::Unknown => None,
    };
    let passage = prices.len() >= 3
        && tick
            .and_then(|tick| tick.checked_mul(Decimal::TWO))
            .zip(opposing_quote_shift)
            .is_some_and(|(minimum, shift)| shift >= minimum)
        && opposing_depth_decrease.is_some_and(|decrease| decrease > Decimal::ZERO);
    let restoration = restorations
        .iter()
        .max_by_key(|(price, count)| (**count, std::cmp::Reverse(**price)));
    let (replenishment_price, replenishments) =
        restoration.map_or((None, 0), |(price, count)| (Some(*price), *count));
    let possible_absorption =
        side != Side::Unknown && replenishments >= 2 && mid1.checked_sub(mid0)?.abs() <= spread;
    let depth_imbalance = depth10(initial, Side::Buy)
        .zip(depth10(initial, Side::Sell))
        .and_then(|(ask, bid)| bid.checked_sub(ask)?.checked_div(bid.checked_add(ask)?));
    Some(Impact {
        ofi,
        normalized_ofi: ofi.checked_div(depth_sum.checked_div(Decimal::from(samples.len()))?),
        mid_move_bps: mid1
            .checked_sub(mid0)?
            .checked_mul(Decimal::from(10_000))?
            .checked_div(mid0),
        spread_bps: spread.checked_mul(Decimal::from(10_000))?.checked_div(mid0),
        depth_imbalance,
        opposing_depth_before,
        opposing_depth_decrease,
        flow_to_depth,
        bid_depth_5bps: band(initial, Side::Sell, mid0, 5),
        ask_depth_5bps: band(initial, Side::Buy, mid0, 5),
        bid_depth_10bps: band(initial, Side::Sell, mid0, 10),
        ask_depth_10bps: band(initial, Side::Buy, mid0, 10),
        distinct_prices: prices.len(),
        min_price: prices.iter().min().copied(),
        max_price: prices.iter().max().copied(),
        opposing_quote_shift,
        replenishments,
        replenishment_price,
        unmatched_decreases,
        largest_unmatched_decrease,
        passage,
        possible_absorption,
        missing_depth: opposing_depth_before.is_none() || remaining.is_none(),
        missing_tick: tick.is_none(),
    })
}
