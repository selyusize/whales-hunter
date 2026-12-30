use crate::observation::entity::{
    context_history::context_history::{
        Context, ContextHistory, ContextMissing, ContextValue, TickerEntry,
    },
    market_event::market_event::Side,
};
use rust_decimal::Decimal;

pub fn context_at(cutoff: i64, history: &ContextHistory) -> Context {
    let mut result = Context::default();
    let boundary = cutoff.saturating_sub(5000);
    if history
        .liquidation_coverage
        .iter()
        .rev()
        .find(|(at, _)| *at <= cutoff)
        .is_some_and(|(at, ready)| *ready && *at <= boundary)
    {
        let mut long = Some(Decimal::ZERO);
        let mut short = Some(Decimal::ZERO);
        for row in history.liquidations.iter().filter(|row| {
            row.received_ms <= cutoff && row.exchange_ms > boundary && row.exchange_ms <= cutoff
        }) {
            let side = match row.side {
                Side::Buy => &mut long,
                Side::Sell => &mut short,
                Side::Unknown => continue,
            };
            *side = side.and_then(|total| total.checked_add(row.amount));
        }
        result.long_liquidations = long;
        result.short_liquidations = short;
        if long.is_none() || short.is_none() {
            result.missing.push(ContextMissing::Arithmetic);
        }
    } else {
        result.missing.push(ContextMissing::LiquidationCoverage);
    }
    let gap = history
        .ticker_gaps
        .iter()
        .rev()
        .find(|at| **at <= cutoff)
        .copied();
    let latest = |field, at: i64| {
        // Граница снимка определяется порядком приёма даже при одинаковых мс.
        // Для OI минутной давности нужна версия, доступная тогда.
        let from = history
            .values
            .iter()
            .rposition(|entry| matches!(entry, TickerEntry::Snapshot(t) if *t <= at))
            .map_or(0, |i| i + 1);
        history
            .values
            .iter()
            .skip(from)
            .filter_map(|entry| match entry {
                TickerEntry::Value(sample) => Some(sample),
                TickerEntry::Snapshot(_) => None,
            })
            .filter(|sample| {
                sample.field == field
                    && sample.exchange_ms <= at
                    && sample.received_ms <= at
                    && gap.is_none_or(|gap| sample.received_ms > gap)
                    && at.saturating_sub(sample.exchange_ms) <= 5000
            })
            .max_by_key(|sample| (sample.exchange_ms, sample.received_ms))
            .map(|sample| sample.value)
    };
    result.oi_change = latest(ContextValue::OpenInterest, cutoff)
        .zip(latest(
            ContextValue::OpenInterest,
            cutoff.saturating_sub(60_000),
        ))
        .and_then(|(current, old)| current.checked_sub(old));
    if result.oi_change.is_none() {
        result.missing.push(ContextMissing::OpenInterestHistory);
    }
    result.basis_bps = latest(ContextValue::Mark, cutoff)
        .zip(latest(ContextValue::Index, cutoff))
        .and_then(|(mark, index)| {
            mark.checked_sub(index)?
                .checked_mul(Decimal::from(10_000))?
                .checked_div(index)
        });
    if result.basis_bps.is_none() {
        result.missing.push(ContextMissing::MarkIndex);
    }
    result
}
