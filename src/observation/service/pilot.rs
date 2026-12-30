use crate::{
    Error,
    observation::entity::market_event::market_event::{Side, Trade},
};
use rust_decimal::Decimal;
use serde::Serialize;

pub const LARGE: Decimal = Decimal::from_parts(100_000, 0, 0, false, 0);
pub const COOLDOWN: usize = 30;
pub const MOVE_BPS: u32 = 5;
pub const HORIZON: usize = 6;
pub const QUANTILE_PER_MILLE: usize = 999;

#[derive(Clone, Default)]
pub struct Second {
    buy: Decimal,
    sell: Decimal,
    largest: Decimal,
    largest_side: Option<Side>,
    last: Option<Decimal>,
}

impl Second {
    pub fn record(&mut self, trade: &Trade) -> Result<Decimal, Error> {
        // checked_mul может округлить произведение, если не хватает разрядов.
        let amount = trade
            .price
            .checked_mul(trade.qty)
            .filter(|n| n.scale() == trade.price.scale() + trade.qty.scale())
            .ok_or_else(|| {
                Error::Archive("номинал не помещается в Decimal без округления".into())
            })?;
        let sum = match trade.side {
            Side::Buy => &mut self.buy,
            Side::Sell => &mut self.sell,
            Side::Unknown => return Ok(amount),
        };
        *sum = sum
            .checked_add(amount)
            .filter(|n| n.scale() == sum.scale().max(amount.scale()))
            .ok_or_else(|| {
                Error::Archive("секундная сумма не помещается в Decimal без округления".into())
            })?;
        if amount > self.largest {
            self.largest = amount;
            self.largest_side = Some(trade.side);
        }
        self.last = Some(trade.price);
        Ok(amount)
    }
}

pub fn percentile(mut values: Vec<Decimal>) -> Result<Decimal, Error> {
    let rank = values
        .len()
        .checked_mul(QUANTILE_PER_MILLE)
        .ok_or(Error::Integrity)?
        .div_ceil(1000);
    let index = rank.checked_sub(1).ok_or(Error::Integrity)?;
    Ok(*values.select_nth_unstable(index).1)
}

#[derive(Default, Serialize)]
pub struct Method {
    pub threshold: Decimal,
    pub episodes: usize,
    pub with_flow: usize,
    pub against_flow: usize,
}

#[derive(Default, Serialize)]
pub struct Outcomes {
    pub single: Method,
    pub net: Method,
    pub starts: usize,
    pub moves: usize,
}

pub struct Summary {
    pub qualifying: usize,
    pub missed: usize,
    pub thresholds: [Decimal; 2],
    pub outcomes: Option<Outcomes>,
}

pub fn summarize(seconds: &mut [Second], previous: Option<[Decimal; 2]>) -> Result<Summary, Error> {
    let mut qualifying = 0;
    let mut missed = 0;
    let mut last = None;
    for second in seconds.iter_mut() {
        last = second.last.or(last);
        second.last = last;
        let dominant = second.buy.max(second.sell);
        let other = second.buy.min(second.sell);
        // Доля от 80% эквивалентна dominant >= 4 * other.
        if dominant >= LARGE
            && dominant
                >= other
                    .checked_mul(Decimal::from(4))
                    .ok_or(Error::Integrity)?
        {
            qualifying += 1;
            missed += usize::from(second.largest < LARGE);
        }
    }
    let thresholds = [
        percentile(seconds.iter().map(|s| s.largest).collect())?,
        percentile(seconds.iter().map(|s| (s.buy - s.sell).abs()).collect())?,
    ];
    let mut outcomes = None;
    if let Some([a, b]) = previous {
        let mut result = Outcomes::default();
        result.single.threshold = a;
        result.net.threshold = b;
        let mut next_single = 0;
        let mut next_net = 0;
        for (j, window) in seconds.windows(HORIZON + 1).enumerate() {
            let (Some(start), Some(end)) = (window[1].last, window[HORIZON].last) else {
                continue;
            };
            let moved = (end - start)
                .abs()
                .checked_mul(Decimal::from(10_000))
                .ok_or(Error::Integrity)?
                >= start
                    .checked_mul(Decimal::from(MOVE_BPS))
                    .ok_or(Error::Integrity)?;
            result.starts += 1;
            result.moves += usize::from(moved);
            let s = &window[0];
            let net = s.buy - s.sell;
            for (method, next, value, buy) in [
                (
                    &mut result.single,
                    &mut next_single,
                    s.largest,
                    s.largest_side == Some(Side::Buy),
                ),
                (
                    &mut result.net,
                    &mut next_net,
                    net.abs(),
                    net > Decimal::ZERO,
                ),
            ] {
                if j < *next || value.is_zero() || value < method.threshold {
                    continue;
                }
                *next = j + COOLDOWN;
                method.episodes += 1;
                if moved {
                    if (end > start) == buy {
                        method.with_flow += 1;
                    } else {
                        method.against_flow += 1;
                    }
                }
            }
        }
        outcomes = Some(result);
    }
    Ok(Summary {
        qualifying,
        missed,
        thresholds,
        outcomes,
    })
}
