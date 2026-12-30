use crate::{
    Error,
    observation::entity::market_event::market_event::{Execution, MarketData, MarketEvent, Side},
};
use rust_decimal::Decimal;
use serde::Serialize;
use std::collections::HashMap;
use time::{Duration, OffsetDateTime};

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Score {
    pub correct_pairs: u64,
    pub merged_pairs: u64,
    pub split_pairs: u64,
    pub precision: Option<Decimal>,
    pub recall: Option<Decimal>,
    pub exact_notional_share: Option<Decimal>,
}

struct Fill {
    time: OffsetDateTime,
    side: Side,
    price: Decimal,
}

// Алгоритм видит только время, цену и направление соседних исполнений.
fn adjacent(previous: &Fill, current: &Fill) -> bool {
    let elapsed = current.time - previous.time;
    let delta = current.price - previous.price;
    (Duration::ZERO..=Duration::milliseconds(1)).contains(&elapsed)
        && previous.side == current.side
        && match current.side {
            Side::Buy => delta >= Decimal::ZERO,
            Side::Sell => delta <= Decimal::ZERO,
            Side::Unknown => false,
        }
        && delta
            .abs()
            .checked_mul(Decimal::from(10_000))
            .is_some_and(|distance| distance <= previous.price)
}

fn ratio(n: Decimal, d: Decimal) -> Option<Decimal> {
    n.checked_div(d).map(|v| v.round_dp(2))
}

pub fn score<'a>(
    entries: impl Iterator<Item = Option<&'a MarketEvent>>,
) -> Result<Option<Score>, Error> {
    let mut previous = HashMap::new();
    let mut group = 0usize;
    let mut actual = HashMap::new();
    let mut predicted = HashMap::new();
    let mut cells = HashMap::new();
    let (mut true_pairs, mut predicted_pairs, mut correct_pairs) = (0u64, 0u64, 0u64);
    let mut total = Decimal::ZERO;
    for entry in entries {
        let Some(event) = entry else {
            previous.clear();
            continue;
        };
        let MarketData::Trade(trade) = &event.data else {
            continue;
        };
        let Execution::Match { taker_order_id, .. } = &trade.execution else {
            continue;
        };
        let fill = Fill {
            time: event.exchange_at.ok_or(Error::Integrity)?,
            side: trade.side,
            price: trade.price,
        };
        let stream = (event.symbol.as_str(), event.session_id);
        let cluster = match previous.get(&stream) {
            Some((prior, id)) if adjacent(prior, &fill) => *id,
            _ => {
                group += 1;
                group
            }
        };
        previous.insert(stream, (fill, cluster));

        // Каждая новая строка даёт столько пар, сколько уже было строк в группе.
        let label = (event.symbol.as_str(), taker_order_id.as_str());
        let truth = actual.entry(label).or_insert(0u64);
        let guess = predicted.entry(cluster).or_insert(0u64);
        let (count, amount) = cells
            .entry((label, cluster))
            .or_insert((0u64, Decimal::ZERO));
        true_pairs = true_pairs.checked_add(*truth).ok_or(Error::Integrity)?;
        predicted_pairs = predicted_pairs
            .checked_add(*guess)
            .ok_or(Error::Integrity)?;
        correct_pairs = correct_pairs.checked_add(*count).ok_or(Error::Integrity)?;
        *truth += 1;
        *guess += 1;
        *count += 1;
        let notional = trade.price.checked_mul(trade.qty).ok_or(Error::Integrity)?;
        *amount = amount.checked_add(notional).ok_or(Error::Integrity)?;
        total = total.checked_add(notional).ok_or(Error::Integrity)?;
    }
    if cells.is_empty() {
        return Ok(None);
    }
    let mut exact = Decimal::ZERO;
    for ((label, cluster), (count, amount)) in cells {
        if actual.get(&label) == Some(&count) && predicted.get(&cluster) == Some(&count) {
            exact = exact.checked_add(amount).ok_or(Error::Integrity)?;
        }
    }
    Ok(Some(Score {
        correct_pairs,
        merged_pairs: predicted_pairs - correct_pairs,
        split_pairs: true_pairs - correct_pairs,
        precision: ratio(correct_pairs.into(), predicted_pairs.into()),
        recall: ratio(correct_pairs.into(), true_pairs.into()),
        exact_notional_share: ratio(exact, total),
    }))
}
