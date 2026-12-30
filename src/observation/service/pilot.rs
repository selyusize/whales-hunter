use crate::{
    Error,
    observation::entity::{market_event::market_event::Side, window::window::FlowTotals},
};
use rust_decimal::Decimal;
use serde::Serialize;

pub const LARGE: Decimal = Decimal::from_parts(100_000, 0, 0, false, 0);
pub const COOLDOWN: usize = 30;
pub const MOVE_BPS: u32 = 5;
pub const HORIZON: usize = 6;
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
    pub outcomes: Option<Outcomes>,
}

pub fn summarize(
    seconds: &mut [FlowTotals],
    previous: Option<[Decimal; 2]>,
    known: &[bool],
) -> Result<Summary, Error> {
    let mut qualifying = 0;
    let mut missed = 0;
    let mut last = None;
    for (second, &covered) in seconds.iter_mut().zip(known) {
        if !covered {
            last = None;
            continue;
        }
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
    let mut outcomes = None;
    if let Some([a, b]) = previous {
        let mut result = Outcomes::default();
        result.single.threshold = a;
        result.net.threshold = b;
        let mut next_single = 0;
        let mut next_net = 0;
        for (j, window) in seconds.windows(HORIZON + 1).enumerate() {
            if !known[j..=j + HORIZON].iter().all(|v| *v) {
                continue;
            }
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
                if j < *next
                    || method.threshold <= Decimal::ZERO
                    || value.is_zero()
                    || value < method.threshold
                {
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
        outcomes,
    })
}
