use crate::{Error, observation::entity::window::window::FlowTotals};
use rust_decimal::Decimal;
use serde::Serialize;

#[derive(Clone, Copy)]
pub struct Metrics {
    pub known: bool,
    pub largest: Decimal,
    pub net: Decimal,
}

pub fn windows(buckets: &[FlowTotals], known: &[bool]) -> Result<Vec<Metrics>, Error> {
    buckets
        .windows(10)
        .enumerate()
        .map(|(index, window)| {
            if !known[index / 10] || !known[index.div_ceil(10)] {
                return Ok(Metrics {
                    known: false,
                    largest: Decimal::ZERO,
                    net: Decimal::ZERO,
                });
            }
            let mut buy = Decimal::ZERO;
            let mut sell = Decimal::ZERO;
            let mut largest = Decimal::ZERO;
            for bucket in window {
                buy = buy
                    .checked_add(bucket.buy)
                    .filter(|value| value.scale() == buy.scale().max(bucket.buy.scale()))
                    .ok_or(Error::Integrity)?;
                sell = sell
                    .checked_add(bucket.sell)
                    .filter(|value| value.scale() == sell.scale().max(bucket.sell.scale()))
                    .ok_or(Error::Integrity)?;
                largest = largest.max(bucket.largest);
            }
            let net = buy
                .checked_sub(sell)
                .filter(|value| value.scale() == buy.scale().max(sell.scale()))
                .ok_or(Error::Integrity)?;
            Ok(Metrics {
                known: true,
                largest,
                net,
            })
        })
        .collect()
}

#[derive(Default, Serialize)]
pub struct Counts {
    pub threshold: Option<Decimal>,
    pub raw_windows: usize,
    pub episodes: usize,
    pub repeated_windows: usize,
    pub first_window_end_ms: Option<usize>,
}

#[derive(Serialize)]
pub struct Comparison {
    pub step_ms: usize,
    pub single: Counts,
    pub net: Counts,
}

pub fn compare(
    metrics: impl Iterator<Item = Metrics>,
    step_ms: usize,
    thresholds: [Decimal; 2],
    cooldown_ms: usize,
) -> Comparison {
    let mut result = Comparison {
        step_ms,
        single: Counts {
            threshold: Some(thresholds[0]).filter(|v| *v > Decimal::ZERO),
            ..Counts::default()
        },
        net: Counts {
            threshold: Some(thresholds[1]).filter(|v| *v > Decimal::ZERO),
            ..Counts::default()
        },
    };
    let mut next_single = 0;
    let mut next_net = 0;
    for (index, window) in metrics.enumerate() {
        if !window.known {
            continue;
        }
        let start = index * step_ms;
        for (counts, next, value) in [
            (&mut result.single, &mut next_single, window.largest),
            (&mut result.net, &mut next_net, window.net.abs()),
        ] {
            if !counts.threshold.is_some_and(|threshold| value >= threshold) {
                continue;
            }
            counts.raw_windows += 1;
            if start < *next {
                counts.repeated_windows += 1;
                continue;
            }
            *next = start + cooldown_ms;
            counts.episodes += 1;
            counts.first_window_end_ms.get_or_insert(start + 1000);
        }
    }
    result
}
