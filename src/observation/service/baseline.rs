use crate::{
    Error,
    observation::entity::{
        instrument::instrument::InstrumentKey,
        profile::profile::{BaselineSample, Profile},
    },
};
use rust_decimal::Decimal;
use std::collections::HashSet;

pub const QUANTILE_PER_MILLE: usize = 999;
const DAY_MS: i64 = 86_400_000;

pub fn percentile(mut values: Vec<Decimal>) -> Result<Decimal, Error> {
    let rank = values
        .len()
        .checked_mul(QUANTILE_PER_MILLE)
        .ok_or(Error::Integrity)?
        .div_ceil(1000);
    let index = rank.checked_sub(1).ok_or(Error::Integrity)?;
    Ok(*values.select_nth_unstable(index).1)
}

pub fn threshold(history: &[Decimal]) -> Option<Decimal> {
    if history.iter().any(|value| *value < Decimal::ZERO) {
        return None;
    }
    percentile(history.to_vec())
        .ok()
        .filter(|value| *value > Decimal::ZERO)
}

pub fn profile(
    key: InstrumentKey,
    trained_until_ms: i64,
    step_ms: i64,
    available_at_ms: i64,
    samples: &[BaselineSample],
) -> Result<Profile, Error> {
    if trained_until_ms.rem_euclid(DAY_MS) != 0
        || !matches!(step_ms, 100 | 1000)
        || available_at_ms < trained_until_ms
    {
        return Err(Error::Config(
            "Нужны предыдущие сутки UTC и шаг 100 или 1000 мс".into(),
        ));
    }
    let start = trained_until_ms
        .checked_sub(DAY_MS)
        .ok_or(Error::Integrity)?;
    let end = trained_until_ms.checked_sub(1000).ok_or(Error::Integrity)?;
    let expected = ((DAY_MS - 1000) / step_ms + 1) as usize;
    let mut seen = HashSet::new();
    for sample in samples {
        if !(start..=end).contains(&sample.start_ms)
            || sample.start_ms.rem_euclid(step_ms) != 0
            || sample.largest < Decimal::ZERO
            || !seen.insert(sample.start_ms)
        {
            return Err(Error::Config(
                "Некорректная или повторная строка baseline".into(),
            ));
        }
    }
    let covered = samples.len().saturating_mul(100) >= expected.saturating_mul(99);
    Ok(Profile {
        key,
        duration_ms: 1000,
        step_ms,
        available_at_ms,
        trained_until_ms,
        single: covered
            .then(|| {
                threshold(
                    &samples
                        .iter()
                        .map(|sample| sample.largest)
                        .collect::<Vec<_>>(),
                )
            })
            .flatten(),
        net: covered
            .then(|| {
                threshold(
                    &samples
                        .iter()
                        .map(|sample| sample.net.abs())
                        .collect::<Vec<_>>(),
                )
            })
            .flatten(),
    })
}

#[derive(serde::Serialize)]
pub struct WindowBaseline {
    pub covered_windows: usize,
    pub single: Option<Decimal>,
    pub net: Option<Decimal>,
}

// Для прежнего пилота без манифеста возвращаем экспериментальные пороги
// отдельно от порогов, рассчитанных по подтверждённым окнам.
pub fn window_thresholds(
    windows: impl Iterator<Item = (Decimal, Decimal)>,
    expected: usize,
    verified: bool,
) -> Result<(WindowBaseline, [Decimal; 2]), Error> {
    let (single, net): (Vec<_>, Vec<_>) = windows.map(|(a, b)| (a, b.abs())).unzip();
    let covered_windows = if verified { single.len() } else { 0 };
    let thresholds = if verified && covered_windows * 100 < expected * 99 {
        [Decimal::ZERO; 2]
    } else {
        [percentile(single)?, percentile(net)?]
    };
    Ok((
        WindowBaseline {
            covered_windows,
            single: (verified && thresholds[0] > Decimal::ZERO).then_some(thresholds[0]),
            net: (verified && thresholds[1] > Decimal::ZERO).then_some(thresholds[1]),
        },
        thresholds,
    ))
}
