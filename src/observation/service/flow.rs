use crate::observation::entity::{
    market_event::market_event::Side,
    profile::profile::Profile,
    signal::signal::{Detector, Signal},
    window::window::Window,
};
use rust_decimal::Decimal;

pub fn detect(window: &Window, profile: &Profile) -> Vec<Signal> {
    if !window.complete()
        || !window.pressure_known()
        || profile.key != *window.key()
        || profile.duration_ms != window.duration_ms()
        || profile.step_ms != window.step_ms()
        || profile.available_at_ms < profile.trained_until_ms
        || profile.available_at_ms > window.start_ms()
        || profile.trained_until_ms > window.start_ms()
        || window.start_ms() >= profile.trained_until_ms.saturating_add(86_400_000)
    {
        return Vec::new();
    }
    let Some(available_at_ms) = window.closed_at_ms() else {
        return Vec::new();
    };
    let totals = window.totals();
    let mut signals = Vec::new();
    if let (Some(threshold), Some(side)) = (profile.single, totals.largest_side)
        && threshold > Decimal::ZERO
        && totals.largest >= threshold
    {
        signals.push(Signal {
            detector: Detector::Single,
            side,
            amount: totals.largest,
            threshold,
            window_start_ms: window.start_ms(),
            available_at_ms,
            trade_id: totals.largest_id.clone(),
        });
    }
    let net = totals.net();
    if let Some(threshold) = profile.net
        && threshold > Decimal::ZERO
        && net.abs() >= threshold
    {
        signals.push(Signal {
            detector: Detector::Net,
            side: if net > Decimal::ZERO {
                Side::Buy
            } else {
                Side::Sell
            },
            amount: net.abs(),
            threshold,
            window_start_ms: window.start_ms(),
            available_at_ms,
            trade_id: None,
        });
    }
    signals
}
