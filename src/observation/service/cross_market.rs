use crate::observation::entity::{
    cross_market::cross_market::{
        Comparison, MarketComparisonKind, MarketEvidence, MarketEvidenceQuality, MarketImpulse,
        MarketQuality, MarketSnapshot,
    },
    market_event::market_event::{MarketKind, MarketVenue, Side},
};
use rust_decimal::Decimal;
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
};

fn compatible(snapshot: &MarketSnapshot, base: &str) -> bool {
    if snapshot.base != base || snapshot.provider.is_empty() {
        return false;
    }
    match snapshot.primary {
        MarketVenue::Bybit | MarketVenue::Binance => {
            snapshot.market == MarketKind::LinearPerpetual
                && snapshot.quote == "USDT"
                && snapshot.symbol == format!("{base}USDT")
        }
        MarketVenue::Coinbase => {
            snapshot.market == MarketKind::Spot
                && snapshot.quote == "USD"
                && snapshot.symbol == format!("{base}-USD")
        }
        MarketVenue::Hyperliquid => {
            snapshot.market == MarketKind::Perpetual
                && snapshot.quote == "USD"
                && snapshot.symbol == base
        }
    }
}
fn valid_impulse(snapshot: &MarketSnapshot, cutoff: i64) -> Option<&MarketImpulse> {
    snapshot.impulse.as_ref().filter(|i| {
        !i.id.is_empty()
            && i.available_ms <= cutoff
            && i.available_ms <= snapshot.available_ms
            && i.occurred_ms <= snapshot.observed_ms
            && i.occurred_ms <= i.available_ms
            && i.side != Side::Unknown
            && i.percentile >= Decimal::new(999, 1)
            && i.percentile <= Decimal::from(100)
            && i.dominance > Decimal::new(5, 1)
            && i.dominance <= Decimal::ONE
    })
}
fn visible(snapshot: &MarketSnapshot, cutoff: i64) -> bool {
    snapshot.available_ms <= cutoff
        && snapshot.observed_ms <= cutoff
        && snapshot.observed_ms <= snapshot.available_ms
}
fn ready(snapshot: &MarketSnapshot, cutoff: i64) -> bool {
    visible(snapshot, cutoff)
        && snapshot.quality == MarketQuality::Ready
        && cutoff.saturating_sub(snapshot.observed_ms) <= 5000
}
pub fn compare(cutoff: i64, markets: &[MarketSnapshot]) -> Comparison {
    let mut result = Comparison {
        cutoff_ms: cutoff,
        target_id: None,
        base: None,
        kind: MarketComparisonKind::InsufficientData,
        independent_confirmations: 0,
        sources: Vec::new(),
    };
    let targets = markets
        .iter()
        .filter(|s| {
            s.primary == MarketVenue::Bybit
                && s.provider == "bybit"
                && matches!(s.base.as_str(), "BTC" | "ETH")
                && compatible(s, &s.base)
                && visible(s, cutoff)
        })
        .collect::<Vec<_>>();
    let bases = targets
        .iter()
        .map(|s| s.base.as_str())
        .collect::<HashSet<_>>();
    if bases.len() != 1 {
        return result;
    }
    let Some(target) = targets
        .iter()
        .max_by_key(|s| (s.observed_ms, s.available_ms))
        .copied()
        .filter(|s| ready(s, cutoff))
    else {
        return result;
    };
    let Some(impulse) = valid_impulse(target, cutoff) else {
        return result;
    };
    if targets.iter().any(|s| {
        s.observed_ms == target.observed_ms && s.available_ms == target.available_ms && *s != target
    }) {
        return result;
    }
    result.target_id = Some(impulse.id.clone());
    result.base = Some(target.base.clone());
    let mut confirmations = [false; 2];
    let mut divergent = false;
    for (index, venue) in [MarketVenue::Binance, MarketVenue::Coinbase]
        .into_iter()
        .enumerate()
    {
        let mut evidence = MarketEvidence {
            primary: venue,
            provider: None,
            market: None,
            quote: None,
            quality: MarketEvidenceQuality::Missing,
            age_ms: None,
            duplicate_providers: 0,
            full_preceding_coverage: false,
            impulse: None,
            lag_exchange_ms: None,
            lead_available_ms: None,
            preceding_250ms: false,
            preceding_1s: false,
            preceding_5s: false,
            ordering_uncertain: false,
            clock_uncertainty_ms: None,
        };
        let direct_provider = if venue == MarketVenue::Binance {
            "binance"
        } else {
            "coinbase"
        };
        let visible_sources = markets
            .iter()
            .filter(|s| s.primary == venue && compatible(s, &target.base) && visible(s, cutoff))
            .collect::<Vec<_>>();
        let providers = visible_sources
            .iter()
            .map(|s| s.provider.as_str())
            .collect::<HashSet<_>>();
        evidence.duplicate_providers = providers.len().saturating_sub(1);
        let Some(latest) = visible_sources
            .iter()
            .max_by_key(|s| {
                (
                    s.observed_ms,
                    s.available_ms,
                    s.provider == direct_provider,
                    Reverse(s.provider.as_str()),
                )
            })
            .copied()
        else {
            result.sources.push(evidence);
            continue;
        };
        evidence.provider = Some(latest.provider.clone());
        evidence.market = Some(latest.market);
        evidence.quote = Some(latest.quote.clone());
        evidence.age_ms = Some(cutoff.saturating_sub(latest.observed_ms));
        if visible_sources.iter().any(|s| {
            s.provider == latest.provider
                && s.observed_ms == latest.observed_ms
                && s.available_ms == latest.available_ms
                && *s != latest
        }) {
            evidence.quality = MarketEvidenceQuality::Conflict;
            result.sources.push(evidence);
            continue;
        }
        if !ready(latest, cutoff)
            || visible_sources
                .iter()
                .any(|s| s.observed_ms == latest.observed_ms && s.quality != MarketQuality::Ready)
        {
            evidence.quality = MarketEvidenceQuality::Unavailable;
            result.sources.push(evidence);
            continue;
        }
        let last_gap = visible_sources
            .iter()
            .filter(|s| s.quality != MarketQuality::Ready)
            .map(|s| s.available_ms)
            .max();
        let mut candidates = HashMap::<&str, (&MarketSnapshot, &MarketImpulse)>::new();
        let mut conflicting = false;
        for s in visible_sources
            .iter()
            .filter(|s| ready(s, cutoff) && last_gap.is_none_or(|gap| s.available_ms > gap))
        {
            let Some(i) = valid_impulse(s, cutoff) else {
                continue;
            };
            if i.occurred_ms > impulse.occurred_ms
                || impulse.occurred_ms.saturating_sub(i.occurred_ms) > 5000
            {
                continue;
            }
            if let Some((_, old)) = candidates.get(i.id.as_str())
                && (old.occurred_ms != i.occurred_ms
                    || old.side != i.side
                    || old.percentile != i.percentile
                    || old.mid_move_bps != i.mid_move_bps
                    || old.dominance != i.dominance)
            {
                conflicting = true;
                break;
            }
            if candidates
                .get(i.id.as_str())
                .is_none_or(|(old_source, old)| {
                    i.available_ms < old.available_ms
                        || (i.available_ms == old.available_ms
                            && (s.provider == direct_provider, Reverse(s.provider.as_str()))
                                > (
                                    old_source.provider == direct_provider,
                                    Reverse(old_source.provider.as_str()),
                                ))
                })
            {
                candidates.insert(&i.id, (s, i));
            }
        }
        if conflicting {
            evidence.quality = MarketEvidenceQuality::Conflict;
            result.sources.push(evidence);
            continue;
        }
        evidence.quality = MarketEvidenceQuality::Ready;
        evidence.full_preceding_coverage = latest
            .coverage_from_ms
            .zip(latest.coverage_until_ms)
            .is_some_and(|(from, until)| {
                from <= impulse.occurred_ms.saturating_sub(5000)
                    && until >= impulse.occurred_ms
                    && until <= latest.available_ms
                    && from <= until
            })
            && last_gap.is_none_or(|gap| gap < impulse.occurred_ms.saturating_sub(5000));

        if let Some((source, i)) = candidates
            .values()
            .max_by(|(_, a), (_, b)| a.occurred_ms.cmp(&b.occurred_ms).then(a.id.cmp(&b.id)))
            .copied()
        {
            if candidates
                .values()
                .any(|(_, other)| other.occurred_ms == i.occurred_ms && other.side != i.side)
            {
                evidence.quality = MarketEvidenceQuality::Conflict;
                result.sources.push(evidence);
                continue;
            }
            let lag = impulse.occurred_ms.saturating_sub(i.occurred_ms);
            let uncertainty = target
                .clock_uncertainty_ms
                .saturating_add(source.clock_uncertainty_ms);
            evidence.provider = Some(source.provider.clone());
            evidence.impulse = Some(i.clone());
            evidence.lag_exchange_ms = Some(lag);
            evidence.lead_available_ms = Some(impulse.available_ms.saturating_sub(i.available_ms));
            evidence.preceding_250ms = lag <= 250;
            evidence.preceding_1s = lag <= 1000;
            evidence.preceding_5s = lag <= 5000;
            evidence.ordering_uncertain = (lag as u64) <= uncertainty;
            evidence.clock_uncertainty_ms = Some(uncertainty);
            if i.side == impulse.side {
                confirmations[index] = true;
            } else {
                divergent = true;
            }
        }
        result.sources.push(evidence);
    }
    result.independent_confirmations = confirmations.iter().filter(|&&confirmed| confirmed).count();
    result.kind = if divergent {
        MarketComparisonKind::Divergent
    } else {
        match confirmations {
            [true, true] => MarketComparisonKind::DerivativesAndSpot,
            [true, false] => MarketComparisonKind::DerivativesAligned,
            [false, true] => MarketComparisonKind::SpotConfirmed,
            [false, false]
                if result.sources.iter().all(|s| {
                    s.quality == MarketEvidenceQuality::Ready && s.full_preceding_coverage
                }) =>
            {
                MarketComparisonKind::Local
            }
            _ => MarketComparisonKind::InsufficientData,
        }
    };
    result
}
