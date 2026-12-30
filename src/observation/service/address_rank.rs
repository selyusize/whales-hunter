use crate::{
    Error,
    observation::entity::{
        address_rank::address_rank::{AddressVolume, RankReport, SelectedAddress},
        market_event::market_event::{
            Execution, MarketData, MarketEvent, MarketKind, MarketVenue, Side,
        },
    },
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};

pub fn rank(
    cutoff_ms: i64,
    source_complete: bool,
    events: Vec<MarketEvent>,
) -> Result<RankReport, Error> {
    let mut report = RankReport {
        cutoff_ms,
        ready: false,
        reason: None,
        unique_trades: 0,
        venue_notional: Decimal::ZERO,
        selected: Vec::new(),
    };
    if !source_complete {
        report.reason = Some("Нет подтверждения покрытия предыдущих суток".into());
        return Ok(report);
    }
    let from = cutoff_ms.checked_sub(86_400_000).ok_or(Error::Integrity)?;
    let mut seen = HashMap::new();
    let mut volumes = BTreeMap::<String, AddressVolume>::new();
    for event in events {
        if event.venue != MarketVenue::Hyperliquid
            || event.provider_id != MarketVenue::Hyperliquid
            || event.market != MarketKind::Perpetual
            || event.quote != "USD"
            || !matches!(event.symbol.as_str(), "BTC" | "ETH")
            || event.base != event.symbol
        {
            continue;
        }
        let MarketData::Trade(mut trade) = event.data else {
            continue;
        };
        if !(from..cutoff_ms).contains(&trade.executed_at_ms) {
            continue;
        }
        let Some(available) = event
            .received_at
            .and_then(|ts| i64::try_from(ts.unix_timestamp_nanos().div_euclid(1_000_000)).ok())
        else {
            report.reason = Some("Неизвестно время получения исполнения".into());
            return Ok(report);
        };
        if available > cutoff_ms {
            continue;
        }
        let Execution::OnChain { users, .. } = &mut trade.execution else {
            report.reason = Some("Отсутствуют стороны публичного исполнения".into());
            return Ok(report);
        };
        for address in users.iter_mut() {
            *address = address.to_ascii_lowercase();
        }
        if users.iter().any(|a| {
            a.len() != 42 || !a.starts_with("0x") || !a[2..].bytes().all(|b| b.is_ascii_hexdigit())
        }) || trade.id.is_empty()
            || trade.qty <= Decimal::ZERO
            || trade.price <= Decimal::ZERO
        {
            report.reason = Some("Некорректная запись исполнения".into());
            return Ok(report);
        }
        let addresses = users.clone();
        let symbol = event.symbol;
        let key = (symbol.clone(), trade.executed_at_ms, trade.id.clone());
        if let Some(first) = seen.get(&key) {
            if first != &trade {
                report.reason = Some("Конфликт публичного идентификатора".into());
                return Ok(report);
            }
            continue;
        }
        let amount = trade
            .price
            .checked_mul(trade.qty)
            .filter(|n| n.scale() == trade.price.scale() + trade.qty.scale())
            .ok_or(Error::Integrity)?;
        report.venue_notional = report
            .venue_notional
            .checked_add(amount)
            .filter(|n| n.scale() == report.venue_notional.scale().max(amount.scale()))
            .ok_or(Error::Integrity)?;
        let qty = trade.qty;
        let aggressor = trade.side;
        seen.insert(key, trade);
        for (index, address) in addresses.into_iter().enumerate() {
            let v = volumes.entry(address).or_default();
            let side = if index == 0 {
                &mut v.buy_usd
            } else {
                &mut v.sell_usd
            };
            *side = side
                .checked_add(amount)
                .filter(|n| n.scale() == side.scale().max(amount.scale()))
                .ok_or(Error::Integrity)?;
            let instrument = v.instruments.entry(symbol.clone()).or_default();
            let base_qty = if index == 0 {
                &mut instrument.buy_qty
            } else {
                &mut instrument.sell_qty
            };
            *base_qty = base_qty
                .checked_add(qty)
                .filter(|n| n.scale() == base_qty.scale().max(qty.scale()))
                .ok_or(Error::Integrity)?;
            instrument.gross_usd = instrument
                .gross_usd
                .checked_add(amount)
                .filter(|n| n.scale() == instrument.gross_usd.scale().max(amount.scale()))
                .ok_or(Error::Integrity)?;
            match aggressor {
                Side::Unknown => instrument.passive_usd = None,
                Side::Buy if index == 1 => {
                    if let Some(passive) = instrument.passive_usd {
                        instrument.passive_usd = Some(
                            passive
                                .checked_add(amount)
                                .filter(|n| n.scale() == passive.scale().max(amount.scale()))
                                .ok_or(Error::Integrity)?,
                        );
                    }
                }
                Side::Sell if index == 0 => {
                    if let Some(passive) = instrument.passive_usd {
                        instrument.passive_usd = Some(
                            passive
                                .checked_add(amount)
                                .filter(|n| n.scale() == passive.scale().max(amount.scale()))
                                .ok_or(Error::Integrity)?,
                        );
                    }
                }
                _ => {}
            }
        }
    }
    if seen.is_empty() {
        report.reason = Some("Нет доступных исполнений для ранжирования".into());
        return Ok(report);
    }
    for value in volumes.values_mut() {
        for instrument in value.instruments.values_mut() {
            instrument.passive_share = instrument
                .passive_usd
                .and_then(|passive| passive.checked_div(instrument.gross_usd));
            instrument.net_qty = instrument
                .buy_qty
                .checked_sub(instrument.sell_qty)
                .filter(|n| {
                    n.scale() == instrument.buy_qty.scale().max(instrument.sell_qty.scale())
                })
                .ok_or(Error::Integrity)?;
        }
        value.gross_usd = value
            .buy_usd
            .checked_add(value.sell_usd)
            .filter(|n| n.scale() == value.buy_usd.scale().max(value.sell_usd.scale()))
            .ok_or(Error::Integrity)?;
        value.net_usd = value
            .buy_usd
            .checked_sub(value.sell_usd)
            .filter(|n| n.scale() == value.buy_usd.scale().max(value.sell_usd.scale()))
            .ok_or(Error::Integrity)?;
    }
    let mut net = volumes.iter().collect::<Vec<_>>();
    let mut gross = net.clone();
    net.sort_by(|(a, av), (b, bv)| bv.net_usd.abs().cmp(&av.net_usd.abs()).then(a.cmp(b)));
    gross.sort_by(|(a, av), (b, bv)| bv.gross_usd.cmp(&av.gross_usd).then(a.cmp(b)));
    let mut picked = HashSet::new();
    for (group, items, limit) in [
        ("net", &net, 4usize),
        ("gross", &gross, 8usize),
        ("net", &net, 8usize),
    ] {
        for (address, volume) in items {
            if report.selected.len() >= limit {
                break;
            }
            if !picked.insert(*address) {
                continue;
            }
            report.selected.push(SelectedAddress {
                account_ref: format!("hl-{}", hex::encode(Sha256::digest(address.as_bytes()))),
                public_address: (*address).clone(),
                volume: (*volume).clone(),
                selection: group,
            });
        }
    }
    report.unique_trades = seen.len();
    report.ready = true;
    Ok(report)
}
