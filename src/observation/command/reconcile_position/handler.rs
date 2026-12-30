use super::command::Command;
use crate::{
    Error,
    observation::{
        entity::{
            market_event::market_event::{MarketKind, MarketVenue, Side},
            position::position::{EvidenceRef, EvidenceSource, PositionQuality, PositionReport},
        },
        service::position,
    },
};
use rust_decimal::Decimal;
use std::collections::BTreeMap;

pub struct Handler;
impl Handler {
    pub fn handle(&self, command: Command) -> Result<PositionReport, Error> {
        if command.account_ref.is_empty()
            || command.account_ref.starts_with("0x")
            || command.key.venue != MarketVenue::Hyperliquid
            || command.key.market != MarketKind::Perpetual
            || !matches!(command.key.symbol.as_str(), "BTC" | "ETH")
            || command.fills.len() > 100_000
        {
            return Err(Error::Config("Некорректный адресный сценарий".into()));
        }
        let mut report = PositionReport {
            key: command.key,
            account_ref: command.account_ref,
            cutoff_ms: command.cutoff_ms,
            observed_ms: None,
            available_ms: None,
            quality: PositionQuality::Unknown,
            change: None,
            confirmed: None,
            unique_fills: 0,
            duplicates: 0,
            evidence_refs: Vec::new(),
            reason: None,
        };
        let Some((before, after)) = command.before.zip(command.after).filter(|(before, after)| {
            before.observed_ms < after.observed_ms
                && before.available_ms >= before.observed_ms
                && after.available_ms >= after.observed_ms
                && before.available_ms <= command.cutoff_ms
                && after.available_ms <= command.cutoff_ms
        }) else {
            report.reason = Some("Нет двух доступных упорядоченных снимков позиции".into());
            return Ok(report);
        };
        report.change = Some(position::classify(before.qty, after.qty));
        report.observed_ms = Some(after.observed_ms);
        report.available_ms = Some(before.available_ms.max(after.available_ms));
        if !command.source_complete {
            report.quality = PositionQuality::SnapshotOnly;
            report.reason = Some("Непрерывность исполнений не подтверждена".into());
            return Ok(report);
        }
        report.quality = PositionQuality::Unreconciled;
        let mut seen = BTreeMap::<(i64, String), _>::new();
        for fill in command.fills {
            if fill.available_ms > command.cutoff_ms
                || fill.executed_ms <= before.observed_ms
                || fill.executed_ms > after.observed_ms
            {
                continue;
            }
            if fill.account_ref != report.account_ref
                || fill.key != report.key
                || fill.id.is_empty()
                || fill.qty <= Decimal::ZERO
                || fill.price <= Decimal::ZERO
                || fill.side == Side::Unknown
                || fill.available_ms < fill.executed_ms
                || (fill.source == EvidenceSource::PublicTrade && fill.start_position.is_some())
            {
                report.reason = Some("Некорректное исполнение или другой инструмент/адрес".into());
                return Ok(report);
            }
            let identity = (fill.executed_ms, fill.id.clone());
            match seen.entry(identity) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let source = fill.source;
                    entry.insert((fill, vec![source]));
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let (first, sources) = entry.get_mut();
                    if first.side != fill.side
                        || first.qty != fill.qty
                        || first.price != fill.price
                        || first
                            .start_position
                            .zip(fill.start_position)
                            .is_some_and(|(a, b)| a != b)
                    {
                        report.reason = Some("Противоречащие сведения об одном исполнении".into());
                        return Ok(report);
                    }
                    report.duplicates += 1;
                    first.start_position = first.start_position.or(fill.start_position);
                    first.available_ms = first.available_ms.max(fill.available_ms);
                    if !sources.contains(&fill.source) {
                        sources.push(fill.source);
                    }
                }
            }
        }
        report.unique_fills = seen.len();
        let mut qty = before.qty;
        let mut timestamps = BTreeMap::new();
        for (at, _) in seen.keys() {
            *timestamps.entry(*at).or_insert(0usize) += 1;
        }
        for ((at, id), (fill, mut sources)) in seen {
            if fill.start_position.is_some_and(|start| start != qty)
                || (fill.start_position.is_some()
                    && timestamps.get(&at).is_some_and(|count| *count > 1))
            {
                report.reason =
                    Some("startPosition не совпал или порядок исполнений неоднозначен".into());
                return Ok(report);
            }
            let signed = if fill.side == Side::Buy {
                fill.qty
            } else {
                -fill.qty
            };
            let Some(after_qty) = qty
                .checked_add(signed)
                .filter(|n| n.scale() == qty.scale().max(signed.scale()))
            else {
                report.reason = Some("Ошибка точного сложения позиции".into());
                return Ok(report);
            };
            qty = after_qty;
            sources.sort_by_key(|s| match s {
                EvidenceSource::PublicTrade => 0,
                EvidenceSource::UserFills => 1,
            });
            report.evidence_refs.push(EvidenceRef {
                id,
                executed_ms: at,
                available_ms: fill.available_ms,
                sources,
            });
        }
        if qty != after.qty {
            report.reason = Some("Сумма исполнений не совпала с конечным снимком".into());
            return Ok(report);
        }
        report.available_ms = report.available_ms.map(|at| {
            report
                .evidence_refs
                .iter()
                .map(|reference| reference.available_ms)
                .fold(at, i64::max)
        });
        report.quality = PositionQuality::Reconciled;
        report.confirmed = report.change.clone();
        Ok(report)
    }
}
