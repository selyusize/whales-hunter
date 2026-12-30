use crate::observation::entity::{
    market_event::market_event::{MarketData, MarketEvent, Trade},
    recent_trade::recent_trade::{RecentTrade, RecentWindow, ReconcileReport, ReconcileStatus},
};
use std::collections::{HashMap, HashSet};

fn trade(event: &MarketEvent) -> Option<&Trade> {
    match &event.data {
        MarketData::Trade(trade) => Some(trade),
        _ => None,
    }
}

fn matches_row(event: &MarketEvent, row: &RecentTrade) -> bool {
    trade(event).is_some_and(|known| {
        known.id == row.trade.id
            && known.price == row.trade.price
            && known.qty == row.trade.qty
            && known.side == row.trade.side
            && known.executed_at_ms == row.trade.executed_at_ms
            && known
                .block_trade
                .is_none_or(|value| Some(value) == row.trade.block_trade)
            && event
                .exchange_sequence
                .is_none_or(|seq| seq == row.exchange_sequence)
    })
}

fn order(row: &RecentTrade) -> (i64, u64) {
    (row.trade.executed_at_ms, row.exchange_sequence)
}

pub fn compare(
    before_id: &str,
    after_id: &str,
    observed: &[MarketEvent],
    mut recent: RecentWindow,
    ws_gap_observed: bool,
) -> ReconcileReport {
    let mut report = ReconcileReport {
        symbol: recent.symbol.clone(),
        before_id: before_id.into(),
        after_id: after_id.into(),
        status: ReconcileStatus::MissingBoundary,
        ws_gap_observed,
        completeness_proven: false,
        response_time_ms: recent.response_time_ms,
        response_sha256: recent.sha256,
        source: "bybit_recent_rest",
        returned_rows: recent.rows.len(),
        matched_rows: 0,
        candidates: Vec::new(),
        reason: String::new(),
    };
    let mut known = HashMap::new();
    for event in observed {
        let Some(trade) = trade(event) else {
            continue;
        };
        if let Some((previous, sequence)) =
            known.insert(trade.id.as_str(), (trade, event.exchange_sequence))
            && (previous != trade || sequence != event.exchange_sequence)
        {
            report.status = ReconcileStatus::ConflictingTrade;
            report.reason = format!("Противоречивый WS ID {}", trade.id);
            return report;
        }
    }
    let before = observed
        .iter()
        .position(|event| trade(event).is_some_and(|t| t.id == before_id));
    let after = observed
        .iter()
        .position(|event| trade(event).is_some_and(|t| t.id == after_id));
    let (Some(before), Some(after)) = (before, after) else {
        report.reason = "Обе границы должны присутствовать в проверенном WS-архиве".into();
        return report;
    };
    if before >= after {
        report.status = ReconcileStatus::InconsistentWindow;
        report.reason = "Неверный порядок границ WS".into();
        return report;
    }
    let mut ids = HashSet::new();
    if recent
        .rows
        .iter()
        .any(|row| !ids.insert(row.trade.id.as_str()))
    {
        report.status = ReconcileStatus::ConflictingTrade;
        report.reason = "REST содержит повтор ID".into();
        return report;
    }
    let asc = recent
        .rows
        .windows(2)
        .all(|pair| order(&pair[0]) <= order(&pair[1]));
    let desc = recent
        .rows
        .windows(2)
        .all(|pair| order(&pair[0]) >= order(&pair[1]));
    if !asc && !desc {
        report.status = ReconcileStatus::AmbiguousOrder;
        report.reason = "REST-окно не имеет однозначного направления по времени/seq".into();
        return report;
    }
    if desc && !asc {
        recent.rows.reverse();
    }
    let first = recent.rows.iter().position(|row| row.trade.id == before_id);
    let last = recent.rows.iter().position(|row| row.trade.id == after_id);
    let (Some(first), Some(last)) = (first, last) else {
        report.reason = "Одна из границ не попала в REST-окно; пропуск не восстановлен".into();
        return report;
    };
    if !matches_row(&observed[before], &recent.rows[first])
        || !matches_row(&observed[after], &recent.rows[last])
    {
        report.status = ReconcileStatus::ConflictingTrade;
        report.reason = "REST и WS расходятся на известной границе".into();
        return report;
    }
    if first >= last {
        report.status = ReconcileStatus::InconsistentWindow;
        report.reason = "Порядок границ REST не совпадает с WS".into();
        return report;
    }
    if [first, last].into_iter().any(|index| {
        (index > 0 && order(&recent.rows[index - 1]) == order(&recent.rows[index]))
            || recent
                .rows
                .get(index + 1)
                .is_some_and(|row| order(row) == order(&recent.rows[index]))
    }) {
        report.status = ReconcileStatus::AmbiguousOrder;
        report.reason = "Граница делит группу одинакового времени и seq".into();
        return report;
    }
    let bounded = &recent.rows[first..=last];
    let by_id: HashMap<_, _> = bounded
        .iter()
        .map(|row| (row.trade.id.as_str(), row))
        .collect();
    for event in &observed[before..=after] {
        let Some(known) = trade(event) else {
            continue;
        };
        let Some(row) = by_id.get(known.id.as_str()) else {
            report.status = ReconcileStatus::InconsistentWindow;
            report.reason = format!("В REST-окне отсутствует известный WS ID {}", known.id);
            return report;
        };
        if !matches_row(event, row) {
            report.status = ReconcileStatus::ConflictingTrade;
            report.reason = format!("REST и WS расходятся по ID {}", known.id);
            return report;
        }
    }
    let observed_by_id: HashMap<_, _> = observed
        .iter()
        .filter_map(|event| trade(event).map(|trade| (trade.id.as_str(), event)))
        .collect();
    let mut candidates = Vec::new();
    for row in bounded {
        if let Some(event) = observed_by_id.get(row.trade.id.as_str()) {
            if !matches_row(event, row) {
                report.status = ReconcileStatus::ConflictingTrade;
                report.reason = format!("REST и WS расходятся по ID {}", row.trade.id);
                return report;
            }
            report.matched_rows += 1;
        } else {
            candidates.push(row.clone());
        }
    }
    report.candidates = candidates;
    report.status = ReconcileStatus::AnchorsMatched;
    report.reason="Границы и наблюдавшиеся сделки совпали; REST-кандидаты не доказывают полноту биржевой ленты".into();
    report
}
