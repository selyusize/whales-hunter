use crate::{
    Error,
    observation::entity::market_event::market_event::{
        MarketData, MarketEvent, MarketKind, MarketVenue, Side,
    },
};
use rust_decimal::Decimal;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use time::OffsetDateTime;

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Stream {
    pub venue: MarketVenue,
    pub provider_id: MarketVenue,
    pub market: MarketKind,
    #[serde(with = "time::serde::rfc3339")]
    pub first_received_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub last_received_at: OffsetDateTime,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    pub trades: usize,
    pub active_seconds: usize,
    pub undirected: usize,
    pub net_qty: Decimal,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Coverage {
    #[serde(with = "time::serde::rfc3339")]
    pub start: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub end: OffsetDateTime,
    pub seconds: i64,
    pub streams: Vec<Stream>,
}

// Секунды с исполнениями в пересечении интервалов приёма четырёх лент.
// Отсутствие сделок за секунду само по себе не доказывает разрыв.
pub fn compare<'a>(
    events: impl Iterator<Item = Result<&'a MarketEvent, Option<MarketVenue>>> + Clone,
) -> Result<Option<Coverage>, Error> {
    let mut sessions = HashMap::new();
    let mut streams = BTreeMap::new();
    for entry in events.clone() {
        // Отчёт описывает только один непрерывный интервал на площадку.
        let Ok(e) = entry else { return Ok(None) };
        let Some(received) = e.received_at else {
            return Ok(None);
        };
        if *sessions.entry(e.venue).or_insert(e.session_id) != e.session_id {
            return Ok(None);
        }
        let (row, _) = streams
            .entry((e.venue, e.symbol.as_str()))
            .or_insert_with(|| {
                (
                    Stream {
                        venue: e.venue,
                        provider_id: e.provider_id,
                        market: e.market,
                        first_received_at: received,
                        last_received_at: received,
                        symbol: e.symbol.clone(),
                        base: e.base.clone(),
                        quote: e.quote.clone(),
                        trades: 0,
                        active_seconds: 0,
                        undirected: 0,
                        net_qty: Decimal::ZERO,
                    },
                    HashSet::new(),
                )
            });
        if row.provider_id != e.provider_id
            || row.market != e.market
            || row.base != e.base
            || row.quote != e.quote
        {
            return Ok(None);
        }
        row.first_received_at = row.first_received_at.min(received);
        row.last_received_at = row.last_received_at.max(received);
    }
    if sessions.len() != 4 {
        return Ok(None);
    }
    let start = streams
        .values()
        .map(|(row, _)| row.first_received_at)
        .max()
        .ok_or(Error::Integrity)?;
    let end = streams
        .values()
        .map(|(row, _)| row.last_received_at)
        .min()
        .ok_or(Error::Integrity)?;
    if start > end {
        return Ok(None);
    }
    for e in events.flatten() {
        let (Some(at), MarketData::Trade(t)) = (e.received_at, &e.data) else {
            continue;
        };
        if !(start..=end).contains(&at) {
            continue;
        }
        let (row, seconds) = streams
            .get_mut(&(e.venue, e.symbol.as_str()))
            .ok_or(Error::Integrity)?;
        row.trades += 1;
        seconds.insert(at.unix_timestamp());
        row.active_seconds = seconds.len();
        row.net_qty = match t.side {
            Side::Buy => row.net_qty.checked_add(t.qty),
            Side::Sell => row.net_qty.checked_sub(t.qty),
            Side::Unknown => {
                row.undirected += 1;
                continue;
            }
        }
        .ok_or(Error::Integrity)?;
    }
    Ok(Some(Coverage {
        start,
        end,
        seconds: end.unix_timestamp() - start.unix_timestamp() + 1,
        streams: streams.into_values().map(|(row, _)| row).collect(),
    }))
}
