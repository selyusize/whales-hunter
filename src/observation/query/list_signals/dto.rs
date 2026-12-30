use crate::observation::{
    entity::subscription::subscription::Principal,
    error::HistoryError,
    port::history::{ObservationDto, Position, observation_id},
};
use serde::{Deserialize, Serialize};

#[derive(Serialize)]
pub struct Page {
    pub items: Vec<ObservationDto>,
    pub next_cursor: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    owner: String,
    shadow: bool,
    symbol: String,
    occurred_micros: i64,
    id: String,
}

pub(crate) fn decode_cursor(
    raw: &str,
    principal: &Principal,
    symbol: &str,
) -> Result<Position, HistoryError> {
    if raw.is_empty() || raw.len() > 2048 {
        return Err(HistoryError::Invalid);
    }
    let bytes = hex::decode(raw).map_err(|_| HistoryError::Invalid)?;
    let value: Cursor = serde_json::from_slice(&bytes).map_err(|_| HistoryError::Invalid)?;
    if value.owner != principal.owner()
        || value.shadow != principal.shadow_allowed()
        || value.symbol != symbol
        || !observation_id(&value.id)
        || time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(value.occurred_micros) * 1000)
            .is_err()
    {
        return Err(HistoryError::Invalid);
    }
    Ok(Position {
        occurred_micros: value.occurred_micros,
        id: value.id,
    })
}

pub(crate) fn encode_cursor(
    position: Position,
    principal: &Principal,
    symbol: &str,
) -> Result<String, HistoryError> {
    serde_json::to_vec(&Cursor {
        owner: principal.owner().into(),
        shadow: principal.shadow_allowed(),
        symbol: symbol.into(),
        occurred_micros: position.occurred_micros,
        id: position.id,
    })
    .map(hex::encode)
    .map_err(|e| HistoryError::Corrupt(e.to_string()))
}
