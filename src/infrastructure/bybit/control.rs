use super::socket::{CHANNELS, subscription_message};
use crate::{
    Error,
    observation::entity::{
        instrument_key::instrument_key::InstrumentKey,
        market_event::market_event::{MarketKind, MarketVenue},
        subscription::application::{Operation, Request},
    },
};
use serde_json::Value;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use uuid::Uuid;

pub(crate) const ARCHIVE_ADAPTER_SUFFIX: &str = "-dynamic-subscription-v1";

const ACK_WAIT: Duration = Duration::from_secs(5);
const REQUEST_LIMIT: usize = 4096;

pub(crate) fn dynamic_id(value: &Value) -> Option<Uuid> {
    let id = value["req_id"].as_str()?;
    if id.len() != 32
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    Uuid::parse_str(id).ok()
}

pub(crate) enum Response {
    NotControl,
    Stale,
    Ack { request: Request, accepted: bool },
}

pub(crate) struct Control {
    session: Uuid,
    seen: HashMap<Uuid, Request>,
    pending: HashMap<String, (Request, Instant)>,
    active: HashMap<String, InstrumentKey>,
}

impl Control {
    pub fn new(session: Uuid) -> Self {
        Self {
            session,
            seen: HashMap::new(),
            pending: HashMap::new(),
            active: HashMap::new(),
        }
    }

    pub fn request(&mut self, request: Request, at: Instant) -> Result<Option<Value>, Error> {
        if request.session != self.session {
            return Ok(None);
        }
        let symbol = &request.key.symbol;
        if request.key.venue != MarketVenue::Bybit
            || request.key.market != MarketKind::LinearPerpetual
            || !matches!(symbol.as_str(), "BTCUSDT" | "ETHUSDT")
        {
            return Err(Error::Integrity);
        }
        if let Some(previous) = self.seen.get(&request.id) {
            return if previous == &request {
                Ok(None)
            } else {
                Err(Error::Integrity)
            };
        }
        let operation = match request.operation {
            Operation::Subscribe if !self.active.contains_key(symbol) => "subscribe",
            Operation::Unsubscribe if self.active.contains_key(symbol) => "unsubscribe",
            _ => return Err(Error::Integrity),
        };
        if self.pending.contains_key(symbol) || self.seen.len() >= REQUEST_LIMIT {
            return Err(Error::Integrity);
        }
        let message = subscription_message(
            operation,
            &CHANNELS,
            &[symbol.as_str()],
            &request.id.simple().to_string(),
        );
        self.seen.insert(request.id, request.clone());
        self.pending
            .insert(symbol.clone(), (request, at + ACK_WAIT));
        Ok(Some(message))
    }

    pub fn response(&mut self, value: &Value, at: Instant) -> Response {
        let Some(id) = dynamic_id(value) else {
            return Response::NotControl;
        };
        let Some(symbol) = self
            .pending
            .iter()
            .find_map(|(symbol, (request, _))| (request.id == id).then(|| symbol.clone()))
        else {
            return if matches!(value["op"].as_str(), Some("subscribe" | "unsubscribe")) {
                Response::Stale
            } else {
                Response::NotControl
            };
        };
        let Some((request, deadline)) = self.pending.remove(&symbol) else {
            return Response::NotControl;
        };
        let expected = match request.operation {
            Operation::Subscribe => "subscribe",
            Operation::Unsubscribe => "unsubscribe",
            _ => return Response::NotControl,
        };
        let accepted =
            at < deadline && value["op"] == expected && value["success"].as_bool() == Some(true);
        if accepted {
            if expected == "subscribe" {
                self.active.insert(symbol, request.key.clone());
            } else {
                self.active.remove(&symbol);
            }
        }
        Response::Ack { request, accepted }
    }

    pub fn expired(&self, at: Instant) -> bool {
        self.pending.values().any(|(_, deadline)| at >= *deadline)
    }

    pub fn admitted(&self, symbol: &str) -> Option<&InstrumentKey> {
        if self.pending.contains_key(symbol) {
            return None;
        }
        self.active.get(symbol)
    }
}
