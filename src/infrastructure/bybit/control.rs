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
    pending: HashMap<String, (Request, Instant, bool)>,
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
        if request.id.is_nil()
            || request.key.venue != MarketVenue::Bybit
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
            .insert(symbol.clone(), (request, at + ACK_WAIT, false));
        Ok(Some(message))
    }

    pub fn sent(&mut self, message: &Value) -> Result<Request, Error> {
        let id = dynamic_id(message).ok_or(Error::Integrity)?;
        let request = self.seen.get(&id).ok_or(Error::Integrity)?;
        let Some((pending, _, sent)) = self.pending.get_mut(&request.key.symbol) else {
            return Err(Error::Integrity);
        };
        let operation = match request.operation {
            Operation::Subscribe => "subscribe",
            Operation::Unsubscribe => "unsubscribe",
            _ => return Err(Error::Integrity),
        };
        if pending != request
            || *sent
            || *message
                != subscription_message(
                    operation,
                    &CHANNELS,
                    &[request.key.symbol.as_str()],
                    &id.simple().to_string(),
                )
        {
            return Err(Error::Integrity);
        }
        *sent = true;
        Ok(request.clone())
    }

    pub fn response(&mut self, value: &Value, at: Instant) -> Response {
        let Some(id) = dynamic_id(value) else {
            return Response::NotControl;
        };
        self.acknowledge(
            id,
            value["op"].as_str(),
            value["success"].as_bool() == Some(true),
            at,
        )
    }

    pub(crate) fn acknowledge(
        &mut self,
        id: Uuid,
        operation: Option<&str>,
        success: bool,
        at: Instant,
    ) -> Response {
        let Some(symbol) = self
            .pending
            .iter()
            .find_map(|(symbol, (request, _, _))| (request.id == id).then(|| symbol.clone()))
        else {
            return if matches!(operation, Some("subscribe" | "unsubscribe")) {
                Response::Stale
            } else {
                Response::NotControl
            };
        };
        let Some((request, deadline, sent)) = self.pending.remove(&symbol) else {
            return Response::NotControl;
        };
        let expected = match request.operation {
            Operation::Subscribe => "subscribe",
            Operation::Unsubscribe => "unsubscribe",
            _ => return Response::NotControl,
        };
        let accepted = sent && at < deadline && operation == Some(expected) && success;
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
        self.pending
            .values()
            .any(|(_, deadline, _)| at >= *deadline)
    }

    pub fn admitted(&self, symbol: &str) -> Option<&InstrumentKey> {
        if self.pending.contains_key(symbol) {
            return None;
        }
        self.active.get(symbol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ack_cannot_activate_a_command_not_sent_on_socket() {
        let session = Uuid::new_v4();
        let request = Request {
            session,
            id: Uuid::new_v4(),
            key: InstrumentKey {
                venue: MarketVenue::Bybit,
                market: MarketKind::LinearPerpetual,
                symbol: "BTCUSDT".into(),
            },
            operation: Operation::Subscribe,
        };
        let mut control = Control::new(session);
        let at = Instant::now();
        control.request(request.clone(), at).unwrap().unwrap();
        let ack = serde_json::json!({"req_id": request.id.simple().to_string(), "op":"subscribe", "success":true});
        assert!(matches!(
            control.response(&ack, at),
            Response::Ack {
                accepted: false,
                ..
            }
        ));
        assert!(control.admitted("BTCUSDT").is_none());
    }
}
