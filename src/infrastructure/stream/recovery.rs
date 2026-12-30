use super::feed::{self, Sink};
use crate::{
    Error, Venue,
    infrastructure::{bybit::socket::subscription_message, coinbase::socket::book_members},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

fn backoff(attempts: u32) -> Duration {
    Duration::from_secs((5u64 << attempts.saturating_sub(1).min(4)).min(60))
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Stage {
    Unsubscribe,
    Subscribe,
    Retry,
}

struct Pending {
    id: String,
    stage: Stage,
    deadline: Instant,
    attempts: u32,
}

pub(super) struct Recovery {
    venue: Venue,
    next_id: u64,
    pending: HashMap<String, Pending>,
}

fn request_message(venue: Venue, operation: &str, symbol: &str, id: &str) -> Value {
    match venue {
        Venue::Coinbase => {
            json!({"type":operation,"product_ids":[symbol],"channels":["level2_batch"]})
        }
        _ => subscription_message(operation, &["orderbook.50"], &[symbol], id),
    }
}

impl Recovery {
    pub fn new(venue: Venue) -> Self {
        Self {
            venue,
            next_id: 0,
            pending: HashMap::new(),
        }
    }

    pub fn request(
        &mut self,
        symbol: String,
        at: Instant,
        tx: &mpsc::Sender<Value>,
        sink: &Sink,
        session_id: Uuid,
    ) -> Result<(), Error> {
        let allowed = match self.venue {
            Venue::Bybit => matches!(symbol.as_str(), "BTCUSDT" | "ETHUSDT"),
            Venue::Coinbase => matches!(symbol.as_str(), "BTC-USD" | "ETH-USD"),
            _ => false,
        };
        if !allowed
            || (matches!(self.venue, Venue::Coinbase)
                && self
                    .pending
                    .iter()
                    .any(|(key, p)| key != &symbol && p.stage != Stage::Retry))
        {
            return Ok(());
        }
        let attempts = if let Some(pending) = self.pending.get_mut(&symbol) {
            if at < pending.deadline {
                return Ok(());
            }
            if pending.stage != Stage::Retry {
                pending.stage = Stage::Retry;
                pending.deadline = at + backoff(pending.attempts);
                tracing::warn!(%symbol, "Истёк срок подтверждения повторной подписки");
                return Ok(());
            }
            pending.attempts.saturating_add(1)
        } else {
            1
        };
        self.next_id += 1;
        let id = format!("whales-recover-{symbol}-{}", self.next_id);
        feed::recovery_started(sink, self.venue, &symbol, session_id)?;
        let sent = tx
            .try_send(request_message(self.venue, "unsubscribe", &symbol, &id))
            .is_ok();
        self.pending.insert(
            symbol,
            Pending {
                id,
                stage: if sent {
                    Stage::Unsubscribe
                } else {
                    Stage::Retry
                },
                deadline: at + if sent { WAIT } else { backoff(attempts) },
                attempts,
            },
        );
        Ok(())
    }

    pub fn response(
        &mut self,
        value: &Value,
        at: Instant,
        tx: &mpsc::Sender<Value>,
        sink: &Sink,
        session_id: Uuid,
    ) -> Result<bool, Error> {
        let (symbol, accepted) = match self.venue {
            Venue::Bybit => {
                let Some(id) = value["req_id"]
                    .as_str()
                    .filter(|id| id.starts_with("whales-recover-"))
                else {
                    return Ok(false);
                };
                let Some((symbol, pending)) = self
                    .pending
                    .iter()
                    .find(|(_, p)| p.id == id && p.stage != Stage::Retry)
                else {
                    return Ok(true);
                };
                let expected = if pending.stage == Stage::Unsubscribe {
                    "unsubscribe"
                } else {
                    "subscribe"
                };
                if value["op"] != expected || at >= pending.deadline {
                    return Ok(true);
                }
                (symbol.clone(), value["success"] == true)
            }
            Venue::Coinbase => {
                if self.pending.is_empty()
                    || !matches!(value["type"].as_str(), Some("subscriptions" | "error"))
                {
                    return Ok(false);
                }
                let active = self.pending.iter().find(|(_, p)| p.stage != Stage::Retry);
                if value["type"] == "error" {
                    let Some((symbol, pending)) = active else {
                        return Ok(true);
                    };
                    if at >= pending.deadline {
                        return Ok(true);
                    }
                    (symbol.clone(), false)
                } else {
                    let Some(books) = book_members(value) else {
                        return Ok(false);
                    };
                    let Some((symbol, pending)) = active else {
                        // A late partial response may be left in the queue while waiting to retry.
                        return Ok(["BTC-USD", "ETH-USD"].iter().all(|symbol| {
                            books.contains(symbol) || self.pending.contains_key(*symbol)
                        }));
                    };
                    let other = if symbol == "BTC-USD" {
                        "ETH-USD"
                    } else {
                        "BTC-USD"
                    };
                    if !books.contains(&other) && !self.pending.contains_key(other) {
                        return Ok(false);
                    }
                    if at >= pending.deadline {
                        return Ok(true);
                    }
                    let present = books.contains(&symbol.as_str());
                    if present != (pending.stage == Stage::Subscribe) {
                        return Ok(true);
                    }
                    (symbol.clone(), true)
                }
            }
            _ => return Ok(false),
        };
        let Some(pending) = self.pending.get_mut(&symbol) else {
            return Ok(true);
        };
        if !accepted {
            pending.stage = Stage::Retry;
            pending.deadline = at + backoff(pending.attempts);
            tracing::warn!(%symbol,venue=%self.venue,"Повторная подписка не подтверждена");
            return Ok(true);
        }
        if pending.stage == Stage::Unsubscribe {
            self.next_id += 1;
            let id = format!("whales-recover-{symbol}-{}", self.next_id);
            let sent = tx
                .try_send(request_message(self.venue, "subscribe", &symbol, &id))
                .is_ok();
            *pending = Pending {
                id,
                stage: if sent { Stage::Subscribe } else { Stage::Retry },
                deadline: at
                    + if sent {
                        WAIT
                    } else {
                        backoff(pending.attempts)
                    },
                attempts: pending.attempts,
            };
        } else {
            self.pending.remove(&symbol);
            feed::resubscribed(sink, self.venue, &symbol, session_id, at)?;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn denied_recovery_is_rate_limited_and_isolated() -> Result<(), Error> {
        let sink: Sink = Arc::new(|_| Ok(None));
        let (tx, mut rx) = mpsc::channel(8);
        let mut recovery = Recovery::new(Venue::Bybit);
        let now = Instant::now();
        let session = Uuid::nil();
        recovery.request("ETHUSDT".into(), now, &tx, &sink, session)?;
        let first = rx.try_recv().map_err(|_| Error::Integrity)?;
        let denied = json!({"op":"unsubscribe","success":false,"req_id":first["req_id"]});
        recovery.response(&denied, now, &tx, &sink, session)?;
        recovery.request(
            "ETHUSDT".into(),
            now + Duration::from_secs(4),
            &tx,
            &sink,
            session,
        )?;
        assert!(rx.try_recv().is_err());
        recovery.request(
            "BTCUSDT".into(),
            now + Duration::from_secs(4),
            &tx,
            &sink,
            session,
        )?;
        let btc = rx.try_recv().map_err(|_| Error::Integrity)?;
        assert_eq!(btc["args"], json!(["orderbook.50.BTCUSDT"]));
        recovery.request(
            "ETHUSDT".into(),
            now + Duration::from_secs(5),
            &tx,
            &sink,
            session,
        )?;
        let second = rx.try_recv().map_err(|_| Error::Integrity)?;
        assert_eq!(second["args"], json!(["orderbook.50.ETHUSDT"]));
        recovery.response(
            &json!({"op":"unsubscribe","success":false,"req_id":second["req_id"]}),
            now + Duration::from_secs(5),
            &tx,
            &sink,
            session,
        )?;
        recovery.request(
            "ETHUSDT".into(),
            now + Duration::from_secs(14),
            &tx,
            &sink,
            session,
        )?;
        assert!(rx.try_recv().is_err());
        recovery.request(
            "ETHUSDT".into(),
            now + Duration::from_secs(15),
            &tx,
            &sink,
            session,
        )?;
        assert_ne!(
            rx.try_recv().map_err(|_| Error::Integrity)?["req_id"],
            second["req_id"]
        );
        Ok(())
    }
}
