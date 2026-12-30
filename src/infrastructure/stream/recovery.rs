use super::feed::{self, Sink};
use crate::Error;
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

#[derive(Default)]
pub(super) struct Recovery {
    next_id: u64,
    pending: HashMap<String, Pending>,
}

impl Recovery {
    pub fn request(
        &mut self,
        symbol: String,
        at: Instant,
        tx: &mpsc::Sender<Value>,
        sink: &Sink,
        session_id: Uuid,
    ) -> Result<(), Error> {
        if !matches!(symbol.as_str(), "BTCUSDT" | "ETHUSDT") {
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
        feed::recovery_started(sink, &symbol, session_id)?;
        let sent = tx
            .try_send(
                json!({"op":"unsubscribe","args":[format!("orderbook.50.{symbol}")],"req_id":id}),
            )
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
        let Some(id) = value["req_id"]
            .as_str()
            .filter(|id| id.starts_with("whales-recover-"))
        else {
            return Ok(false);
        };
        let Some(symbol) = self
            .pending
            .iter()
            .find(|(_, p)| p.id == id && p.stage != Stage::Retry)
            .map(|(s, _)| s.clone())
        else {
            return Ok(true);
        };
        let Some(pending) = self.pending.get_mut(&symbol) else {
            return Ok(true);
        };
        let expected = match pending.stage {
            Stage::Unsubscribe => "unsubscribe",
            Stage::Subscribe => "subscribe",
            Stage::Retry => return Ok(true),
        };
        if value["op"] != expected || at >= pending.deadline {
            return Ok(true);
        }
        if value["success"] != true {
            pending.stage = Stage::Retry;
            pending.deadline = at + backoff(pending.attempts);
            tracing::warn!(%symbol,operation=expected,"Повторная подписка не подтверждена");
            return Ok(true);
        }
        if pending.stage == Stage::Unsubscribe {
            self.next_id += 1;
            let id = format!("whales-recover-{symbol}-{}", self.next_id);
            let sent = tx
                .try_send(
                    json!({"op":"subscribe","args":[format!("orderbook.50.{symbol}")],"req_id":id}),
                )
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
            feed::resubscribed(sink, &symbol, session_id, at)?;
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
        let mut recovery = Recovery::default();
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
