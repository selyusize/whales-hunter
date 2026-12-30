use super::{
    Status,
    feed::{self, RecoveryRequest, Sink},
};
use crate::{Error, FeedInput, InstrumentKey, Venue};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};
use uuid::Uuid;

const CAPACITY: usize = 256;

pub(super) type BookRequests = Arc<Mutex<BTreeSet<String>>>;

pub(super) struct Queues {
    pub sink: Sink,
    pub books: BookRequests,
    workers: Vec<JoinHandle<Result<(), Error>>>,
}

fn key(input: &FeedInput) -> InstrumentKey {
    match input {
        FeedInput::Event(event) | FeedInput::TimedEvent { event, .. } => {
            InstrumentKey::from(event.as_ref())
        }
        FeedInput::SubscriptionBoundary { key, .. }
        | FeedInput::ActivateProfile { key, .. }
        | FeedInput::DeactivateProfile { key, .. }
        | FeedInput::Begin { key, .. }
        | FeedInput::Subscribed { key, .. }
        | FeedInput::SubscribedAt { key, .. }
        | FeedInput::Tick { key, .. }
        | FeedInput::BookRecoveryStarted { key, .. }
        | FeedInput::BookResubscribed { key, .. }
        | FeedInput::End { key, .. }
        | FeedInput::Gap { key, .. } => key.clone(),
    }
}

fn consume(
    sink: &Sink,
    input: FeedInput,
    instrument: &InstrumentKey,
    books: &BookRequests,
    feedback: &watch::Sender<Status>,
    venue: Venue,
    session_id: Uuid,
) -> Result<(), Error> {
    let recovery = matches!(
        &input,
        FeedInput::Event(_)
            | FeedInput::TimedEvent { .. }
            | FeedInput::Tick { .. }
            | FeedInput::Gap { .. }
    );
    let result = sink(input)?;
    if !recovery {
        return Ok(());
    }
    match result {
        Some(RecoveryRequest::Trades(symbol)) => {
            if symbol != instrument.symbol {
                return Err(Error::Integrity);
            }
            if !feedback.borrow().reconnect_trades {
                tracing::warn!(%venue,%session_id,%symbol,"Восстановление сделок через новую сессию");
                feedback.send_modify(|s| s.reconnect_trades = true);
            }
        }
        Some(RecoveryRequest::Book(symbol)) => {
            if symbol != instrument.symbol {
                return Err(Error::Integrity);
            }
            books.lock().map_err(|_| Error::Integrity)?.insert(symbol);
        }
        None => {}
    }
    Ok(())
}

impl Queues {
    pub fn new(
        venue: Venue,
        session_id: Uuid,
        sink: &Sink,
        feedback: &watch::Sender<Status>,
    ) -> Self {
        let books = BookRequests::default();
        let mut senders = HashMap::new();
        let mut workers = Vec::new();
        for instrument in feed::keys(venue) {
            let (tx, mut rx) = mpsc::channel::<FeedInput>(CAPACITY);
            senders.insert(instrument.clone(), tx);
            let sink = sink.clone();
            let books = books.clone();
            let feedback = feedback.clone();
            let span = tracing::Span::current();
            workers.push(tokio::task::spawn_blocking(move || {
                let _guard = span.enter();
                let mut processed = 0u64;
                let mut max_depth = 0usize;
                let mut max_lag_us = 0u64;
                while let Some(input) = rx.blocking_recv() {
                    max_depth = max_depth.max(rx.len() + 1);
                    if let FeedInput::TimedEvent { at, .. } | FeedInput::Tick { at, .. }
                        | FeedInput::SubscribedAt { at, .. } | FeedInput::BookResubscribed { at, .. } = &input
                    {
                        max_lag_us = max_lag_us.max(u64::try_from(Instant::now().saturating_duration_since(*at).as_micros()).unwrap_or(u64::MAX));
                    }
                    processed += 1;
                    let result = consume(&sink, input, &instrument, &books, &feedback, venue, session_id);
                    if let Err(error) = result {
                        feedback.send_modify(|s| s.worker_failed = true);
                        return Err(error);
                    }
                }
                tracing::info!(%venue,%session_id,symbol=%instrument.symbol,processed_inputs=processed,max_queue_depth=max_depth,max_queue_lag_us=max_lag_us,capacity=CAPACITY,"Сводка очереди инструмента");
                Ok(())
            }));
        }
        let status = feedback.clone();
        let dispatcher: Sink = Arc::new(move |input| {
            let state = *status.borrow();
            if state.queue_overflow || state.worker_failed {
                return Ok(None);
            }
            let key = key(&input);
            let Some(sender) = senders.get(&key) else {
                status.send_modify(|s| s.worker_failed = true);
                return Err(Error::Integrity);
            };
            match sender.try_send(input) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    tracing::warn!(%venue,%session_id,symbol=%key.symbol,capacity=CAPACITY,"Переполнение очереди инструмента");
                    status.send_modify(|s| s.queue_overflow = true);
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    status.send_modify(|s| s.worker_failed = true);
                }
            }
            Ok(None)
        });
        Self {
            sink: dispatcher,
            books,
            workers,
        }
    }

    pub async fn finish(self) -> Result<(), Error> {
        drop(self.sink);
        let mut outcome = Ok(());
        for worker in self.workers {
            let result = worker.await.map_err(Error::from).and_then(|result| result);
            outcome = outcome.and(result);
        }
        outcome
    }
}
