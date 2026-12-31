pub mod subscription_runtime;
use crate::InstrumentKey;
use crate::{
    Error, FeedInput, IngestResult, ObservationReceipt, RecorderConfig,
    infrastructure::{journal::writer::JournalWriter, stream},
    listener::observation::receive_frame::{handler::Listener, status::SourceStatus},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

pub(crate) type SourceStatuses = Arc<Mutex<HashMap<InstrumentKey, SourceStatus>>>;

pub fn journal_input(
    journal: &mut JournalWriter,
    listener: &Listener,
    input: FeedInput,
) -> Result<IngestResult, Error> {
    let result = (|| {
        let captured = journal.capture(&input)?;
        let result = listener.listen(input)?;
        journal.append(captured, &result)?;
        Ok(result)
    })();
    if result.is_err() {
        journal.invalidate();
    }
    result
}

fn concurrent_journal_input(
    journal: &Mutex<JournalWriter>,
    input: FeedInput,
    apply: impl FnOnce(FeedInput) -> Result<IngestResult, Error>,
) -> Result<(IngestResult, Vec<ObservationReceipt>), Error> {
    let captured = {
        let mut writer = journal.lock().map_err(|_| Error::Integrity)?;
        match writer.capture(&input) {
            Ok(captured) => captured,
            Err(error) => {
                writer.invalidate();
                return Err(error);
            }
        }
    };
    let result = match apply(input) {
        Ok(result) => result,
        Err(error) => {
            journal.lock().map_err(|_| Error::Integrity)?.invalidate();
            return Err(error);
        }
    };
    let mut writer = journal.lock().map_err(|_| Error::Integrity)?;
    match writer.append_ingest(captured, &result) {
        Ok(receipts) => Ok((result, receipts)),
        Err(error) => {
            writer.invalidate();
            Err(error)
        }
    }
}

pub async fn record(config: RecorderConfig, listener: Arc<Listener>) -> Result<(), Error> {
    record_with_journal(config, listener, None, None).await
}

pub async fn record_with_journal(
    config: RecorderConfig,
    listener: Arc<Listener>,
    journal: Option<Arc<Mutex<JournalWriter>>>,
    source_status: Option<SourceStatuses>,
) -> Result<(), Error> {
    let sink = Arc::new(move |input| {
        let result = if let Some(journal) = &journal {
            concurrent_journal_input(journal, input, |input| listener.listen(input))?.0
        } else {
            listener.listen(input)?
        };
        if let Some(statuses) = &source_status {
            let status = SourceStatus::from(&result);
            statuses
                .lock()
                .map_err(|_| Error::Integrity)?
                .insert(status.key.clone(), status);
        }
        if result.changed {
            tracing::info!(
                venue=?result.key.venue, market=?result.key.market, symbol=%result.key.symbol,
                session_id=%result.session_id, transport_ready=result.transport_ready,
                book=?result.book_quality, trades=?result.trades_quality,ticker=?result.ticker_quality,
                liquidations=?result.liquidation_quality, heartbeat=?result.heartbeat_quality,
                flow_usable=result.flow_usable,book_usable=result.book_usable,reason=?result.reason,
                "Состояние источника изменилось"
            );
        }
        for observation in &result.research_observations {
            tracing::info!(observation=%serde_json::to_string(observation)?, "Исследовательское наблюдение");
        }
        if result.research_late_trade {
            tracing::info!(venue=?result.key.venue, symbol=%result.key.symbol, "Поздняя сделка сохранена в исходном архиве");
        }
        Ok(if result.request_trade_reconnect {
            Some(stream::feed::RecoveryRequest::Trades(result.key.symbol))
        } else {
            result
                .request_book_recovery
                .then_some(stream::feed::RecoveryRequest::Book(result.key.symbol))
        })
    });
    stream::run_with_sink(config, Some(sink)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{IngestHandler, MarketKind, MarketVenue};
    use std::{
        sync::mpsc,
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn slow_instrument_does_not_hold_journal_and_committed_order_replays()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("concurrent.ndjson");
        let journal = Mutex::new(JournalWriter::create(
            &path,
            vec![],
            1_000_000,
            Instant::now(),
        )?);
        let listener = Listener::new(Arc::new(IngestHandler::default()));
        let begin = |symbol: &str| FeedInput::Begin {
            key: InstrumentKey {
                venue: MarketVenue::Bybit,
                market: MarketKind::LinearPerpetual,
                symbol: symbol.into(),
            },
            session_id: uuid::Uuid::nil(),
        };
        let (entered, wait_entered) = mpsc::channel();
        let (release, wait_release) = mpsc::channel();
        let (done, wait_done) = mpsc::channel();
        thread::scope(|scope| -> Result<(), Box<dyn std::error::Error>> {
            let journal = &journal;
            let listener = &listener;
            let btc = begin("BTCUSDT");
            let eth = begin("ETHUSDT");
            let task = scope.spawn(move || {
                concurrent_journal_input(journal, btc, |input| {
                    entered.send(()).map_err(|_| Error::Integrity)?;
                    wait_release
                        .recv_timeout(Duration::from_secs(5))
                        .map_err(|_| Error::Integrity)?;
                    listener.listen(input)
                })
            });
            wait_entered.recv_timeout(Duration::from_secs(2))?;
            let eth_task = scope.spawn(move || {
                let result = concurrent_journal_input(journal, eth, |input| listener.listen(input));
                let _ = done.send(result);
            });
            let independent = wait_done.recv_timeout(Duration::from_millis(750));
            release.send(())?;
            task.join().map_err(|_| Error::Integrity)??;
            eth_task.join().map_err(|_| Error::Integrity)?;
            assert_eq!(independent??.0.key.symbol, "ETHUSDT");
            Ok(())
        })?;
        journal.lock().map_err(|_| Error::Integrity)?.finish()?;
        let replay = crate::replay_research(path)?;
        assert_eq!(replay.records, 2);
        assert_eq!(replay.transitions[0].key.symbol, "ETHUSDT");
        assert_eq!(replay.transitions[1].key.symbol, "BTCUSDT");
        Ok(())
    }
}
