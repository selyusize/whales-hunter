use crate::InstrumentKey;
use crate::{
    Error, FeedInput, IngestResult, RecorderConfig,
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
            journal_input(
                &mut *journal.lock().map_err(|_| Error::Integrity)?,
                &listener,
                input,
            )?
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
