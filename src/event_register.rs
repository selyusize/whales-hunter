use crate::{
    Error, RecorderConfig, infrastructure::stream,
    listener::observation::receive_frame::handler::Listener,
};
use std::sync::Arc;

pub async fn record(config: RecorderConfig, listener: Arc<Listener>) -> Result<(), Error> {
    let sink = Arc::new(move |input| {
        let result = listener.listen(input)?;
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
        Ok(result.request_book_recovery.then_some(result.key.symbol))
    });
    stream::run_with_sink(config, Some(sink)).await
}
