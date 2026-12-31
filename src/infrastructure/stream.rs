use super::{
    archive::writer::{RawFrame, Writer},
    binance, bybit, coinbase, hyperliquid,
};
use crate::{Error, RecorderConfig, Venue};
pub(crate) mod dynamic;
pub(crate) mod feed;
mod queues;
mod recovery;
mod report;
mod session;
use serde_json::Value;
use std::{
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

pub(crate) struct Protocol {
    pub channels: Vec<&'static str>,
    pub requests: Vec<Value>,
    pub ping: Option<Value>,
    pub parse: fn(&Value) -> Event<'_>,
}
pub(crate) enum Event<'a> {
    Ack(u8),
    Pong,
    Data(&'a str, Option<i64>),
    Rejected,
}

enum Input {
    Connected,
    Control(
        crate::observation::entity::subscription::application::Request,
        u64,
        time::OffsetDateTime,
        Instant,
    ),
    Sent(Value, u64, time::OffsetDateTime, Instant),
    Frame(RawFrame, Instant),
    Tick(Instant),
}

#[derive(Default, Clone, Copy)]
struct Status {
    ack: u8,
    pong: u64,
    rejected: bool,
    reconnect_trades: bool,
    queue_overflow: bool,
    worker_failed: bool,
    control_failure: Option<&'static str>,
}

pub(crate) async fn run(config: RecorderConfig) -> Result<(), Error> {
    run_with_sink(config, None).await
}

pub(crate) async fn run_with_sink(
    mut config: RecorderConfig,
    sink: Option<feed::Sink>,
) -> Result<(), Error> {
    let venue = config.venue;
    let protocol = match venue {
        Venue::Bybit => bybit::socket::protocol(),
        Venue::Binance => binance::socket::protocol(),
        Venue::Coinbase => coinbase::socket::protocol(),
        Venue::Hyperliquid => hyperliquid::socket::protocol(),
    };
    let symbols = feed::keys(venue).map(|key| key.symbol);
    let mut report = report::Report::new(
        venue,
        &protocol.channels,
        if sink.is_some() { &symbols } else { &[] },
    );
    let mut retries = 0;
    let mut writer = Writer::new(
        config.dir.clone(),
        config.archives.clone(),
        config.budget,
        config.archive_gate.clone(),
    )?;
    while !*config.shutdown.borrow() {
        writer.check_storage()?;
        let session_id = Uuid::new_v4();
        if let Some(sink) = &sink {
            feed::begin(sink, venue, session_id)?;
        }
        tracing::info!(%venue,%session_id,state="connecting","Подключение публичного потока");
        let (tx, mut rx) = mpsc::channel::<Input>(256);
        let (feedback, status) = watch::channel(Status::default());
        let (outbound, requests) = mpsc::channel::<Value>(8);
        let parse = protocol.parse;
        let queues = sink
            .as_ref()
            .map(|sink| queues::Queues::new(venue, session_id, sink, &feedback));
        let worker_sink = queues.as_ref().map(|queues| queues.sink.clone());
        let book_requests = queues.as_ref().map(|queues| queues.books.clone());
        let final_status = feedback.clone();
        let recorded = config.recorded.clone();
        let span = tracing::Span::current();
        let worker = tokio::task::spawn_blocking(move || -> Result<_, Error> {
            let _guard = span.enter();
            let mut recovery = recovery::Recovery::new(venue);
            while let Some(input) = rx.blocking_recv() {
                let current = *feedback.borrow();
                if let (Some(sink), Some(books)) = (&worker_sink, &book_requests) {
                    let pending = std::mem::take(&mut *books.lock().map_err(|_| Error::Integrity)?);
                    if !current.queue_overflow
                        && !current.worker_failed
                        && !current.reconnect_trades
                    {
                        for symbol in pending {
                            recovery.request(
                                symbol,
                                Instant::now(),
                                &outbound,
                                sink,
                                session_id,
                            )?;
                        }
                    }
                }
                let (frame, at) = match input {
                    Input::Connected | Input::Control(..) | Input::Sent(..) => {
                        return Err(Error::Integrity);
                    }
                    Input::Frame(frame, at) => (frame, at),
                    Input::Tick(at) => {
                        writer.check_storage()?;
                        if !current.queue_overflow
                            && !current.worker_failed
                            && let Some(sink) = &worker_sink
                        {
                            feed::tick(sink, venue, session_id, at)?;
                        }
                        continue;
                    }
                };
                let queue_lag = at.elapsed();
                let depth = rx.len() + 1;
                writer.append(&frame)?;
                recorded.store(true, Ordering::Release);
                let current = *feedback.borrow();
                if current.queue_overflow || current.worker_failed {
                    continue;
                }
                let json = serde_json::from_str::<Value>(&frame.payload);
                if matches!(venue, Venue::Bybit | Venue::Coinbase)
                    && let (Some(sink), Ok(value)) = (&worker_sink, &json)
                    && recovery.response(value, at, &outbound, sink, session_id)?
                {
                    continue;
                }
                let event = json.as_ref().map_or(Event::Rejected, parse);
                match event {
                    Event::Ack(bits) => {
                        let previous = feedback.borrow().ack;
                        feedback.send_modify(|s| s.ack |= bits);
                        if previous != 3
                            && previous | bits == 3
                            && let Some(sink) = &worker_sink
                        {
                            feed::subscribed(sink, venue, session_id, at)?;
                        }
                    }
                    Event::Pong => {
                        feedback.send_modify(|s| s.pong += 1);
                    }
                    Event::Rejected => {
                        feedback.send_modify(|s| s.rejected = true);
                    }
                    Event::Data(channel, ms) => {
                        if !report.count(&frame, channel, ms, queue_lag, depth) {
                            feedback.send_modify(|s| s.rejected = true);
                        } else if let (Some(sink), Ok(value)) = (&worker_sink, &json) {
                            feed::ingest(sink, &frame, channel, value, at, &mut report)?;
                        }
                        report.periodic(&writer)?;
                    }
                }
            }
            Ok((writer, report))
        });
        let (reason, sequence) = session::receive(
            &mut config,
            &protocol,
            session_id,
            tx,
            status,
            requests,
            None,
        )
        .await;
        config.connected.store(false, Ordering::Release);
        config.ready.store(false, Ordering::Release);
        let finished = worker.await;
        config.recorded.store(false, Ordering::Release);
        let queue_outcome = match queues {
            Some(queues) => queues.finish().await,
            None => Ok(()),
        };
        let status = *final_status.borrow();
        let reason = if status.worker_failed || queue_outcome.is_err() {
            "instrument_worker"
        } else if status.queue_overflow {
            "instrument_queue"
        } else {
            reason
        };
        let finish_outcome = match &sink {
            Some(sink) => feed::finish(sink, venue, session_id, reason),
            None => Ok(()),
        };
        (writer, report) = finished??;
        let span = tracing::Span::current();
        (writer, report) = tokio::task::spawn_blocking(move || -> Result<_, Error> {
            let _guard = span.enter();
            writer.close(reason)?;
            if reason != "shutdown" {
                report.gaps += 1;
                tracing::warn!(%venue,%session_id,reason,sequence,gaps=report.gaps,state="degraded","Разрыв потока");
            }
            report.periodic(&writer)?;
            Ok((writer, report))
        })
        .await??;
        queue_outcome.and(finish_outcome)?;
        if *config.shutdown.borrow() {
            break;
        }
        if sequence > 100 && !matches!(reason, "trades_recovery" | "instrument_queue") {
            retries = 0;
        }
        let delay =
            Duration::from_millis((1000u64 << retries.min(6)) + rand::random_range(0..1000));
        retries += 1;
        tokio::select! {
            _=config.shutdown.changed()=>break,
            _=tokio::time::sleep(delay)=>{}
        }
    }
    let span = tracing::Span::current();
    tokio::task::spawn_blocking(move || {
        let _guard = span.enter();
        report.print(&writer)
    })
    .await??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FeedInput;
    use futures_util::{SinkExt, StreamExt};
    use std::sync::{Arc, Mutex};
    use tokio::{net::TcpListener, sync::oneshot, time::timeout};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    #[tokio::test]
    async fn blocked_btc_does_not_hold_eth_queue() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let server = TcpListener::bind("127.0.0.1:0").await?;
        let (stop, shutdown) = watch::channel(false);
        let config = RecorderConfig::new(
            Venue::Binance,
            format!("ws://{}", server.local_addr()?),
            dir.path().into(),
            shutdown,
        );
        let (entered, btc_entered) = oneshot::channel();
        let (observed, eth_observed) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let entered = Mutex::new(Some(entered));
        let observed = Mutex::new(Some(observed));
        let wait = Mutex::new(wait);
        let sink: feed::Sink = Arc::new(move |input| {
            if let FeedInput::TimedEvent { event, .. } = input {
                if event.symbol == "BTCUSDT" {
                    if let Some(tx) = entered.lock().map_err(|_| Error::Integrity)?.take() {
                        let _ = tx.send(());
                        let _ = wait
                            .lock()
                            .map_err(|_| Error::Integrity)?
                            .recv_timeout(Duration::from_secs(5));
                    }
                } else if event.symbol == "ETHUSDT"
                    && let Some(tx) = observed.lock().map_err(|_| Error::Integrity)?.take()
                {
                    let _ = tx.send(());
                }
            }
            Ok(None)
        });
        let task = tokio::spawn(run_with_sink(config, Some(sink)));
        let mut ws =
            accept_async(timeout(Duration::from_secs(3), server.accept()).await??.0).await?;
        ws.next().await.ok_or("нет подписки")??;
        ws.send(Message::text(r#"{"id":1,"result":null}"#)).await?;
        let btc = include_str!("../../tests/fixtures/binance-aggregate.json");
        ws.send(Message::text(btc)).await?;
        timeout(Duration::from_secs(3), btc_entered).await??;
        ws.send(Message::text(btc.replace("BTCUSDT", "ETHUSDT")))
            .await?;
        let independent = timeout(Duration::from_millis(750), eth_observed).await;
        release.send(())?;
        stop.send(true)?;
        task.await??;
        assert!(
            independent.is_ok_and(|r| r.is_ok()),
            "ETH blocked behind BTC in venue worker"
        );
        Ok(())
    }
    #[tokio::test]
    async fn saturated_instrument_queue_closes_raw_session_with_gap()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let server = TcpListener::bind("127.0.0.1:0").await?;
        let (stop, shutdown) = watch::channel(false);
        let config = RecorderConfig::new(
            Venue::Binance,
            format!("ws://{}", server.local_addr()?),
            dir.path().into(),
            shutdown,
        );
        let (entered, btc_entered) = oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let (release, wait) = std::sync::mpsc::channel();
        let wait = Mutex::new(wait);
        let processed = Arc::new(Mutex::new(Vec::new()));
        let gaps = Arc::new(Mutex::new(Vec::new()));
        let sink_processed = processed.clone();
        let sink_gaps = gaps.clone();
        let sink: feed::Sink = Arc::new(move |input| {
            match input {
                FeedInput::TimedEvent { event, .. } if event.symbol == "BTCUSDT" => {
                    if let Some(tx) = entered.lock().map_err(|_| Error::Integrity)?.take() {
                        let _ = tx.send(());
                        let _ = wait
                            .lock()
                            .map_err(|_| Error::Integrity)?
                            .recv_timeout(Duration::from_secs(8));
                    }
                    sink_processed
                        .lock()
                        .map_err(|_| Error::Integrity)?
                        .push(event.frame_sequence);
                }
                FeedInput::Gap {
                    key,
                    channel: crate::SourceChannel::All,
                    ..
                } => {
                    sink_gaps
                        .lock()
                        .map_err(|_| Error::Integrity)?
                        .push(key.symbol);
                }
                _ => {}
            }
            Ok(None)
        });
        let task = tokio::spawn(run_with_sink(config, Some(sink)));
        let mut ws =
            accept_async(timeout(Duration::from_secs(3), server.accept()).await??.0).await?;
        ws.next().await.ok_or("нет подписки")??;
        ws.send(Message::text(r#"{"id":1,"result":null}"#)).await?;
        let btc = include_str!("../../tests/fixtures/binance-aggregate.json");
        ws.send(Message::text(btc)).await?;
        timeout(Duration::from_secs(3), btc_entered).await??;
        let closed = timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    biased;
                    message=ws.next()=>break matches!(message,Some(Ok(Message::Close(_)))|None),
                    _=tokio::time::sleep(Duration::from_millis(2))=>{
                        if ws.send(Message::text(btc)).await.is_err() { break true; }
                    }
                }
            }
        })
        .await;
        release.send(())?;
        stop.send(true)?;
        task.await??;
        assert!(closed.is_ok_and(|value| value));
        let paths = std::fs::read_dir(dir.path())?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "zst"))
            .collect::<Vec<_>>();
        assert_eq!(paths.len(), 1);
        let frames = crate::read_segment(&paths[0])?;
        let manifest: Value =
            serde_json::from_slice(&std::fs::read(paths[0].with_extension("json"))?)?;
        assert_eq!(manifest["end"], "instrument_queue");
        let done = processed.lock().map_err(|_| Error::Integrity)?;
        assert!(!done.is_empty() && done.len() <= 257);
        assert!(done.windows(2).all(|pair| pair[0] + 1 == pair[1]));
        assert!(
            frames.len() > done.len() + 1,
            "unprocessed raw is preserved"
        );
        let all = gaps.lock().map_err(|_| Error::Integrity)?;
        assert_eq!(all.as_slice(), ["BTCUSDT", "ETHUSDT"]);
        Ok(())
    }
}
