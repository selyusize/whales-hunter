use super::{
    archive::writer::{RawFrame, Writer},
    binance, bybit, coinbase, hyperliquid,
};
use crate::{Error, RecorderConfig, Venue};
pub(crate) mod feed;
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
    Frame(RawFrame, Instant),
    Tick(Instant),
}

#[derive(Default, Clone, Copy)]
struct Status {
    ack: u8,
    pong: u64,
    rejected: bool,
    reconnect_trades: bool,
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
    );
    while !*config.shutdown.borrow() {
        let session_id = Uuid::new_v4();
        if let Some(sink) = &sink {
            feed::begin(sink, venue, session_id)?;
        }
        tracing::info!(%venue,%session_id,state="connecting","Подключение публичного потока");
        let (tx, mut rx) = mpsc::channel::<Input>(256);
        let (feedback, status) = watch::channel(Status::default());
        let (outbound, requests) = mpsc::channel::<Value>(8);
        let parse = protocol.parse;
        let worker_sink = sink.clone();
        let recorded = config.recorded.clone();
        let span = tracing::Span::current();
        let worker = tokio::task::spawn_blocking(move || -> Result<_, Error> {
            let _guard = span.enter();
            let mut recovery = recovery::Recovery::new(venue);
            while let Some(input) = rx.blocking_recv() {
                let (frame, at) = match input {
                    Input::Frame(frame, at) => (frame, at),
                    Input::Tick(at) => {
                        if let Some(sink) = &worker_sink {
                            for request in feed::tick(sink, venue, session_id, at)? {
                                match request {
                                    feed::RecoveryRequest::Trades(symbol) => {
                                        if !feedback.borrow().reconnect_trades {
                                            tracing::warn!(%venue,%session_id,%symbol,"Восстановление сделок через новую сессию");
                                            feedback.send_modify(|s| s.reconnect_trades = true);
                                        }
                                    }
                                    feed::RecoveryRequest::Book(symbol) => {
                                        if !feedback.borrow().reconnect_trades {
                                            recovery
                                                .request(symbol, at, &outbound, sink, session_id)?;
                                        }
                                    }
                                }
                            }
                        }
                        continue;
                    }
                };
                let queue_lag = at.elapsed();
                let depth = rx.len() + 1;
                writer.append(&frame)?;
                recorded.store(true, Ordering::Release);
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
                            for request in
                                feed::ingest(sink, &frame, channel, value, at, &mut report)?
                            {
                                match request {
                                    feed::RecoveryRequest::Trades(symbol) => {
                                        if !feedback.borrow().reconnect_trades {
                                            tracing::warn!(%venue,%session_id,%symbol,"Восстановление сделок через новую сессию");
                                            feedback.send_modify(|s| s.reconnect_trades = true);
                                        }
                                    }
                                    feed::RecoveryRequest::Book(symbol) => {
                                        if !feedback.borrow().reconnect_trades {
                                            recovery
                                                .request(symbol, at, &outbound, sink, session_id)?;
                                        }
                                    }
                                }
                            }
                        }
                        report.periodic(&writer)?;
                    }
                }
            }
            Ok((writer, report))
        });
        let (reason, sequence) =
            session::receive(&mut config, &protocol, session_id, tx, status, requests).await;
        config.connected.store(false, Ordering::Release);
        config.ready.store(false, Ordering::Release);
        let finished = worker.await;
        config.recorded.store(false, Ordering::Release);
        let finished = finished?;
        if let Some(sink) = &sink {
            feed::finish(sink, venue, session_id, reason)?;
        }
        (writer, report) = finished?;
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
        if *config.shutdown.borrow() {
            break;
        }
        if sequence > 100 && reason != "trades_recovery" {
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
