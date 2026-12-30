use super::{
    archive::writer::{RawFrame, Writer},
    binance, bybit, coinbase, hyperliquid,
};
use crate::{Error, RecorderConfig, Venue};
mod report;
mod session;
use serde_json::Value;
use std::time::Duration;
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

#[derive(Default, Clone, Copy)]
struct Status {
    ack: u8,
    pong: u64,
    rejected: bool,
}

pub(crate) async fn run(mut config: RecorderConfig) -> Result<(), Error> {
    let venue = config.venue;
    let protocol = match venue {
        Venue::Bybit => bybit::socket::protocol(),
        Venue::Binance => binance::socket::protocol(),
        Venue::Coinbase => coinbase::socket::protocol(),
        Venue::Hyperliquid => hyperliquid::socket::protocol(),
    };
    let mut report = report::Report::new(venue, &protocol.channels);
    let mut retries = 0;
    let mut writer = Writer::new(
        config.dir.clone(),
        config.archives.clone(),
        config.budget,
        config.archive_gate.clone(),
    );
    while !*config.shutdown.borrow() {
        let session_id = Uuid::new_v4();
        tracing::info!(%venue,%session_id,state="connecting","Подключение публичного потока");
        let (tx, mut rx) = mpsc::channel::<RawFrame>(256);
        let (feedback, status) = watch::channel(Status::default());
        let parse = protocol.parse;
        let span = tracing::Span::current();
        let worker = tokio::task::spawn_blocking(move || -> Result<_, Error> {
            let _guard = span.enter();
            while let Some(frame) = rx.blocking_recv() {
                writer.append(&frame)?;
                let json = serde_json::from_str::<Value>(&frame.payload);
                let event = json.as_ref().map_or(Event::Rejected, parse);
                match event {
                    Event::Ack(bits) => {
                        feedback.send_modify(|s| s.ack |= bits);
                    }
                    Event::Pong => {
                        feedback.send_modify(|s| s.pong += 1);
                    }
                    Event::Rejected => {
                        feedback.send_modify(|s| s.rejected = true);
                    }
                    Event::Data(channel, ms) => {
                        if !report.count(&frame, channel, ms, &writer)? {
                            feedback.send_modify(|s| s.rejected = true);
                        }
                    }
                }
            }
            Ok((writer, report))
        });
        let (reason, sequence) =
            session::receive(&mut config, &protocol, session_id, tx, status).await;
        (writer, report) = worker.await??;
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
        if sequence > 100 {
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
