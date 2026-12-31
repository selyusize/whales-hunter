use super::{Event, Input, Status, session};
pub use crate::observation::port::subscription_transport::TransportNotice;
use crate::{
    Error, RecorderConfig, Venue,
    infrastructure::{
        archive::writer::Writer,
        bybit::{
            control::{Control, Response},
            decode::decode,
            socket,
        },
    },
    observation::entity::{
        journal_input::journal_input::TransportCommand,
        subscription::application::{Operation, Request},
    },
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

pub async fn run_bybit_transport(
    config: RecorderConfig,
    controls: mpsc::Receiver<Request>,
    notices: mpsc::Sender<TransportNotice>,
) -> Result<(), Error> {
    run(config, controls, notices, false).await
}

pub(crate) async fn run(
    mut config: RecorderConfig,
    controls: mpsc::Receiver<Request>,
    notices: mpsc::Sender<TransportNotice>,
    ticks: bool,
) -> Result<(), Error> {
    if !matches!(config.venue, Venue::Bybit) {
        return Err(Error::Config("Bybit transport requires Bybit venue".into()));
    }
    let session_id = Uuid::new_v4();
    let mut protocol = socket::protocol();
    protocol.requests.clear();
    let parse = protocol.parse;
    let (tx, mut rx) = mpsc::channel::<Input>(256);
    let (feedback, status) = watch::channel(Status::default());
    let (outbound, requests) = mpsc::channel::<Value>(8);
    let mut writer = Writer::new(
        config.dir.clone(),
        config.archives.clone(),
        config.budget,
        config.archive_gate.clone(),
    )?;
    let recorded = config.recorded.clone();
    let notify = notices.clone();
    let final_status = feedback.clone();
    let worker = tokio::task::spawn_blocking(move || -> Result<_, Error> {
        let mut control = Control::new(session_id);
        let mut raw_digest = Sha256::new();
        let mut failure = None;
        while let Some(input) = rx.blocking_recv() {
            writer.check_storage()?;
            let frame = match input {
                Input::Frame(frame, at) => {
                    writer.append_hashed(&frame, &mut raw_digest)?;
                    recorded.store(true, Ordering::Release);
                    Some((frame, at))
                }
                Input::Connected => {
                    if failure.is_none()
                        && notify
                            .try_send(TransportNotice::Connected {
                                session: session_id,
                            })
                            .is_err()
                    {
                        failure = Some("control_notice");
                    }
                    None
                }
                Input::Control(request, after_frame, captured_at, at) => {
                    if failure.is_none() {
                        match control.request(request.clone(), at) {
                            Ok(Some(message)) => {
                                if ticks
                                    && notify
                                        .try_send(TransportNotice::Command(TransportCommand {
                                            key: request.key.clone(),
                                            session_id,
                                            request_id: request.id,
                                            subscribe: request.operation == Operation::Subscribe,
                                            sent: false,
                                            after_frame,
                                            captured_at,
                                            at,
                                            payload: message.to_string(),
                                        }))
                                        .is_err()
                                {
                                    failure = Some("control_notice");
                                } else if outbound.try_send(message).is_err() {
                                    failure = Some("control_send");
                                }
                            }
                            Ok(None) => {}
                            Err(_) => failure = Some("control_request"),
                        }
                    }
                    None
                }
                Input::Sent(message, after_frame, captured_at, at) => {
                    if failure.is_none() {
                        match control.sent(&message) {
                            Ok(request) => {
                                if ticks
                                    && notify
                                        .try_send(TransportNotice::Command(TransportCommand {
                                            key: request.key,
                                            session_id,
                                            request_id: request.id,
                                            subscribe: request.operation == Operation::Subscribe,
                                            sent: true,
                                            after_frame,
                                            captured_at,
                                            at,
                                            payload: message.to_string(),
                                        }))
                                        .is_err()
                                {
                                    failure = Some("control_notice");
                                }
                            }
                            Err(_) => failure = Some("control_send"),
                        }
                    }
                    None
                }
                Input::Tick(at) => {
                    if failure.is_none() {
                        if notify.is_closed() {
                            failure = Some("control_notice");
                        } else if control.expired(at) {
                            failure = Some("subscription_timeout");
                        } else if ticks
                            && notify
                                .try_send(TransportNotice::Tick {
                                    session: session_id,
                                    at,
                                })
                                .is_err()
                        {
                            failure = Some("control_notice");
                        }
                    }
                    None
                }
            };
            if failure.is_none()
                && let Some((frame, at)) = frame
            {
                match serde_json::from_str::<Value>(&frame.payload) {
                    Err(_) => failure = Some("protocol"),
                    Ok(value) => match control.response(&value, at) {
                        Response::Stale => {}
                        Response::Ack { request, accepted } => {
                            if notify
                                .try_send(TransportNotice::Acknowledged {
                                    request,
                                    accepted,
                                    frame_sequence: frame.sequence,
                                    received_at: frame.received_at,
                                    at,
                                })
                                .is_err()
                            {
                                failure = Some("control_notice");
                            } else if !accepted {
                                failure = Some("subscription_ack");
                            }
                        }
                        Response::NotControl => match parse(&value) {
                            Event::Pong => feedback.send_modify(|s| s.pong += 1),
                            Event::Data(channel, _) if socket::CHANNELS.contains(&channel) => {
                                if let Some(key) = value["topic"]
                                    .as_str()
                                    .and_then(|topic| topic.rsplit_once('.'))
                                    .and_then(|(_, symbol)| control.admitted(symbol))
                                {
                                    match decode(&frame) {
                                        Ok(events) => {
                                            if notify
                                                .try_send(TransportNotice::Data {
                                                    key: key.clone(),
                                                    session: session_id,
                                                    frame_sequence: frame.sequence,
                                                    received_at: frame.received_at,
                                                    events,
                                                    at,
                                                })
                                                .is_err()
                                            {
                                                failure = Some("control_notice");
                                            }
                                        }
                                        Err(_) => failure = Some("decode"),
                                    }
                                }
                            }
                            _ => failure = Some("protocol"),
                        },
                    },
                }
            }
            if let Some(reason) = failure {
                feedback.send_modify(|s| s.control_failure = Some(reason));
            }
        }
        Ok((writer, hex::encode(raw_digest.finalize())))
    });
    let (reason, last_frame) = session::receive(
        &mut config,
        &protocol,
        session_id,
        tx,
        status,
        requests,
        Some(controls),
    )
    .await;
    config.connected.store(false, Ordering::Release);
    config.ready.store(false, Ordering::Release);
    let result = worker.await;
    config.recorded.store(false, Ordering::Release);
    let (mut writer, frames_sha256) = result??;
    let reason = final_status.borrow().control_failure.unwrap_or(reason);
    tokio::task::spawn_blocking(move || writer.close(reason)).await??;
    notices
        .try_send(TransportNotice::Closed {
            session: session_id,
            last_frame,
            frames_sha256,
            reason,
        })
        .map_err(|_| Error::Integrity)?;
    Ok(())
}
