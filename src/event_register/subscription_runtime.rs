use super::concurrent_journal_input;
use crate::{
    Error, FeedInput, IngestHandler, IngestListener, IngestResult, InstrumentKey, JournalWriter,
    MarketKind, MarketVenue, RecorderConfig, ResearchObservation, SourceChannel, Venue,
    infrastructure::stream::dynamic::{self, TransportNotice},
    listener::observation::apply_subscription::handler::{
        Declaration, Input, Listener, Operation, Request,
    },
};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};
use uuid::Uuid;

const CAPACITY: usize = 256;
const SNAPSHOT_LEASE: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub enum ApplicationNotice {
    Candidates(Vec<(String, u64)>),
    Research(Box<ResearchObservation>),
    Closed { session: Uuid, reason: &'static str },
}

pub(crate) enum Snapshots {
    External(mpsc::Receiver<Vec<Declaration>>),
    Captured(mpsc::Receiver<(Instant, Vec<Declaration>)>),
}

struct Work {
    input: FeedInput,
    completion: Option<Request>,
}
struct Finished {
    result: IngestResult,
    completion: Option<Request>,
}

fn enqueue(
    queues: &HashMap<InstrumentKey, mpsc::Sender<Work>>,
    key: &InstrumentKey,
    input: FeedInput,
    completion: Option<Request>,
) -> Result<(), Error> {
    queues
        .get(key)
        .ok_or(Error::Integrity)?
        .try_send(Work { input, completion })
        .map_err(|_| Error::Capacity)
}

pub(crate) async fn run(
    config: RecorderConfig,
    application: Listener,
    mut snapshots: Snapshots,
    journal: JournalWriter,
    notices: mpsc::Sender<ApplicationNotice>,
) -> Result<(), Error> {
    if !matches!(config.venue, Venue::Bybit) {
        return Err(Error::Config(
            "Bybit application requires Bybit venue".into(),
        ));
    }
    let listener = Arc::new(IngestListener::new(Arc::new(IngestHandler::default())));
    let journal = Arc::new(Mutex::new(journal));
    let mut queues = HashMap::new();
    let mut workers = JoinSet::new();
    let (results, mut finished) = mpsc::channel::<Finished>(CAPACITY);
    for symbol in ["BTCUSDT", "ETHUSDT"] {
        let key = InstrumentKey {
            venue: MarketVenue::Bybit,
            market: MarketKind::LinearPerpetual,
            symbol: symbol.into(),
        };
        let (tx, mut rx) = mpsc::channel::<Work>(CAPACITY);
        queues.insert(key, tx);
        let listener = listener.clone();
        let journal = journal.clone();
        let results = results.clone();
        workers.spawn_blocking(move || -> Result<(), Error> {
            while let Some(work) = rx.blocking_recv() {
                let result =
                    concurrent_journal_input(&journal, work.input, |input| listener.listen(input))?;
                if work.completion.is_some()
                    || result.request_trade_reconnect
                    || result.request_book_recovery
                    || !result.research_observations.is_empty()
                    || !result.profile_errors.is_empty()
                {
                    results
                        .try_send(Finished {
                            result,
                            completion: work.completion,
                        })
                        .map_err(|_| Error::Capacity)?;
                }
            }
            Ok(())
        });
    }
    drop(results);
    let (commands, control) = mpsc::channel(16);
    let (transport_output, mut transport_notices) = mpsc::channel(CAPACITY);
    let transport = tokio::spawn(dynamic::run(config, control, transport_output, true));
    let started_at = Instant::now();
    let mut snapshot_at = None::<Instant>;
    let mut session = None;
    let mut known = HashSet::new();
    let mut physical = HashSet::new();
    let mut activations = HashMap::<(InstrumentKey, String), Uuid>::new();
    let mut candidates = Vec::new();
    let outcome=async {
        loop {
            if notices.is_closed() || snapshot_at.unwrap_or(started_at).elapsed() >= SNAPSHOT_LEASE {
                return Err(Error::Integrity);
            }
            let mut command=None;
            tokio::select! {
                _ = tokio::time::sleep_until((snapshot_at.unwrap_or(started_at) + SNAPSHOT_LEASE).into()) => {
                    return Err(Error::Integrity);
                }
                snapshot=async {
                    match &mut snapshots {
                        Snapshots::External(rx) => rx.recv().await.map(|rows| (Instant::now(), rows)),
                        Snapshots::Captured(rx) => rx.recv().await,
                    }
                }=>{
                    let (at, rows)=snapshot.ok_or(Error::Integrity)?;
                    if snapshot_at.unwrap_or(started_at).elapsed()>=SNAPSHOT_LEASE || at>Instant::now() || at.elapsed()>=SNAPSHOT_LEASE || snapshot_at.is_some_and(|previous| at<previous) {
                        return Err(Error::Integrity);
                    }
                    command=Some(Input::Snapshot(rows));
                    snapshot_at=Some(at);
                }
                next=transport_notices.recv()=>{
                    match next.ok_or(Error::Integrity)? {
                        TransportNotice::Connected { session:id }=>{
                            if session.replace(id).is_some() { return Err(Error::Integrity); }
                            command=Some(Input::Connected(id));
                        }
                        TransportNotice::Acknowledged { request,accepted,frame_sequence,received_at,at }=>{
                            if session!=Some(request.session) || !accepted {
                                return Err(Error::Integrity);
                            }
                            let subscribe=match request.operation {
                                Operation::Subscribe=>true,
                                Operation::Unsubscribe=>false,
                                _=>return Err(Error::Integrity),
                            };
                            if subscribe {
                                if !physical.insert(request.key.clone()) { return Err(Error::Integrity); }
                                known.insert(request.key.clone());
                            } else if !physical.remove(&request.key) {
                                return Err(Error::Integrity);
                            }
                            enqueue(&queues,&request.key,FeedInput::SubscriptionBoundary {
                                key:request.key.clone(),session_id:request.session,request_id:request.id,
                                subscribe,frame_sequence,received_at,at,
                            },Some(request.clone()))?;
                        }
                        TransportNotice::Data { key,session:id,frame_sequence,received_at,events,at }=>{
                            if session!=Some(id) || !physical.contains(&key) { return Err(Error::Integrity); }
                            for event in events {
                                if event.session_id!=id || event.frame_sequence!=frame_sequence
                                    || event.received_at!=Some(received_at) || InstrumentKey::from(&event)!=key {
                                    return Err(Error::Integrity);
                                }
                                enqueue(&queues,&key,FeedInput::TimedEvent { event:Box::new(event),at },None)?;
                            }
                        }
                        TransportNotice::Tick { session:id,at }=>{
                            if session!=Some(id) { return Err(Error::Integrity); }
                            for key in &physical {
                                enqueue(&queues,key,FeedInput::Tick {key:key.clone(),session_id:id,at},None)?;
                            }
                        }
                        TransportNotice::Closed {session:id,reason}=>{
                            if session!=Some(id) && session.is_some() { return Err(Error::Integrity); }
                            for key in &known {
                                let input=if reason=="shutdown" {
                                    FeedInput::End {key:key.clone(),session_id:id}
                                } else {
                                    FeedInput::Gap {key:key.clone(),session_id:id,channel:SourceChannel::All}
                                };
                                enqueue(&queues,key,input,None)?;
                            }
                            return Ok((id,reason));
                        }
                    }
                }
                next=finished.recv()=>{
                    let Finished {result,completion}=next.ok_or(Error::Integrity)?;
                    if let Some(request)=completion {
                        if result.ignored || result.session_id!=request.session || result.key!=request.key {
                            return Err(Error::Integrity);
                        }
                        command=Some(Input::Acknowledged(request));
                    }
                    if result.request_trade_reconnect || result.request_book_recovery || !result.profile_errors.is_empty() {
                        return Err(Error::Integrity);
                    }
                    for observation in result.research_observations {
                        notices.try_send(ApplicationNotice::Research(Box::new(observation))).map_err(|_|Error::Capacity)?;
                    }
                }
                _=workers.join_next()=>{
                    return Err(Error::Integrity);
                }
            }
            if let Some(command)=command {
                let deadline = (snapshot_at.unwrap_or(started_at) + SNAPSHOT_LEASE).min(Instant::now() + Duration::from_secs(2));
                let update=tokio::time::timeout_at(deadline.into(), application.listen(command)).await
                    .map_err(|_|Error::Integrity)?.map_err(|_|Error::Integrity)?;
                if Instant::now()>=deadline { return Err(Error::Integrity); }
                for planned in update.requests {
                    let request=planned.request;
                    match &request.operation {
                        Operation::Subscribe|Operation::Unsubscribe=>{
                            commands.try_send(request).map_err(|_|Error::Capacity)?;
                        }
                        Operation::StartProfile(name)=>{
                            let at=Instant::now();
                            let received_ms=i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos().div_euclid(1_000_000)).map_err(|_|Error::Integrity)?;
                            let definition=planned.config.ok_or(Error::Integrity)?;
                            if activations.insert((request.key.clone(),name.clone()),request.id).is_some() { return Err(Error::Integrity); }
                            enqueue(&queues,&request.key,FeedInput::ActivateProfile { key:request.key.clone(),session_id:request.session,name:name.clone(),
                                config:definition,activation_id:request.id,at,received_ms },Some(request.clone()))?;
                        }
                        Operation::StopProfile(name)=>{
                            let activation_id=activations.remove(&(request.key.clone(),name.clone())).ok_or(Error::Integrity)?;
                            enqueue(&queues,&request.key,FeedInput::DeactivateProfile {key:request.key.clone(),session_id:request.session,name:name.clone(),activation_id},Some(request.clone()))?;
                        }
                    }
                }
                let next=update.candidates;
                if next!=candidates {
                    notices.try_send(ApplicationNotice::Candidates(next.clone())).map_err(|_|Error::Capacity)?;
                    candidates=next;
                }
            }
        }
    }.await;
    if !candidates.is_empty() {
        let _ = notices.try_send(ApplicationNotice::Candidates(Vec::new()));
    }
    drop(commands);
    drop(transport_notices);
    drop(queues);
    let mut clean = outcome.is_ok();
    if !clean {
        journal.lock().map_err(|_| Error::Integrity)?.invalidate();
    }
    while !workers.is_empty() {
        tokio::select! {
            result=workers.join_next()=> clean &= matches!(result, Some(Ok(Ok(())))),
            Some(_)=finished.recv()=>{},
        }
    }
    clean &= matches!(transport.await, Ok(Ok(())));
    if !clean {
        journal.lock().map_err(|_| Error::Integrity)?.invalidate();
        return Err(outcome.err().unwrap_or(Error::Integrity));
    }
    let (session, reason) = outcome?;
    journal.lock().map_err(|_| Error::Integrity)?.finish()?;
    notices
        .try_send(ApplicationNotice::Closed { session, reason })
        .map_err(|_| Error::Capacity)?;
    Ok(())
}
