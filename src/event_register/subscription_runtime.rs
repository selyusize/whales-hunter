use super::concurrent_journal_input;
use crate::{
    Error, FeedInput, FlowDetector, IngestHandler, IngestListener, IngestResult, InstrumentKey,
    JournalWriter, MarketData, MarketKind, MarketVenue, ObservationReceipt, Quality,
    RecorderConfig, ResearchObservation, SourceChannel, Venue,
    infrastructure::stream::dynamic::{self, TransportNotice},
    listener::observation::apply_subscription::handler::{
        Declaration, Input, Listener, Operation, Request,
    },
    listener::observation::publish_status::handler::{
        Binding, Instrument, Listener as StatusListener, SourceGeneration, State, StatusInput,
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
    BoundResearch {
        observation: Box<ResearchObservation>,
        source_generation: SourceGeneration,
        candidates: Vec<(String, u64)>,
        receipt: Box<ObservationReceipt>,
    },
    Closed {
        session: Uuid,
        reason: &'static str,
    },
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
    receipts: Vec<ObservationReceipt>,
    completion: Option<Request>,
    generation: Option<Uuid>,
    last_trade: Option<time::OffsetDateTime>,
    observed_at: Instant,
}
struct SourceView {
    session_id: Uuid,
    transport_ready: bool,
    flow_usable: bool,
    trades_quality: Quality,
    named_detectors: HashMap<String, (bool, bool, bool)>,
    generation: Option<Uuid>,
    last_trade: Option<time::OffsetDateTime>,
    observed_at: Instant,
}

async fn publish_status(
    status: &StatusListener,
    session: Uuid,
    sequence: &mut u64,
    bindings: &[Binding],
    views: &HashMap<InstrumentKey, SourceView>,
    physical: &HashMap<InstrumentKey, Uuid>,
    activations: &HashMap<(InstrumentKey, String), Uuid>,
) -> Result<(), Error> {
    let mut rows = Vec::new();
    for binding in bindings {
        let Some(view) = views.get(&binding.key) else {
            continue;
        };
        let Some(generation) = physical.get(&binding.key).copied() else {
            continue;
        };
        let Some(activation) = activations
            .get(&(binding.key.clone(), binding.profile.clone()))
            .copied()
        else {
            continue;
        };
        if view.generation != Some(generation)
            || view.session_id != session
            || view.observed_at.elapsed() >= Duration::from_secs(2)
        {
            continue;
        }
        let ready = view.named_detectors.get(&binding.profile);
        let state = if !view.transport_ready {
            State::Connecting
        } else {
            match view.trades_quality {
                Quality::Connecting | Quality::WarmingUp => State::WarmingUp,
                Quality::Degraded => State::Degraded,
                Quality::Recovering => State::Recovering,
                Quality::Stale => State::Stale,
                Quality::Ready
                    if view.flow_usable
                        && view.last_trade.is_some()
                        && ready.is_some_and(|r| {
                            r.0 && (!binding.single || r.1) && (!binding.net || r.2)
                        }) =>
                {
                    State::Complete
                }
                Quality::Ready => State::WarmingUp,
            }
        };
        rows.push(Instrument {
            id: binding.id.clone(),
            revision: binding.revision,
            symbol: binding.key.symbol.clone(),
            generation,
            activation,
            state,
            last_successful_frame: view.last_trade,
        });
    }
    *sequence = sequence.checked_add(1).ok_or(Error::Integrity)?;
    tokio::time::timeout(
        Duration::from_secs(2),
        status.listen(StatusInput::Replace {
            session,
            sequence: *sequence,
            captured_at: time::OffsetDateTime::now_utc(),
            rows,
        }),
    )
    .await
    .map_err(|_| Error::Integrity)?
    .map_err(|_| Error::Integrity)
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
    status: Option<StatusListener>,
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
    let collect_status = status.is_some();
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
            let mut generation = None;
            let mut last_trade = None;
            while let Some(work) = rx.blocking_recv() {
                let (at, trade, boundary, tick) = match &work.input {
                    FeedInput::SubscriptionBoundary {
                        request_id,
                        subscribe,
                        at,
                        ..
                    } => (*at, None, Some(subscribe.then_some(*request_id)), false),
                    FeedInput::TimedEvent { event, at } => (
                        *at,
                        if matches!(event.data, MarketData::Trade(_)) {
                            event.received_at
                        } else {
                            None
                        },
                        None,
                        false,
                    ),
                    FeedInput::Tick { at, .. } => (*at, None, None, true),
                    FeedInput::ActivateProfile { at, .. } => (*at, None, None, false),
                    _ => (Instant::now(), None, None, false),
                };
                let (result, receipts) =
                    concurrent_journal_input(&journal, work.input, |input| listener.listen(input))?;
                if !result.ignored {
                    if let Some(next) = boundary {
                        generation = next;
                        last_trade = None;
                    }
                    if !result.transport_ready
                        || matches!(
                            result.trades_quality,
                            Quality::Degraded | Quality::Recovering | Quality::Stale
                        )
                    {
                        if !result.transport_ready {
                            last_trade = None;
                            generation = None;
                        }
                    } else if let Some(frame) = trade
                        && result.reason.is_none()
                        && last_trade.is_none_or(|last| last <= frame)
                    {
                        last_trade = Some(frame);
                    }
                }
                if (collect_status && (tick || result.changed))
                    || work.completion.is_some()
                    || result.request_trade_reconnect
                    || result.request_book_recovery
                    || !result.research_observations.is_empty()
                    || !result.profile_errors.is_empty()
                {
                    results
                        .try_send(Finished {
                            result,
                            receipts,
                            completion: work.completion,
                            generation,
                            last_trade,
                            observed_at: at,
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
    let mut physical = HashMap::new();
    let mut bindings = Vec::<Binding>::new();
    let mut views = HashMap::<InstrumentKey, SourceView>::new();
    let mut status_claimed = false;
    let mut sequence = 0;
    let mut refresh = tokio::time::interval(Duration::from_secs(1));
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut activations = HashMap::<(InstrumentKey, String), Uuid>::new();
    let mut candidates = Vec::new();
    let outcome=async {
        loop {
            if notices.is_closed() || snapshot_at.unwrap_or(started_at).elapsed() >= SNAPSHOT_LEASE {
                return Err(Error::Integrity);
            }
            let mut command=None;
            let mut refresh_status=false;
            let mut research_notices=Vec::new();
            tokio::select! {
                _ = tokio::time::sleep_until((snapshot_at.unwrap_or(started_at) + SNAPSHOT_LEASE).into()) => {
                    return Err(Error::Integrity);
                }
                _=refresh.tick(),if status_claimed=>{refresh_status=true;}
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
                            if let Some(status)=&status {
                                tokio::time::timeout(Duration::from_secs(2),status.listen(StatusInput::Claim{session:id})).await.map_err(|_|Error::Integrity)?.map_err(|_|Error::Integrity)?;
                                status_claimed=true;
                            }
                            command=Some(Input::Connected(id));
                        }
                        TransportNotice::Command(capture)=>{
                            if session!=Some(capture.session_id) { return Err(Error::Integrity); }
                            journal.lock().map_err(|_|Error::Integrity)?.append_transport(capture)?;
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
                                if physical.insert(request.key.clone(),request.id).is_some() { return Err(Error::Integrity); }
                                known.insert(request.key.clone());
                            } else if physical.remove(&request.key).is_none() {
                                return Err(Error::Integrity);
                            }
                            enqueue(&queues,&request.key,FeedInput::SubscriptionBoundary {
                                key:request.key.clone(),session_id:request.session,request_id:request.id,
                                subscribe,frame_sequence,received_at,at,
                            },Some(request.clone()))?;
                        }
                        TransportNotice::Data { key,session:id,frame_sequence,received_at,events,at }=>{
                            if session!=Some(id) || !physical.contains_key(&key) { return Err(Error::Integrity); }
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
                            for key in physical.keys() {
                                enqueue(&queues,key,FeedInput::Tick {key:key.clone(),session_id:id,at},None)?;
                            }
                        }
                        TransportNotice::Closed {session:id,last_frame,frames_sha256,reason}=>{
                            if session!=Some(id) && session.is_some() { return Err(Error::Integrity); }
                            journal.lock().map_err(|_|Error::Integrity)?.append(
                                crate::observation::entity::journal_input::journal_input::CapturedInput::TransportClosed {
                                    session_id:id,last_frame,frames_sha256,reason:reason.into()
                                }, &())?;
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
                    let Finished {result,receipts,completion,generation,last_trade,observed_at}=next.ok_or(Error::Integrity)?;
                    if status_claimed && !result.ignored {
                        if result.changed { refresh_status=true; }
                        views.insert(result.key.clone(),SourceView{session_id:result.session_id,transport_ready:result.transport_ready,flow_usable:result.flow_usable,trades_quality:result.trades_quality,named_detectors:result.named_detectors.iter().map(|(name,r)|(name.clone(),(r.profile_configured,r.single_eligible,r.net_eligible))).collect(),generation,last_trade,observed_at});
                    }
                    if let Some(request)=completion {
                        if result.ignored || result.session_id!=request.session || result.key!=request.key {
                            return Err(Error::Integrity);
                        }
                        command=Some(Input::Acknowledged(request));
                    }
                    if result.request_trade_reconnect || result.request_book_recovery || !result.profile_errors.is_empty() {
                        return Err(Error::Integrity);
                    }
                    if receipts.len()!=result.research_observations.len() {
                        return Err(Error::Integrity);
                    }
                    for (observation,receipt) in result.research_observations.into_iter().zip(receipts) {
                        let binding = if status_claimed && !result.ignored && result.flow_usable && last_trade.is_some()
                            && session==Some(result.session_id) && observed_at.elapsed()<Duration::from_secs(2)
                            && let (Some(generation),Some(activation),Some(profile))=(generation,observation.activation_id,observation.profile_name.as_ref())
                            && physical.get(&observation.key)==Some(&generation)
                            && activations.get(&(observation.key.clone(),profile.clone()))==Some(&activation)
                            && observation.key==result.key
                            && let Some(ready)=result.named_detectors.get(profile)
                            && ready.profile_configured
                        {
                            let matched=bindings.iter().filter(|b|b.key==observation.key && b.profile==*profile &&
                                (!b.single||ready.single_eligible) && (!b.net||ready.net_eligible) &&
                                observation.signals.iter().any(|signal|match signal.detector {
                                    FlowDetector::Single=>b.single,FlowDetector::Net=>b.net,
                                })
                            ).map(|b|(b.id.clone(),b.revision)).collect::<Vec<_>>();
                            (!matched.is_empty()).then_some((SourceGeneration{session:result.session_id,generation,activation},matched))
                        } else {None};
                        research_notices.push(match binding {
                            Some((source_generation,candidates))=>{
                                refresh_status=true;
                                ApplicationNotice::BoundResearch{observation:Box::new(observation),source_generation,candidates,receipt:Box::new(receipt)}
                            }
                            None=>ApplicationNotice::Research(Box::new(observation)),
                        });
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
                bindings=update.bindings;
                if let Some(status)=&status && status_claimed{
                    publish_status(status,session.ok_or(Error::Integrity)?,&mut sequence,&bindings,&views,&physical,&activations).await?;
                    refresh_status=false;
                }
                let next=update.candidates;
                if next!=candidates {
                    notices.try_send(ApplicationNotice::Candidates(next.clone())).map_err(|_|Error::Capacity)?;
                    candidates=next;
                }
            }
            if refresh_status && let Some(status)=&status && status_claimed {
                publish_status(status,session.ok_or(Error::Integrity)?,&mut sequence,&bindings,&views,&physical,&activations).await?;
            }
            for notice in research_notices {
                notices.try_send(notice).map_err(|_|Error::Capacity)?;
            }
        }
    }.await;
    if status_claimed && let (Some(status), Some(session)) = (&status, session) {
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            status.listen(StatusInput::Release { session }),
        )
        .await;
    }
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
