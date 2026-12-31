use super::{Input, Protocol, Status};
use crate::{RecorderConfig, infrastructure::archive::writer::RawFrame};
use futures_util::{SinkExt, StreamExt};
use std::{sync::atomic::Ordering, time::Duration};
use time::OffsetDateTime;
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep_until, timeout},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use uuid::Uuid;

pub(super) async fn receive(
    config: &mut RecorderConfig,
    protocol: &Protocol,
    session_id: Uuid,
    tx: mpsc::Sender<Input>,
    mut status: watch::Receiver<Status>,
    mut requests: mpsc::Receiver<serde_json::Value>,
    mut controls: Option<
        mpsc::Receiver<crate::observation::entity::subscription::application::Request>,
    >,
) -> (&'static str, u64) {
    let dynamic = controls.is_some();
    let adapter_version = if dynamic {
        format!(
            "{}{}",
            env!("CARGO_PKG_VERSION"),
            crate::infrastructure::bybit::control::ARCHIVE_ADAPTER_SUFFIX
        )
    } else {
        env!("CARGO_PKG_VERSION").to_owned()
    };
    if *config.shutdown.borrow() {
        return ("shutdown", 0);
    }
    let mut sequence = 0;
    let result = tokio::select! {
        _=config.shutdown.changed()=>return ("shutdown",0),
        result=timeout(Duration::from_secs(10),connect_async(&config.endpoint))=>result,
    };
    let Ok(Ok((mut socket, _))) = result else {
        if let Ok(Err(error)) = result {
            tracing::warn!(venue=%config.venue,%session_id,%error,"Ошибка подключения");
        }
        return ("connect", 0);
    };
    config.connected.store(true, Ordering::Release);
    if dynamic && tx.try_send(Input::Connected).is_err() {
        return ("queue", 0);
    }
    for request in &protocol.requests {
        let send = socket.send(Message::text(request.to_string()));
        if !matches!(timeout(Duration::from_secs(5), send).await, Ok(Ok(()))) {
            return ("subscribe", 0);
        }
    }
    let mut deadline = Instant::now() + Duration::from_secs(if dynamic { 40 } else { 10 });
    let mut ping = Instant::now() + Duration::from_secs(20);
    let mut pong_deadline = None;
    let mut pong = 0;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let reason = loop {
        tokio::select! {
            biased;
            _=config.shutdown.changed()=>break "shutdown",
            changed=status.changed()=>{
                let state=*status.borrow_and_update();
                if let Some(reason)=state.control_failure {break reason;}
                if state.queue_overflow {break "instrument_queue";}
                if state.worker_failed {break "instrument_worker";}
                if changed.is_err() || state.rejected {break "protocol";}
                if state.reconnect_trades {break "trades_recovery";}
                if !dynamic && state.ack==3 && !config.ready.swap(true,Ordering::AcqRel){
                    tracing::info!(venue=%config.venue,%session_id,state="ready","Подписки подтверждены");
                    deadline=Instant::now()+Duration::from_secs(40);
                }
                if state.pong>pong {pong=state.pong;pong_deadline=None;}
            }
            _=sleep_until(deadline)=>break "timeout",
            _=sleep_until(pong_deadline.unwrap_or(deadline)), if pong_deadline.is_some()=>break "pong_timeout",
            _=sleep_until(ping), if protocol.ping.is_some()=>{
                if let Some(request)=&protocol.ping {
                    let send=socket.send(Message::text(request.to_string()));
                    if !matches!(timeout(Duration::from_secs(5),send).await,Ok(Ok(()))){break "ping";}
                    pong_deadline=Some(Instant::now()+Duration::from_secs(10));
                    ping=Instant::now()+Duration::from_secs(20);
                }
            }
            command=async { match controls.as_mut() { Some(rx)=>rx.recv().await, None=>std::future::pending().await } }, if dynamic=>{
                let Some(command)=command else {break "control_closed";};
                if tx.try_send(Input::Control(command,sequence,OffsetDateTime::now_utc(),std::time::Instant::now())).is_err(){break "queue";}
            }
            Some(request)=requests.recv()=>{
                if !matches!(timeout(Duration::from_secs(5),socket.send(Message::text(request.to_string()))).await,Ok(Ok(()))){break if dynamic {"control_send"} else {"recovery_send"};}
                if dynamic && tx.try_send(Input::Sent(request,sequence,OffsetDateTime::now_utc(),std::time::Instant::now())).is_err(){break "queue";}
            }
            _=tick.tick()=>{ if tx.try_send(Input::Tick(std::time::Instant::now())).is_err(){break "queue";} }
            item=socket.next()=>{
                let received_at=OffsetDateTime::now_utc();
                match item {
                    Some(Ok(Message::Text(text)))=>{
                        sequence+=1;
                        let frame=RawFrame{venue:config.venue,session_id,sequence,received_at,adapter_version:adapter_version.clone(),payload:text.to_string()};
                        if tx.try_send(Input::Frame(frame,std::time::Instant::now())).is_err(){break "queue";}
                        if dynamic || config.ready.load(Ordering::Acquire){deadline=Instant::now()+Duration::from_secs(40);}
                    }
                    Some(Ok(Message::Ping(_)))=>{
                        if !matches!(timeout(Duration::from_secs(5),socket.flush()).await,Ok(Ok(()))){break "ping";}
                    }
                    Some(Ok(Message::Pong(_)))=>{}
                    _=>break "disconnect",
                }
            }
        }
    };
    config.ready.store(false, Ordering::Release);
    drop(tx);
    let _ = timeout(Duration::from_secs(2), socket.close(None)).await;
    (reason, sequence)
}
