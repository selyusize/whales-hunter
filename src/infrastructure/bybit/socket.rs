use super::super::stream::{Event, Protocol};
use crate::{Error, RecorderConfig};
use serde_json::{Value, json};

pub async fn record(config: RecorderConfig) -> Result<(), Error> {
    super::super::stream::run(config).await
}

pub(crate) const CHANNELS: [&str; 4] = ["publicTrade", "orderbook.50", "tickers", "allLiquidation"];

pub(crate) fn subscription_message(
    operation: &str,
    channels: &[&str],
    symbols: &[&str],
    id: &str,
) -> Value {
    let args: Vec<_> = channels
        .iter()
        .flat_map(|name| symbols.iter().map(move |symbol| format!("{name}.{symbol}")))
        .collect();
    json!({"op":operation,"args":args,"req_id":id})
}

pub(crate) fn protocol() -> Protocol {
    Protocol {
        channels: CHANNELS.to_vec(),
        requests: vec![subscription_message(
            "subscribe",
            &CHANNELS,
            &["BTCUSDT", "ETHUSDT"],
            "1",
        )],
        ping: Some(json!({"op":"ping"})),
        parse: |v: &Value| {
            if v["op"] == "subscribe" {
                return if v["success"] == true && v["req_id"] == "1" {
                    Event::Ack(3)
                } else {
                    Event::Rejected
                };
            }
            if v["op"] == "pong"
                || (v["op"] == "ping" && v["ret_msg"] == "pong" && v["success"] == true)
            {
                return Event::Pong;
            }
            let Some((channel, symbol)) = v["topic"].as_str().and_then(|s| s.rsplit_once('.'))
            else {
                return Event::Rejected;
            };
            if !matches!(symbol, "BTCUSDT" | "ETHUSDT") {
                return Event::Rejected;
            }
            Event::Data(channel, v["ts"].as_i64())
        },
    }
}
