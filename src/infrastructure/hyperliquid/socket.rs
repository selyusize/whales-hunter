use super::super::stream::{Event, Protocol};
use serde_json::{Value, json};

pub(crate) fn protocol() -> Protocol {
    Protocol {
        channels: vec!["trades"],
        requests: ["BTC", "ETH"]
            .map(|coin| json!({"method":"subscribe","subscription":{"type":"trades","coin":coin}}))
            .to_vec(),
        ping: Some(json!({"method":"ping"})),
        parse: |v: &Value| match v["channel"].as_str() {
            Some("subscriptionResponse")
                if v["data"]["method"] == "subscribe"
                    && v["data"]["subscription"]["type"] == "trades" =>
            {
                match v["data"]["subscription"]["coin"].as_str() {
                    Some("BTC") => Event::Ack(1),
                    Some("ETH") => Event::Ack(2),
                    _ => Event::Rejected,
                }
            }
            Some("pong") => Event::Pong,
            Some("trades") => {
                let Some(rows) = v["data"].as_array() else {
                    return Event::Rejected;
                };
                if rows.is_empty()
                    || rows
                        .iter()
                        .any(|row| !matches!(row["coin"].as_str(), Some("BTC" | "ETH")))
                {
                    return Event::Rejected;
                }
                Event::Data("trades", rows.last().and_then(|row| row["time"].as_i64()))
            }
            _ => Event::Rejected,
        },
    }
}
