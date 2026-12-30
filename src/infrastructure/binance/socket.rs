use super::super::stream::{Event, Protocol};
use serde_json::{Value, json};

pub(crate) fn protocol() -> Protocol {
    Protocol {
        channels: vec!["aggTrade"],
        requests: vec![
            json!({"method":"SUBSCRIBE","params":["btcusdt@aggTrade","ethusdt@aggTrade"],"id":1}),
        ],
        ping: None,
        parse: |v: &Value| {
            if v["id"] == 1 && v.get("result").is_some_and(Value::is_null) {
                return Event::Ack(3);
            }
            if v["e"] == "aggTrade" && matches!(v["s"].as_str(), Some("BTCUSDT" | "ETHUSDT")) {
                return Event::Data("aggTrade", v["E"].as_i64());
            }
            Event::Rejected
        },
    }
}
