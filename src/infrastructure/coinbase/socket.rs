use super::super::stream::{Event, Protocol};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

pub(crate) fn protocol() -> Protocol {
    let channels = vec!["matches", "level2_batch", "heartbeat"];
    Protocol {
        requests: vec![
            json!({"type":"subscribe","product_ids":["BTC-USD","ETH-USD"],"channels":channels}),
        ],
        channels,
        ping: None,
        parse: |v: &Value| {
            if v["type"] == "subscriptions" {
                let Some(channels) = v["channels"].as_array() else {
                    return Event::Rejected;
                };
                for name in ["matches", "level2_batch", "heartbeat"] {
                    if !channels.iter().any(|c| {
                        (c["name"] == name || (name == "level2_batch" && c["name"] == "level2_50"))
                            && c["product_ids"].as_array().is_some_and(|ids| {
                                ids.contains(&json!("BTC-USD")) && ids.contains(&json!("ETH-USD"))
                            })
                    }) {
                        return Event::Rejected;
                    }
                }
                return Event::Ack(3);
            }
            if !matches!(v["product_id"].as_str(), Some("BTC-USD" | "ETH-USD")) {
                return Event::Rejected;
            }
            let channel = match v["type"].as_str() {
                Some("match" | "last_match") => "matches",
                Some("l2update" | "snapshot") => "level2_batch",
                Some("heartbeat") => "heartbeat",
                _ => return Event::Rejected,
            };
            let ms = v["time"]
                .as_str()
                .and_then(|s| OffsetDateTime::parse(s, &Rfc3339).ok())
                .map(|t| (t.unix_timestamp_nanos() / 1_000_000) as i64);
            Event::Data(channel, ms)
        },
    }
}

pub(crate) fn book_members(value: &Value) -> Option<Vec<&str>> {
    if value["type"] != "subscriptions" {
        return None;
    }
    let channels = value["channels"].as_array()?;
    for name in ["matches", "heartbeat"] {
        let products =
            channels.iter().find(|row| row["name"] == name)?["product_ids"].as_array()?;
        if !products.contains(&json!("BTC-USD")) || !products.contains(&json!("ETH-USD")) {
            return None;
        }
    }
    let mut books = Vec::new();
    for row in channels {
        if row["name"] == "level2_batch" || row["name"] == "level2_50" {
            for product in row["product_ids"].as_array()? {
                let product = product.as_str()?;
                if !matches!(product, "BTC-USD" | "ETH-USD") {
                    return None;
                }
                if !books.contains(&product) {
                    books.push(product);
                }
            }
        }
    }
    Some(books)
}
