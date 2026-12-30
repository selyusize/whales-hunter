use super::super::decode::positive;
use crate::{
    Error,
    observation::{
        entity::{
            market_event::market_event::{Execution, Side, Trade},
            recent_trade::recent_trade::{RecentTrade, RecentWindow},
        },
        port::recent_trades::RecentTradeSource,
    },
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path, time::Duration};

const MAX_RESPONSE: u64 = 2 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Response {
    ret_code: i64,
    time: i64,
    result: ResultBody,
}

#[derive(Deserialize)]
struct ResultBody {
    category: String,
    list: Vec<Row>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    exec_id: String,
    symbol: String,
    price: String,
    size: String,
    side: String,
    time: String,
    is_block_trade: bool,
    seq: String,
}

pub struct RecentJson;

impl RecentTradeSource for RecentJson {
    fn read(&self, path: &Path, symbol: &str) -> Result<RecentWindow, Error> {
        if std::fs::metadata(path)?.len() > MAX_RESPONSE {
            return Err(Error::Archive("Размер REST-ответа превышает лимит".into()));
        }
        let mut raw = Vec::new();
        std::fs::File::open(path)?
            .take(MAX_RESPONSE + 1)
            .read_to_end(&mut raw)?;
        parse(&raw, symbol)
    }
}

fn parse(raw: &[u8], symbol: &str) -> Result<RecentWindow, Error> {
    if !matches!(symbol, "BTCUSDT" | "ETHUSDT") || raw.len() as u64 > MAX_RESPONSE {
        return Err(Error::Config(
            "Недопустимый инструмент или размер REST-ответа".into(),
        ));
    }
    let response: Response = serde_json::from_slice(raw)?;
    if response.ret_code != 0
        || response.result.category != "linear"
        || response.time <= 0
        || response.result.list.len() > 1000
    {
        return Err(Error::Archive(format!(
            "Некорректный ответ recent-trade (retCode={})",
            response.ret_code
        )));
    }
    let mut rows = Vec::new();
    for row in response.result.list {
        if row.symbol != symbol || row.exec_id.is_empty() {
            return Err(Error::Archive("Некорректный инструмент или ID REST".into()));
        }
        let time = row
            .time
            .parse::<i64>()
            .map_err(|_| Error::Archive("Некорректное время REST".into()))?;
        if time <= 0 || time > response.time {
            return Err(Error::Archive("Время исполнения вне REST-ответа".into()));
        }
        let seq = row
            .seq
            .parse::<u64>()
            .map_err(|_| Error::Archive("Некорректный seq REST".into()))?;
        let price = positive(&row.price).map_err(|error| Error::Archive(error.to_string()))?;
        let qty = positive(&row.size).map_err(|error| Error::Archive(error.to_string()))?;
        let side = match row.side.as_str() {
            "Buy" => Side::Buy,
            "Sell" => Side::Sell,
            _ => return Err(Error::Archive("Некорректная сторона REST".into())),
        };
        rows.push(RecentTrade {
            symbol: row.symbol,
            exchange_sequence: seq,
            trade: Trade {
                execution: Execution::Individual,
                id: row.exec_id,
                side,
                price,
                qty,
                executed_at_ms: time,
                block_trade: Some(row.is_block_trade),
            },
        });
    }
    Ok(RecentWindow {
        symbol: symbol.into(),
        response_time_ms: response.time,
        sha256: hex::encode(Sha256::digest(raw)),
        rows,
    })
}

pub async fn fetch(base: &str, symbol: &str) -> Result<Vec<u8>, Error> {
    if !matches!(symbol, "BTCUSDT" | "ETHUSDT") {
        return Err(Error::Config("Недопустимый инструмент REST".into()));
    }
    let mut url =
        reqwest::Url::parse(base).map_err(|_| Error::Config("Некорректный адрес REST".into()))?;
    if !(url.scheme() == "https" || (url.scheme() == "http" && url.host_str() == Some("127.0.0.1")))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err(Error::Config("Недопустимый адрес REST".into()));
    }
    url.set_path("/v5/market/recent-trade");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| Error::Archive(error.to_string()))?;
    let mut response = client
        .get(url)
        .query(&[
            ("category", "linear"),
            ("symbol", symbol),
            ("limit", "1000"),
        ])
        .send()
        .await
        .map_err(|error| Error::Archive(error.to_string()))?
        .error_for_status()
        .map_err(|error| Error::Archive(error.to_string()))?;
    if !response.status().is_success() {
        return Err(Error::Archive(format!("HTTP REST {}", response.status())));
    }
    if response
        .content_length()
        .is_some_and(|size| size > MAX_RESPONSE)
    {
        return Err(Error::Archive("Размер REST-ответа превышает лимит".into()));
    }
    let mut raw = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| Error::Archive(error.to_string()))?
    {
        if raw.len().saturating_add(chunk.len()) as u64 > MAX_RESPONSE {
            return Err(Error::Archive("Размер REST-ответа превышает лимит".into()));
        }
        raw.extend_from_slice(&chunk);
    }
    parse(&raw, symbol)?;
    Ok(raw)
}
