use crate::{
    Error,
    observation::{
        entity::market_event::market_event::{Execution, Side, Trade},
        port::trade_archive::{Archive, TradeArchive},
    },
};
use flate2::read::MultiGzDecoder;
use rust_decimal::Decimal;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read},
    path::Path,
};
use time::OffsetDateTime;

pub struct BybitCsv(pub Option<super::csv_coverage::Coverage>);

struct HashedFile<'a> {
    file: File,
    digest: &'a mut Sha256,
}

impl Read for HashedFile<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.file.read(buf)?;
        self.digest.update(&buf[..n]);
        Ok(n)
    }
}

#[derive(Deserialize)]
struct Row<'a> {
    timestamp: &'a str,
    symbol: &'a str,
    side: &'a str,
    size: &'a str,
    price: &'a str,
    #[serde(rename = "trdMatchID")]
    id: &'a str,
}

impl TradeArchive for BybitCsv {
    fn read(
        &self,
        path: &Path,
        consume: &mut dyn FnMut(Trade) -> Result<(), Error>,
    ) -> Result<Archive, Error> {
        let bad = |reason: &str| Error::Archive(format!("{}: {reason}", path.display()));
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| bad("нет имени файла"))?;
        let gzip = name.ends_with(".csv.gz");
        let stem = name
            .strip_suffix(if gzip { ".csv.gz" } else { ".csv" })
            .ok_or_else(|| bad("ожидается суточный CSV Bybit"))?;
        let symbol = ["BTCUSDT", "ETHUSDT"]
            .into_iter()
            .find(|s| stem.starts_with(s))
            .ok_or_else(|| bad("неизвестный инструмент"))?;
        let mut digest = Sha256::new();
        let file = HashedFile {
            file: File::open(path)?,
            digest: &mut digest,
        };
        let input: Box<dyn Read> = if gzip {
            Box::new(MultiGzDecoder::new(file))
        } else {
            Box::new(file)
        };
        let mut reader = csv::Reader::from_reader(input);
        let csv_error = |e: csv::Error| bad(&e.to_string());
        let headers = reader.headers().map_err(csv_error)?.clone();
        let mut record = csv::StringRecord::new();
        let mut date = None;
        let mut day_start = 0;
        let mut previous = Decimal::ZERO;
        while reader.read_record(&mut record).map_err(csv_error)? {
            let row: Row = record.deserialize(Some(&headers)).map_err(csv_error)?;
            let invalid = |field: &str| {
                bad(&format!(
                    "строка {}, {field}",
                    reader.position().record() + 1
                ))
            };
            if row.symbol != symbol || row.id.trim().is_empty() {
                return Err(invalid("symbol/trdMatchID"));
            }
            let timestamp =
                Decimal::from_str_exact(row.timestamp).map_err(|_| invalid("timestamp"))?;
            if timestamp <= Decimal::ZERO || timestamp < previous {
                return Err(invalid("timestamp или порядок сделок"));
            }
            previous = timestamp;
            let ms = timestamp
                .checked_mul(Decimal::from(1000))
                .and_then(|n| i64::try_from(n.trunc()).ok())
                .ok_or_else(|| invalid("timestamp"))?;
            if date.is_none() {
                let utc = OffsetDateTime::from_unix_timestamp(ms / 1000)
                    .map_err(|_| invalid("timestamp"))?
                    .date();
                if stem != format!("{symbol}{utc}") {
                    return Err(invalid("дата не совпадает с именем файла"));
                }
                date = Some(utc);
                day_start = utc.midnight().assume_utc().unix_timestamp() * 1000;
            }
            if !(day_start..day_start + 86_400_000).contains(&ms) {
                return Err(invalid("вне суток UTC"));
            }
            let side = match row.side {
                "Buy" => Side::Buy,
                "Sell" => Side::Sell,
                _ => return Err(invalid("side")),
            };
            let price = super::super::decode::positive(row.price).map_err(|_| invalid("price"))?;
            let qty = super::super::decode::positive(row.size).map_err(|_| invalid("size"))?;
            consume(Trade {
                execution: Execution::Individual,
                id: row.id.to_owned(),
                side,
                price,
                qty,
                executed_at_ms: ms,
                block_trade: None,
            })
            .map_err(|e| invalid(&e.to_string()))?;
        }
        drop(reader);
        let date = date.ok_or_else(|| bad("нет сделок"))?;
        let sha256 = hex::encode(digest.finalize());
        let covered_seconds = self
            .0
            .as_ref()
            .map(|proof| proof.verify(symbol, date, &sha256))
            .transpose()?;
        Ok(Archive {
            symbol: symbol.into(),
            date,
            sha256,
            covered_seconds,
        })
    }
}
