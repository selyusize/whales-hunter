use super::{
    super::{binance, bybit, coinbase, hyperliquid},
    reader::read_verified_segment,
};
use crate::{
    Venue,
    observation::port::replay_source::{ReplaySource, SourceEntry},
};
use std::path::Path;

pub struct ArchiveReplay;

impl ReplaySource for ArchiveReplay {
    fn read(&self, path: &Path) -> Vec<SourceEntry> {
        let segment = match read_verified_segment(path) {
            Ok(segment) => segment,
            Err(error) => {
                return vec![SourceEntry::Gap {
                    venue: None,
                    reason: format!("Архив не прочитан: {error}"),
                }];
            }
        };
        let mut entries = Vec::new();
        let venue = segment.frames.last().map(|frame| frame.venue.into());
        for frame in segment.frames {
            let decode = match frame.venue {
                Venue::Bybit => bybit::decode::decode,
                Venue::Binance => binance::decode::decode,
                Venue::Coinbase => coinbase::decode::decode,
                Venue::Hyperliquid => hyperliquid::decode::decode,
            };
            match decode(&frame) {
                Ok(events) => entries.extend(
                    events
                        .into_iter()
                        .map(|event| SourceEntry::Event(Box::new(event))),
                ),
                Err(error) => entries.push(SourceEntry::Gap {
                    venue: Some(frame.venue.into()),
                    reason: format!("{}: кадр {}: {error}", frame.venue, frame.sequence),
                }),
            }
        }
        if !matches!(segment.end.as_str(), "rotation" | "shutdown") {
            entries.push(SourceEntry::Gap {
                venue,
                reason: format!("Сегмент завершился с разрывом: {}", segment.end),
            });
        }
        entries
    }
}
