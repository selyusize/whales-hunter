use crate::{
    Error,
    observation::entity::{
        book_history::book_history::BookHistory,
        context_history::context_history::{Context, ContextHistory},
        impact::impact::ImpactAssessment,
        instrument_key::instrument_key::{InstrumentKey, Quality, SourceChannel},
        market_event::market_event::Trade,
        profile::profile::Profile,
        signal::signal::Signal,
        window::window::{Window, WindowFacts},
    },
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Instant};
use uuid::Uuid;

pub const MAX_NAMED_PROFILES: usize = 16;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResearchProfile {
    pub flow: Profile,
    pub tick_size: Option<Decimal>,
}

impl ResearchProfile {
    pub fn valid(&self) -> bool {
        self.flow.duration_ms == 1000
            && self.flow.step_ms == 1000
            && self.flow.available_at_ms >= self.flow.trained_until_ms
            && self.flow.trained_until_ms.rem_euclid(86_400_000) == 0
            && !self.flow.key.symbol.is_empty()
            && self.tick_size.is_none_or(|tick| tick > Decimal::ZERO)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct DecisionSource {
    pub channel: SourceChannel,
    pub quality: Quality,
    pub last_successful_frame: Option<time::OffsetDateTime>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResearchFacts {
    pub profile: ResearchProfile,
    pub window: WindowFacts,
    pub sources: [DecisionSource; 5],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision_at: Option<time::OffsetDateTime>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResearchObservation {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub activation_id: Option<Uuid>,
    pub key: InstrumentKey,
    pub window_start_ms: i64,
    pub signals: Vec<Signal>,
    pub block_notional: Decimal,
    pub unknown_block_notional: Decimal,
    pub impact: Option<ImpactAssessment>,
    pub context: Context,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub facts: Option<ResearchFacts>,
}

impl ResearchObservation {
    pub fn identity(
        profile: &ResearchProfile,
        session: Uuid,
        start_ms: i64,
    ) -> Result<String, Error> {
        Ok(hex::encode(Sha256::digest(serde_json::to_vec(&(
            "whales-research-v1",
            profile,
            session,
            start_ms,
        ))?)))
    }
    pub fn named_identity(
        profile: &ResearchProfile,
        session: Uuid,
        name: &str,
        activation: Uuid,
        start_ms: i64,
    ) -> Result<String, Error> {
        Ok(hex::encode(Sha256::digest(serde_json::to_vec(&(
            "whales-research-named-v1",
            profile,
            session,
            name,
            activation,
            start_ms,
        ))?)))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Activation {
    pub id: Uuid,
    pub at: Instant,
    pub received_ms: i64,
}

pub(crate) struct ResearchState {
    pub config: ResearchProfile,
    pub activation: Option<Activation>,
    pub books: BookHistory,
    pub context: ContextHistory,
    pub last_received_ms: Option<i64>,
    anchor: Option<(Instant, i64)>,
    anchor_utc: Option<time::OffsetDateTime>,
    ready_since: Option<i64>,
    windows: BTreeMap<i64, Window>,
}

impl ResearchState {
    pub fn new(config: ResearchProfile) -> Self {
        Self {
            books: BookHistory::new(config.flow.key.clone(), config.tick_size),
            context: ContextHistory::new(config.flow.key.clone()),
            config,
            activation: None,
            last_received_ms: None,
            anchor: None,
            anchor_utc: None,
            ready_since: None,
            windows: BTreeMap::new(),
        }
    }

    pub fn activate(config: ResearchProfile, activation: Activation) -> Self {
        let mut state = Self::new(config);
        state.activation = Some(activation);
        state.last_received_ms = Some(activation.received_ms);
        state.anchor = Some((activation.at, activation.received_ms));
        state
    }

    pub fn clock(
        &mut self,
        received_ms: Option<i64>,
        at: Option<Instant>,
        received_at: Option<time::OffsetDateTime>,
    ) -> Option<(i64, Option<time::OffsetDateTime>)> {
        let exact = received_at.filter(|at| {
            at.offset() == time::UtcOffset::UTC
                && received_ms.is_some_and(|ms| {
                    at.unix_timestamp_nanos().div_euclid(1_000_000) == i128::from(ms)
                })
        });
        let now = match (received_ms, at, self.anchor) {
            (Some(now), _, _) => now,
            (None, Some(at), Some((anchor, ms))) => {
                let elapsed = i64::try_from(at.checked_duration_since(anchor)?.as_millis()).ok()?;
                ms.checked_add(elapsed)?
            }
            _ => return None,
        };
        if self.last_received_ms.is_some_and(|last| last > now) {
            self.gap(SourceChannel::All);
            self.anchor = None;
            return None;
        }
        let decision_at = if received_ms.is_some() {
            exact
        } else {
            self.anchor
                .zip(self.anchor_utc)
                .zip(at)
                .and_then(|(((anchor, _), utc), at)| {
                    let elapsed =
                        time::Duration::try_from(at.checked_duration_since(anchor)?).ok()?;
                    utc.checked_add(elapsed)
                })
        };
        self.last_received_ms = Some(now);
        if let (Some(ms), Some(at)) = (received_ms, at) {
            self.anchor = Some((at, ms));
            self.anchor_utc = exact;
        }
        Some((now, decision_at))
    }

    pub fn gap(&mut self, channel: SourceChannel) {
        if matches!(
            channel,
            SourceChannel::All | SourceChannel::Trades | SourceChannel::Heartbeat
        ) {
            self.ready_since = None;
            self.windows.clear();
        }
        if let Some(at) = self.last_received_ms {
            if matches!(channel, SourceChannel::All | SourceChannel::Book) {
                self.books.gap(at);
            }
            if matches!(channel, SourceChannel::All | SourceChannel::Ticker) {
                self.context.ticker_gap(at);
            }
            if matches!(channel, SourceChannel::All | SourceChannel::Liquidations) {
                self.context.liquidation_gap(at);
            }
        }
        if channel == SourceChannel::All {
            self.anchor = None;
            self.anchor_utc = None;
        }
    }

    pub fn advance(&mut self, now: i64, usable: bool) -> Vec<Window> {
        if !usable {
            self.gap(SourceChannel::Trades);
            return Vec::new();
        }
        self.ready_since.get_or_insert(now);
        let mut closed = Vec::new();
        while self
            .windows
            .first_key_value()
            .is_some_and(|(start, _)| start.saturating_add(1750) <= now)
        {
            if let Some((_, mut window)) = self.windows.pop_first() {
                window.advance(now);
                closed.push(window);
            }
        }
        closed
    }

    pub fn eligible(&self, now: i64) -> bool {
        let start = now.div_euclid(1000).saturating_mul(1000);
        self.ready_since.is_some_and(|ready| ready <= start)
            && start >= self.config.flow.available_at_ms
            && start >= self.config.flow.trained_until_ms
            && start < self.config.flow.trained_until_ms.saturating_add(86_400_000)
    }

    pub fn accept(
        &mut self,
        trade: Trade,
        received_ms: i64,
        received_at: Option<time::OffsetDateTime>,
    ) -> Result<bool, Error> {
        let start = trade
            .executed_at_ms
            .div_euclid(1000)
            .checked_mul(1000)
            .ok_or(Error::Integrity)?;
        if received_ms >= start.saturating_add(1750) {
            return Ok(true);
        }
        if self.ready_since.is_none_or(|ready| start < ready)
            || start < self.config.flow.available_at_ms
            || start >= self.config.flow.trained_until_ms.saturating_add(86_400_000)
            || trade.executed_at_ms > received_ms.saturating_add(2000)
        {
            return Ok(false);
        }
        let window = match self.windows.entry(start) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(Window::new(
                self.config.flow.key.clone(),
                start,
                1000,
                750,
                1000,
            )?),
        };
        window.accept_captured(trade, Some(received_ms), received_at)?;
        Ok(false)
    }
}
