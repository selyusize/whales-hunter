use crate::observation::{
    entity::{
        delivery_signal::delivery_signal::{Channel, DataQuality, Market, Payload, Signal},
        instrument_key::instrument_key::InstrumentKey,
        market_event::market_event::{MarketKind, MarketVenue},
    },
    error::SubscriptionError,
};
use serde::{Deserialize, Serialize};

const MAX_REVISION: u64 = i64::MAX as u64;

pub fn topic_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

#[derive(Clone, Debug)]
pub struct Principal {
    id: String,
    shadow: bool,
}

impl Principal {
    pub fn new(id: String, shadow: bool) -> Result<Self, SubscriptionError> {
        if !topic_token(&id) {
            return Err(SubscriptionError::Invalid("principal"));
        }
        Ok(Self { id, shadow })
    }

    pub(crate) fn owner(&self) -> &str {
        &self.id
    }
    pub(crate) fn shadow_allowed(&self) -> bool {
        self.shadow
    }

    pub fn authorize(&self, spec: &Spec) -> Result<(), SubscriptionError> {
        if !self.shadow
            && spec
                .events
                .iter()
                .any(|e| matches!(e, EventType::CrossMarket | EventType::PositionChange))
        {
            return Err(SubscriptionError::Forbidden);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum EventType {
    #[serde(rename = "observation.flow_burst.v1")]
    FlowBurst,
    #[serde(rename = "observation.large_trade.v1")]
    LargeTrade,
    #[serde(rename = "observation.stream_status.v1")]
    StreamStatus,
    #[serde(rename = "observation.cross_market.v1")]
    CrossMarket,
    #[serde(rename = "observation.position_change.v1")]
    PositionChange,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequiredQuality {
    Complete,
    Degraded,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub enabled: bool,
    pub venue: MarketVenue,
    pub market: Market,
    pub symbols: Vec<String>,
    pub profile: String,
    pub events: Vec<EventType>,
    pub required_quality: RequiredQuality,
    pub max_age_ms: u64,
}

impl Spec {
    pub fn normalized(mut self) -> Result<Self, SubscriptionError> {
        if !topic_token(&self.profile)
            || self.symbols.is_empty()
            || self.symbols.len() > 32
            || self.events.is_empty()
            || self.events.len() > 16
            || !(1..=86_400_000).contains(&self.max_age_ms)
        {
            return Err(SubscriptionError::Invalid("spec"));
        }
        for symbol in &mut self.symbols {
            if !topic_token(symbol) {
                return Err(SubscriptionError::Invalid("symbol"));
            }
            symbol.make_ascii_uppercase();
            let supported = match (self.venue, self.market) {
                (MarketVenue::Bybit | MarketVenue::Binance, Market::Linear) => {
                    matches!(symbol.as_str(), "BTCUSDT" | "ETHUSDT")
                }
                (MarketVenue::Coinbase, Market::Spot) => {
                    matches!(symbol.as_str(), "BTC-USD" | "ETH-USD")
                }
                (MarketVenue::Hyperliquid, Market::Perpetual) => {
                    matches!(symbol.as_str(), "BTC" | "ETH")
                }
                _ => false,
            };
            if !supported {
                return Err(SubscriptionError::Invalid("venue/market/symbol"));
            }
        }
        self.symbols.sort_unstable();
        self.symbols.dedup();
        self.events.sort_unstable();
        self.events.dedup();
        if self.events.contains(&EventType::CrossMarket)
            && (self.venue != MarketVenue::Bybit || self.market != Market::Linear)
            || self.events.contains(&EventType::PositionChange)
                && (self.venue != MarketVenue::Hyperliquid || self.market != Market::Perpetual)
        {
            return Err(SubscriptionError::Invalid("event/venue"));
        }
        Ok(self)
    }

    pub(crate) fn matches_signal(&self, signal: &Signal) -> bool {
        let (venue, market, symbol, profile) = signal.target();
        let event = match signal.payload() {
            Payload::FlowBurst(_) => EventType::FlowBurst,
            Payload::LargeTrade(_) => EventType::LargeTrade,
            Payload::StreamStatus(_) => EventType::StreamStatus,
            Payload::CrossMarket(_) => EventType::CrossMarket,
            Payload::PositionChange(_) => EventType::PositionChange,
        };
        self.enabled
            && self.venue == venue
            && self.market == market
            && self.profile == profile
            && self.symbols.iter().any(|item| item == symbol)
            && self.events.contains(&event)
    }

    pub(crate) fn delivery_rejection(
        &self,
        signal: &Signal,
        at: time::OffsetDateTime,
    ) -> Option<&'static str> {
        if !self.matches_signal(signal) {
            return Some("declaration_mismatch");
        }
        let Some(explanation) = signal.explanation() else {
            return Some("context_missing");
        };
        let (occurred, received, expires) = signal.delivery_times();
        let Ok(max_age_ms) = i64::try_from(self.max_age_ms) else {
            return Some("clock");
        };
        let max_age = time::Duration::milliseconds(max_age_ms);
        let available = signal.delivery_available_at();
        if (received < occurred && signal.decision_available_at().is_none())
            || available < occurred
            || at < available
        {
            return Some("clock");
        }
        if expires - occurred > max_age {
            return Some("expiry_exceeds_max_age");
        }
        if at >= expires || at - occurred > max_age {
            return Some("stale");
        }
        let quality = match signal.payload() {
            Payload::FlowBurst(data) => data.quality,
            Payload::LargeTrade(data) => data.quality,
            Payload::CrossMarket(data) => data.quality,
            Payload::PositionChange(_) => DataQuality::Complete,
            Payload::StreamStatus(_) => return None,
        };
        let accepted = |quality| {
            quality == DataQuality::Complete
                || self.required_quality == RequiredQuality::Degraded
                    && quality == DataQuality::Degraded
        };
        if !accepted(quality) {
            return Some("quality");
        }
        let (venue, market, symbol, _) = signal.target();
        let source = explanation
            .source_states
            .iter()
            .filter(|source| {
                source.venue == venue
                    && source.market == market
                    && source.symbol == symbol
                    && matches!(source.channel, Channel::Trades | Channel::All)
            })
            .min_by_key(|source| source.channel != Channel::Trades);
        let valid_source = source.is_some_and(|source| {
            accepted(source.quality)
                && source
                    .last_successful_frame
                    .is_some_and(|frame| frame <= available && available - frame <= max_age)
        });
        if !valid_source {
            return Some("source_quality");
        }
        None
    }

    pub fn instrument_keys(&self) -> impl Iterator<Item = InstrumentKey> + '_ {
        let market = match self.market {
            Market::Linear => MarketKind::LinearPerpetual,
            Market::Spot => MarketKind::Spot,
            Market::Perpetual => MarketKind::Perpetual,
        };
        self.symbols.iter().map(move |symbol| InstrumentKey {
            venue: self.venue,
            market,
            symbol: symbol.clone(),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Declaration {
    pub(crate) id: String,
    pub(crate) owner: String,
    pub(crate) revision: u64,
    pub(crate) applied_revision: Option<u64>,
    pub(crate) spec: Spec,
}

impl Declaration {
    pub fn next(
        previous: Option<&Self>,
        principal: &Principal,
        id: &str,
        expected_revision: u64,
        spec: Spec,
    ) -> Result<Self, SubscriptionError> {
        if !topic_token(id) || expected_revision > MAX_REVISION {
            return Err(SubscriptionError::Invalid("id/revision"));
        }
        if let Some(previous) = previous {
            if previous.id != id {
                return Err(SubscriptionError::Invalid("subscription id"));
            }
            previous.authorize(principal)?;
        }
        let spec = spec.normalized()?;
        principal.authorize(&spec)?;
        if let Some(previous) = previous
            && previous.spec == spec
        {
            return Ok(previous.clone());
        }
        let current = previous.map_or(0, |p| p.revision);
        if current != expected_revision || current >= MAX_REVISION {
            return Err(SubscriptionError::Conflict);
        }
        Ok(Self {
            id: id.into(),
            owner: principal.id.clone(),
            revision: current + 1,
            applied_revision: previous.and_then(|p| p.applied_revision),
            spec,
        })
    }

    pub fn authorize(&self, principal: &Principal) -> Result<(), SubscriptionError> {
        if self.owner != principal.id {
            return Err(SubscriptionError::Forbidden);
        }
        principal.authorize(&self.spec)
    }
}

pub(crate) struct StoredDeclaration {
    pub id: String,
    pub owner: String,
    pub revision: u64,
    pub applied_revision: Option<u64>,
    pub spec: Spec,
}

impl TryFrom<StoredDeclaration> for Declaration {
    type Error = SubscriptionError;

    fn try_from(value: StoredDeclaration) -> Result<Self, Self::Error> {
        if !topic_token(&value.id)
            || !topic_token(&value.owner)
            || !(1..=MAX_REVISION).contains(&value.revision)
            || value
                .applied_revision
                .is_some_and(|applied| applied == 0 || applied > value.revision)
        {
            return Err(SubscriptionError::Corrupt("identity/revision".into()));
        }
        let normalized = value
            .spec
            .clone()
            .normalized()
            .map_err(|e| SubscriptionError::Corrupt(e.to_string()))?;
        if normalized != value.spec {
            return Err(SubscriptionError::Corrupt("spec not normalized".into()));
        }
        Ok(Self {
            id: value.id,
            owner: value.owner,
            revision: value.revision,
            applied_revision: value.applied_revision,
            spec: value.spec,
        })
    }
}
