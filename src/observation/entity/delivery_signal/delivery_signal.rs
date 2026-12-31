use crate::observation::entity::market_event::market_event::{MarketKind, MarketVenue};
use crate::observation::entity::research::receipt::ObservationReceipt;
use crate::observation::error::DeliveryError;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use time::{OffsetDateTime, UtcOffset};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DecimalText(pub Decimal);

impl TryFrom<String> for DecimalText {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let unsigned = value.strip_prefix('-').unwrap_or(&value);
        let (whole, fractional) = unsigned
            .split_once('.')
            .map_or((unsigned, None), |(a, b)| (a, Some(b)));
        if value.len() > 31
            || whole.is_empty()
            || (whole.len() > 1 && whole.starts_with('0'))
            || !whole.bytes().all(|c| c.is_ascii_digit())
            || fractional.is_some_and(|s| s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit()))
        {
            return Err("некорректная десятичная строка");
        }
        Decimal::from_str_exact(&value)
            .map(Self)
            .map_err(|_| "десятичное число вне диапазона")
    }
}

impl From<DecimalText> for String {
    fn from(value: DecimalText) -> Self {
        value.0.to_string()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Market {
    Linear,
    Spot,
    Perpetual,
}

impl From<MarketKind> for Market {
    fn from(value: MarketKind) -> Self {
        match value {
            MarketKind::LinearPerpetual => Self::Linear,
            MarketKind::Spot => Self::Spot,
            MarketKind::Perpetual => Self::Perpetual,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TakerSide {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataQuality {
    Complete,
    Degraded,
    WarmingUp,
    Stale,
    Gap,
    Recovering,
    Connecting,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Channel {
    All,
    Trades,
    Book,
    Ticker,
    Liquidations,
    Heartbeat,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonKind {
    InsufficientData,
    Local,
    DerivativesAligned,
    SpotConfirmed,
    DerivativesAndSpot,
    Divergent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceQuality {
    Ready,
    Missing,
    Unavailable,
    Conflict,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    Opened,
    Increased,
    Reduced,
    Closed,
    Flipped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionQuality {
    Reconciled,
}

mod utc_time {
    use serde::{Deserialize, Deserializer, Serializer};
    use time::{OffsetDateTime, format_description::well_known::Rfc3339};

    pub fn serialize<S: Serializer>(
        value: &OffsetDateTime,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        time::serde::rfc3339::serialize(value, serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<OffsetDateTime, D::Error> {
        let value = String::deserialize(deserializer)?;
        parse(&value).map_err(serde::de::Error::custom)
    }

    fn parse(value: &str) -> Result<OffsetDateTime, String> {
        if !value.ends_with('Z') {
            return Err("Ожидается время UTC с суффиксом Z".into());
        }
        OffsetDateTime::parse(value, &Rfc3339).map_err(|e| e.to_string())
    }

    pub mod option {
        use super::*;

        pub fn serialize<S: Serializer>(
            value: &Option<OffsetDateTime>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            time::serde::rfc3339::option::serialize(value, serializer)
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<OffsetDateTime>, D::Error> {
            Option::<String>::deserialize(deserializer)?
                .map(|value| parse(&value))
                .transpose()
                .map_err(serde::de::Error::custom)
        }
    }
}

fn required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceEvidence {
    pub venue: MarketVenue,
    #[serde(deserialize_with = "required_option")]
    pub provider: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub market: Option<Market>,
    #[serde(deserialize_with = "required_option")]
    pub quote: Option<String>,
    pub quality: EvidenceQuality,
    #[serde(deserialize_with = "required_option")]
    pub age_ms: Option<i64>,
    #[serde(deserialize_with = "required_option")]
    pub lag_exchange_ms: Option<i64>,
    #[serde(deserialize_with = "required_option")]
    pub lead_available_ms: Option<i64>,
    pub full_preceding_coverage: bool,
    pub duplicate_providers: u64,
    pub preceding_250ms: bool,
    pub preceding_1s: bool,
    pub preceding_5s: bool,
    #[serde(deserialize_with = "required_option")]
    pub taker_side: Option<TakerSide>,
    pub ordering_uncertain: bool,
    #[serde(deserialize_with = "required_option")]
    pub clock_uncertainty_ms: Option<u64>,
    #[serde(deserialize_with = "required_option")]
    pub impulse_id: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub percentile: Option<DecimalText>,
    #[serde(deserialize_with = "required_option")]
    pub mid_move_bps: Option<DecimalText>,
    #[serde(deserialize_with = "required_option")]
    pub dominance: Option<DecimalText>,
}

macro_rules! data_struct {
    ($name:ident { $($(#[$attr:meta])* $field:ident: $ty:ty),* $(,)? }) => {
        #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        pub struct $name {
            pub subscription_id: String,
            pub applied_revision: u64,
            pub profile: String,
            pub venue: MarketVenue,
            pub market: Market,
            pub symbol: String,
            #[serde(with = "utc_time")]
            pub expires_at: OffsetDateTime,
            $($(#[$attr])* pub $field: $ty,)*
        }
    };
}

data_struct!(FlowBurst {
    baseline_id: String,
    episode_id: String,
    window_ms: u32,
    taker_side: TakerSide,
    buy_usdt: DecimalText,
    sell_usdt: DecimalText,
    net_usdt: DecimalText,
    threshold_usdt: DecimalText,
    trade_count: u64,
    quality: DataQuality,
    evidence_ref: String,
});
data_struct!(LargeTrade {
    baseline_id: String,
    episode_id: String,
    trade_id: String,
    taker_side: TakerSide,
    price: DecimalText,
    qty: DecimalText,
    notional_usdt: DecimalText,
    threshold_usdt: DecimalText,
    quality: DataQuality,
    evidence_ref: String,
});
data_struct!(StreamStatus {
    quality: DataQuality, channel: Channel, session_id: String,
    #[serde(serialize_with = "utc_time::option::serialize", deserialize_with = "utc_time::option::deserialize")]
    last_received_at: Option<OffsetDateTime>,
    #[serde(deserialize_with = "required_option")]
    reason: Option<String>,
});
data_struct!(CrossMarket {
    base: String, target_id: String, kind: ComparisonKind,
    #[serde(with = "utc_time")]
    cutoff: OffsetDateTime,
    sources: Vec<SourceEvidence>, independent_confirmations: u64, quality: DataQuality, evidence_ref: String,
});
data_struct!(PositionChange {
    account_ref: String, before_qty: DecimalText, after_qty: DecimalText, change_kind: ChangeKind,
    #[serde(with = "utc_time")]
    observed_at: OffsetDateTime,
    #[serde(with = "utc_time")]
    available_at: OffsetDateTime,
    evidence_refs: Vec<String>, quality: PositionQuality,
});

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Whales,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Envelope<T> {
    event_id: String,
    source: Source,
    trace_id: String,
    #[serde(with = "utc_time")]
    occurred_at: OffsetDateTime,
    #[serde(with = "utc_time")]
    received_at: OffsetDateTime,
    #[serde(with = "utc_time")]
    published_at: OffsetDateTime,
    data: T,
}

struct Common<'a> {
    subscription_id: &'a str,
    applied_revision: u64,
    profile: &'a str,
    venue: MarketVenue,
    market: Market,
    symbol: &'a str,
    expires_at: OffsetDateTime,
    kind: &'static str,
}

macro_rules! event_types {
    ($($variant:ident, $ty:ty, $wire:literal, $kind:literal);+ $(;)?) => {
        #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
        #[serde(tag = "type", content = "data", deny_unknown_fields)]
        pub enum Payload {
            $(#[serde(rename = $wire)] $variant($ty),)+
        }
        #[derive(Clone, Debug, Eq, PartialEq, Serialize)]
        #[serde(tag = "type")]
        pub enum Event {
            $(#[serde(rename = $wire)] $variant(Envelope<$ty>),)+
        }
        #[derive(Deserialize)]
        #[serde(tag = "type")]
        enum IncomingEvent {
            $(#[serde(rename = $wire)] $variant(Envelope<$ty>),)+
        }
        impl Payload {
            fn common(&self) -> Common<'_> {
                match self {
                    $(Self::$variant(data) => Common {
                        subscription_id: &data.subscription_id, applied_revision: data.applied_revision,
                        profile: &data.profile, venue: data.venue, market: data.market,
                        symbol: &data.symbol, expires_at: data.expires_at, kind: $kind,
                    },)+
                }
            }
        }
        impl Event {
            pub fn shadow_only(&self) -> bool {
                matches!(self, Self::CrossMarket(_) | Self::PositionChange(_))
            }
            pub fn id(&self) -> &str {
                match self { $(Self::$variant(e) => &e.event_id,)+ }
            }
            pub fn published_at(&self) -> OffsetDateTime {
                match self { $(Self::$variant(e) => e.published_at,)+ }
            }
            pub fn expired_at(&self, now: OffsetDateTime) -> bool {
                match self { $(Self::$variant(e) => now >= e.data.expires_at,)+ }
            }
            pub fn subject(&self) -> String {
                match self {
                    $(Self::$variant(e) => format!("whales.v1.{}.{}.{}", e.data.subscription_id, e.data.symbol, $kind),)+
                }
            }
            pub fn decode(bytes: &[u8]) -> Result<Self, DeliveryError> {
                let event = match serde_json::from_slice::<IncomingEvent>(bytes)? {
                    $(IncomingEvent::$variant(e) => Self::$variant(e),)+
                };
                match &event {
                    $(Self::$variant(e) => {
                        if !identifier(&e.event_id) || e.published_at.offset() != UtcOffset::UTC {
                            return Err(DeliveryError::Invalid("event_id/published_at"));
                        }
                        let signal = Signal::new(Mode::Live, Audience::Shadow, e.trace_id.clone(), e.occurred_at, e.received_at, Payload::$variant(e.data.clone()))?;
                        if e.published_at < e.received_at || (e.received_at < e.occurred_at && match signal.payload() {
                            Payload::FlowBurst(data) => e.published_at < e.occurred_at || e.occurred_at - e.received_at > time::Duration::milliseconds(i64::from(data.window_ms)),
                            _ => true,
                        }) {
                            return Err(DeliveryError::Invalid("published_at"));
                        }
                    },)+
                }
                Ok(event)
            }
        }
        impl Signal {
            pub fn event_at(&self, published_at: OffsetDateTime) -> Result<Event, DeliveryError> {
                if self.mode == Mode::Replay {
                    return Err(DeliveryError::Replay);
                }
                if published_at < self.delivery_available_at()
                    || (self.decision_available_at.is_none() && self.received_at < self.occurred_at)
                {
                    return Err(DeliveryError::Invalid("published_at"));
                }
                let published_at = published_at.to_offset(UtcOffset::UTC);
                Ok(match self.payload.clone() {
                    $(Payload::$variant(data) => Event::$variant(Envelope {
                        event_id: self.id.clone(), source: Source::Whales, trace_id: self.trace_id.clone(),
                        occurred_at: self.occurred_at, received_at: self.received_at, published_at, data,
                    }),)+
                })
            }
        }
    };
}

event_types!(
    FlowBurst, FlowBurst, "observation.flow_burst.v1", "flow_burst";
    LargeTrade, LargeTrade, "observation.large_trade.v1", "large_trade";
    StreamStatus, StreamStatus, "observation.stream_status.v1", "stream_status";
    CrossMarket, CrossMarket, "observation.cross_market.v1", "cross_market";
    PositionChange, PositionChange, "observation.position_change.v1", "position_change";
);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    Live,
    Replay,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Audience {
    Operational,
    Shadow,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSource {
    pub venue: MarketVenue,
    pub market: Market,
    pub symbol: String,
    pub channel: Channel,
    pub quality: DataQuality,
    #[serde(with = "utc_time::option")]
    pub last_successful_frame: Option<OffsetDateTime>,
    #[serde(deserialize_with = "required_option")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Explanation {
    pub calculation_parameters: BTreeMap<String, String>,
    pub source_states: Vec<HistoricalSource>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceGeneration {
    pub session: uuid::Uuid,
    pub generation: uuid::Uuid,
    pub activation: uuid::Uuid,
}

impl SourceGeneration {
    pub fn valid(self) -> bool {
        !self.session.is_nil() && !self.generation.is_nil() && !self.activation.is_nil()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SignalSnapshot {
    pub audience: Audience,
    pub trace_id: String,
    #[serde(with = "utc_time")]
    pub occurred_at: OffsetDateTime,
    #[serde(with = "utc_time")]
    pub received_at: OffsetDateTime,
    #[serde(
        default,
        with = "utc_time::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub decision_available_at: Option<OffsetDateTime>,
    pub payload: Payload,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explanation: Option<Explanation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_generation: Option<SourceGeneration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_receipt: Option<ObservationReceipt>,
}

impl TryFrom<SignalSnapshot> for Signal {
    type Error = DeliveryError;

    fn try_from(value: SignalSnapshot) -> Result<Self, Self::Error> {
        let signal = Self::new(
            Mode::Live,
            value.audience,
            value.trace_id,
            value.occurred_at,
            value.received_at,
            value.payload,
        )?;
        let signal = match value.decision_available_at {
            Some(at) => signal.with_decision_available_at(at)?,
            None => signal,
        };
        let signal = match value.explanation {
            Some(explanation) => signal.with_explanation(explanation)?,
            None => signal,
        };
        let signal = match value.source_generation {
            Some(generation) => signal.with_source_generation(generation)?,
            None => signal,
        };
        match value.observation_receipt {
            Some(receipt) => signal.with_observation_receipt(receipt),
            None => Ok(signal),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Signal {
    id: String,
    observation_id: String,
    mode: Mode,
    audience: Audience,
    trace_id: String,
    occurred_at: OffsetDateTime,
    received_at: OffsetDateTime,
    decision_available_at: Option<OffsetDateTime>,
    payload: Payload,
    explanation: Option<Explanation>,
    source_generation: Option<SourceGeneration>,
    observation_receipt: Option<ObservationReceipt>,
}

fn token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn identifier(value: &str) -> bool {
    !value.is_empty() && value.chars().count() <= 512
}

fn utc(value: OffsetDateTime) -> bool {
    value.offset() == UtcOffset::UTC
}

impl Signal {
    pub fn new(
        mode: Mode,
        audience: Audience,
        trace_id: String,
        occurred_at: OffsetDateTime,
        received_at: OffsetDateTime,
        payload: Payload,
    ) -> Result<Self, DeliveryError> {
        let common = payload.common();
        if !token(common.subscription_id)
            || !token(common.symbol)
            || !token(common.profile)
            || common.applied_revision == 0
            || !identifier(&trace_id)
            || !utc(occurred_at)
            || !utc(received_at)
            || !utc(common.expires_at)
            || common.expires_at < occurred_at
        {
            return Err(DeliveryError::Invalid("общие поля"));
        }
        if audience != Audience::Shadow
            && matches!(
                payload,
                Payload::CrossMarket(_) | Payload::PositionChange(_)
            )
        {
            return Err(DeliveryError::ShadowOnly);
        }
        let discriminator = match &payload {
            Payload::FlowBurst(d) => {
                if !identifier(&d.baseline_id)
                    || !identifier(&d.episode_id)
                    || !identifier(&d.evidence_ref)
                    || d.window_ms == 0
                    || d.trade_count == 0
                    || d.buy_usdt.0 < Decimal::ZERO
                    || d.sell_usdt.0 < Decimal::ZERO
                    || d.threshold_usdt.0 <= Decimal::ZERO
                    || d.buy_usdt.0.checked_sub(d.sell_usdt.0) != Some(d.net_usdt.0)
                {
                    return Err(DeliveryError::Invalid("flow_burst"));
                }
                serde_json::to_vec(&occurred_at.unix_timestamp_nanos())?
            }
            Payload::LargeTrade(d) => {
                if !identifier(&d.baseline_id)
                    || !identifier(&d.episode_id)
                    || !identifier(&d.trade_id)
                    || !identifier(&d.evidence_ref)
                    || d.price.0 <= Decimal::ZERO
                    || d.qty.0 <= Decimal::ZERO
                    || d.notional_usdt.0 <= Decimal::ZERO
                    || d.threshold_usdt.0 <= Decimal::ZERO
                {
                    return Err(DeliveryError::Invalid("large_trade"));
                }
                serde_json::to_vec(&(
                    d.trade_id.as_str(),
                    (d.venue == MarketVenue::Hyperliquid)
                        .then_some(occurred_at.unix_timestamp_nanos()),
                ))?
            }
            Payload::StreamStatus(d) => {
                if !identifier(&d.session_id)
                    || d.reason.as_ref().is_some_and(|s| !identifier(s))
                    || d.last_received_at
                        .is_some_and(|t| !utc(t) || t > received_at)
                {
                    return Err(DeliveryError::Invalid("stream_status"));
                }
                serde_json::to_vec(&(
                    d.session_id.as_str(),
                    d.channel,
                    d.quality,
                    occurred_at.unix_timestamp_nanos(),
                ))?
            }
            Payload::CrossMarket(d) => {
                if !token(&d.base)
                    || !identifier(&d.target_id)
                    || !identifier(&d.evidence_ref)
                    || !utc(d.cutoff)
                    || d.cutoff < occurred_at
                    || d.sources.is_empty()
                    || d.sources.iter().any(|s| {
                        [&s.provider, &s.quote, &s.impulse_id]
                            .iter()
                            .any(|v| v.as_ref().is_some_and(|s| !identifier(s)))
                    })
                {
                    return Err(DeliveryError::Invalid("cross_market"));
                }
                serde_json::to_vec(&(d.target_id.as_str(), d.cutoff.unix_timestamp_nanos()))?
            }
            Payload::PositionChange(d) => {
                if !d.account_ref.starts_with("acct-")
                    || d.account_ref.len() == 5
                    || !token(&d.account_ref)
                    || !utc(d.observed_at)
                    || !utc(d.available_at)
                    || d.observed_at != occurred_at
                    || d.available_at > received_at
                    || d.available_at < d.observed_at
                    || d.evidence_refs.is_empty()
                    || d.evidence_refs.iter().any(|s| !identifier(s))
                    || d.before_qty == d.after_qty
                {
                    return Err(DeliveryError::Invalid("position_change"));
                }
                let mut refs = d.evidence_refs.clone();
                refs.sort();
                refs.dedup();
                serde_json::to_vec(&(
                    d.account_ref.as_str(),
                    d.observed_at.unix_timestamp_nanos(),
                    refs,
                ))?
            }
        };
        let identity = serde_json::to_vec(&(
            common.venue,
            common.market,
            common.symbol,
            common.profile,
            common.kind,
            discriminator,
        ))?;
        let observation_id = format!("observation-{}", hex::encode(Sha256::digest(identity)));
        let delivery_identity = serde_json::to_vec(&(
            &observation_id,
            common.subscription_id,
            common.applied_revision,
        ))?;
        let id = format!("obs-{}", hex::encode(Sha256::digest(delivery_identity)));
        Ok(Self {
            id,
            observation_id,
            mode,
            audience,
            trace_id,
            occurred_at,
            received_at,
            decision_available_at: None,
            payload,
            explanation: None,
            source_generation: None,
            observation_receipt: None,
        })
    }

    pub fn with_decision_available_at(mut self, at: OffsetDateTime) -> Result<Self, DeliveryError> {
        if self.mode != Mode::Live
            || self.decision_available_at.is_some()
            || !utc(at)
            || at < self.occurred_at
            || at < self.received_at
            || self.payload.common().venue != MarketVenue::Bybit
        {
            return Err(DeliveryError::Invalid("decision_available_at"));
        }
        match &self.payload {
            Payload::FlowBurst(data)
                if self.occurred_at - self.received_at
                    <= time::Duration::milliseconds(i64::from(data.window_ms)) => {}
            Payload::LargeTrade(_) if self.received_at >= self.occurred_at => {}
            _ => return Err(DeliveryError::Invalid("decision_available_at")),
        }
        self.decision_available_at = Some(at);
        Ok(self)
    }

    pub fn decision_available_at(&self) -> Option<OffsetDateTime> {
        self.decision_available_at
    }

    pub(crate) fn delivery_available_at(&self) -> OffsetDateTime {
        self.decision_available_at.unwrap_or(self.received_at)
    }

    pub fn with_explanation(mut self, explanation: Explanation) -> Result<Self, DeliveryError> {
        let common = self.payload.common();
        if self.explanation.is_some()
            || explanation.calculation_parameters.is_empty()
            || explanation.calculation_parameters.len() > 128
            || explanation
                .calculation_parameters
                .iter()
                .any(|(key, value)| !identifier(key) || !identifier(value))
            || explanation.source_states.is_empty()
            || explanation.source_states.len() > 128
            || !explanation.source_states.iter().any(|source| {
                source.venue == common.venue
                    && source.market == common.market
                    && source.symbol == common.symbol
            })
        {
            return Err(DeliveryError::Invalid("explanation"));
        }
        for (index, source) in explanation.source_states.iter().enumerate() {
            if !token(&source.symbol)
                || source
                    .reason
                    .as_ref()
                    .is_some_and(|reason| !identifier(reason))
                || source
                    .last_successful_frame
                    .is_some_and(|at| !utc(at) || at > self.delivery_available_at())
                || (source.quality == DataQuality::Complete
                    && source.last_successful_frame.is_none())
                || explanation.source_states[..index].iter().any(|previous| {
                    previous.venue == source.venue
                        && previous.market == source.market
                        && previous.symbol == source.symbol
                        && previous.channel == source.channel
                })
            {
                return Err(DeliveryError::Invalid("source_states"));
            }
        }
        self.explanation = Some(explanation);
        Ok(self)
    }

    pub fn with_source_generation(
        mut self,
        generation: SourceGeneration,
    ) -> Result<Self, DeliveryError> {
        if self.mode != Mode::Live || self.source_generation.is_some() || !generation.valid() {
            return Err(DeliveryError::Invalid("source_generation"));
        }
        if let Payload::StreamStatus(data) = &self.payload
            && uuid::Uuid::parse_str(&data.session_id).ok() != Some(generation.session)
        {
            return Err(DeliveryError::Invalid("status session"));
        }
        self.source_generation = Some(generation);
        Ok(self)
    }

    pub(crate) fn with_observation_receipt(
        mut self,
        receipt: ObservationReceipt,
    ) -> Result<Self, DeliveryError> {
        let common = self.payload.common();
        let generation = self
            .source_generation
            .ok_or(DeliveryError::Invalid("receipt generation"))?;
        if self.observation_receipt.is_some()
            || self.mode != Mode::Live
            || self.decision_available_at.is_none()
            || !receipt.valid()
            || receipt.session_id != generation.session
            || receipt.activation_id != Some(generation.activation)
            || receipt.key.venue != common.venue
            || Market::from(receipt.key.market) != common.market
            || receipt.key.symbol != common.symbol
            || receipt.profile_name.as_deref() != Some(common.profile)
            || !matches!(self.payload, Payload::FlowBurst(_) | Payload::LargeTrade(_))
            || self.evidence_refs() != vec![receipt.evidence_ref().as_str()]
        {
            return Err(DeliveryError::Invalid("observation receipt"));
        }
        self.observation_receipt = Some(receipt);
        Ok(self)
    }

    pub fn observation_receipt(&self) -> Option<&ObservationReceipt> {
        self.observation_receipt.as_ref()
    }

    pub fn source_generation(&self) -> Option<SourceGeneration> {
        self.source_generation
    }

    pub fn explanation(&self) -> Option<&Explanation> {
        self.explanation.as_ref()
    }

    pub fn evidence_refs(&self) -> Vec<&str> {
        match &self.payload {
            Payload::FlowBurst(data) => vec![&data.evidence_ref],
            Payload::LargeTrade(data) => vec![&data.evidence_ref],
            Payload::StreamStatus(_) => Vec::new(),
            Payload::CrossMarket(data) => vec![&data.evidence_ref],
            Payload::PositionChange(data) => {
                data.evidence_refs.iter().map(String::as_str).collect()
            }
        }
    }

    pub(crate) fn subscription_revision(&self) -> (&str, u64) {
        let common = self.payload.common();
        (common.subscription_id, common.applied_revision)
    }

    pub(crate) fn delivery_times(&self) -> (OffsetDateTime, OffsetDateTime, OffsetDateTime) {
        (
            self.occurred_at,
            self.received_at,
            self.payload.common().expires_at,
        )
    }

    pub(crate) fn target(&self) -> (MarketVenue, Market, &str, &str) {
        let common = self.payload.common();
        (common.venue, common.market, common.symbol, common.profile)
    }

    pub(crate) fn payload(&self) -> &Payload {
        &self.payload
    }

    pub(crate) fn snapshot(&self) -> SignalSnapshot {
        SignalSnapshot {
            audience: self.audience,
            trace_id: self.trace_id.clone(),
            occurred_at: self.occurred_at,
            received_at: self.received_at,
            decision_available_at: self.decision_available_at,
            payload: self.payload.clone(),
            explanation: self.explanation.clone(),
            source_generation: self.source_generation,
            observation_receipt: self.observation_receipt.clone(),
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn observation_id(&self) -> &str {
        &self.observation_id
    }

    pub fn mode(&self) -> Mode {
        self.mode
    }
    pub fn audience(&self) -> Audience {
        self.audience
    }
}
