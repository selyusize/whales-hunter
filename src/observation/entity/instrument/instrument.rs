pub use crate::observation::entity::instrument_key::instrument_key::{
    InstrumentKey, Quality, SourceChannel,
};
use crate::observation::entity::{
    book::book::Book,
    market_event::market_event::{MarketEvent, MarketVenue, Trade},
    research::research::{Activation, MAX_NAMED_PROFILES, ResearchProfile, ResearchState},
    ticker::ticker::Ticker,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    time::{Duration, Instant},
};
use time::OffsetDateTime;
use uuid::Uuid;

pub enum FeedInput {
    SubscriptionBoundary {
        key: InstrumentKey,
        session_id: Uuid,
        request_id: Uuid,
        subscribe: bool,
        frame_sequence: u64,
        received_at: OffsetDateTime,
        at: Instant,
    },
    ActivateProfile {
        key: InstrumentKey,
        session_id: Uuid,
        name: String,
        config: ResearchProfile,
        activation_id: Uuid,
        at: Instant,
        received_ms: i64,
    },
    DeactivateProfile {
        key: InstrumentKey,
        session_id: Uuid,
        name: String,
        activation_id: Uuid,
    },
    Event(Box<MarketEvent>),
    TimedEvent {
        event: Box<MarketEvent>,
        at: Instant,
    },
    SubscribedAt {
        key: InstrumentKey,
        session_id: Uuid,
        at: Instant,
    },
    Tick {
        key: InstrumentKey,
        session_id: Uuid,
        at: Instant,
    },
    BookRecoveryStarted {
        key: InstrumentKey,
        session_id: Uuid,
    },
    BookResubscribed {
        key: InstrumentKey,
        session_id: Uuid,
        at: Instant,
    },
    Begin {
        key: InstrumentKey,
        session_id: Uuid,
    },
    Subscribed {
        key: InstrumentKey,
        session_id: Uuid,
    },
    End {
        key: InstrumentKey,
        session_id: Uuid,
    },
    Gap {
        key: InstrumentKey,
        session_id: Uuid,
        channel: SourceChannel,
    },
}

pub(crate) type TradeKey = (String, Option<i64>);
pub(crate) const TRADE_CACHE_LIMIT: usize = 16_384;

pub(crate) struct InstrumentState {
    pub session_id: Uuid,
    pub explicit_session: bool,
    pub transport_ready: bool,
    pub retired: HashSet<Uuid>,
    pub book: Book,
    pub ticker: Ticker,
    pub book_quality: Quality,
    pub book_recovery: bool,
    pub trades_quality: Quality,
    pub trade_warmup_required: bool,
    pub trade_warmup_since: Option<Instant>,
    pub trade_warmup_trades: u8,
    pub ticker_quality: Quality,
    pub liquidation_quality: Quality,
    pub heartbeat_quality: Quality,
    pub subscribed_at: Option<Instant>,
    pub last_seen: HashMap<SourceChannel, Instant>,
    pub last_successful_received_at: HashMap<SourceChannel, OffsetDateTime>,
    pub last_book_sequence: Option<u64>,
    pub last_ticker_sequence: Option<u64>,
    pub last_heartbeat_id: Option<u64>,
    pub last_coinbase_trade_id: Option<u64>,
    pub trades: HashMap<TradeKey, (Trade, Option<OffsetDateTime>)>,
    pub trade_order: VecDeque<TradeKey>,
    pub research: BTreeMap<String, ResearchState>,
    profile_definitions: HashMap<String, Vec<u8>>,
    activation_ids: HashSet<Uuid>,
    pub last_input_at: Option<Instant>,
    pub dynamic_boundary: Option<(u64, Instant)>,
    pub dynamic_generation: Option<Uuid>,
}

impl InstrumentState {
    pub fn new(session_id: Uuid) -> Self {
        Self {
            session_id,
            explicit_session: false,
            transport_ready: false,
            retired: HashSet::new(),
            book: Book::default(),
            ticker: Ticker::default(),
            book_quality: Quality::Connecting,
            book_recovery: false,
            trades_quality: Quality::Connecting,
            trade_warmup_required: false,
            trade_warmup_since: None,
            trade_warmup_trades: 0,
            ticker_quality: Quality::Connecting,
            liquidation_quality: Quality::Connecting,
            heartbeat_quality: Quality::Connecting,
            subscribed_at: None,
            last_seen: HashMap::new(),
            last_successful_received_at: HashMap::new(),
            last_book_sequence: None,
            last_ticker_sequence: None,
            last_heartbeat_id: None,
            last_coinbase_trade_id: None,
            trades: HashMap::new(),
            trade_order: VecDeque::new(),
            research: BTreeMap::new(),
            profile_definitions: HashMap::new(),
            activation_ids: HashSet::new(),
            last_input_at: None,
            dynamic_boundary: None,
            dynamic_generation: None,
        }
    }

    pub fn begin(&mut self, session_id: Uuid) {
        self.retired.insert(self.session_id);
        self.session_id = session_id;
        self.explicit_session = false;
        self.transport_ready = false;
        self.gap(SourceChannel::All);
        self.activation_ids.clear();
        self.last_input_at = None;
        self.dynamic_boundary = None;
        self.explicit_session = false;
        for quality in [
            &mut self.book_quality,
            &mut self.trades_quality,
            &mut self.ticker_quality,
            &mut self.liquidation_quality,
            &mut self.heartbeat_quality,
        ] {
            *quality = Quality::Connecting;
        }
    }

    pub fn subscription_boundary(
        &mut self,
        request_id: Uuid,
        subscribe: bool,
        frame_sequence: u64,
        at: Instant,
    ) -> bool {
        if request_id.is_nil()
            || frame_sequence == 0
            || self
                .dynamic_boundary
                .is_some_and(|(sequence, _)| frame_sequence <= sequence)
            || self.last_input_at.is_some_and(|previous| at < previous)
            || subscribe == self.dynamic_generation.is_some()
            || (subscribe && self.transport_ready)
        {
            return false;
        }
        self.gap(SourceChannel::All);
        self.dynamic_boundary = Some((frame_sequence, at));
        self.last_input_at = Some(at);
        if subscribe {
            self.dynamic_generation = Some(request_id);
            for quality in [
                &mut self.book_quality,
                &mut self.trades_quality,
                &mut self.ticker_quality,
                &mut self.liquidation_quality,
                &mut self.heartbeat_quality,
            ] {
                *quality = Quality::Connecting;
            }
            self.trade_warmup_required = true;
            self.subscribed_at = Some(at);
            self.subscribed();
        }
        true
    }

    pub fn activate_profile(
        &mut self,
        key: &InstrumentKey,
        name: String,
        config: ResearchProfile,
        activation: Activation,
    ) -> Result<(bool, bool), crate::Error> {
        if !self.explicit_session
            || !self.transport_ready
            || config.flow.key != *key
            || !config.valid()
            || !crate::observation::entity::subscription::subscription::topic_token(&name)
            || activation.id.is_nil()
        {
            return Ok((false, false));
        }
        let definition = serde_json::to_vec(&config)?;
        if self
            .profile_definitions
            .get(&name)
            .is_some_and(|known| *known != definition)
        {
            return Ok((false, false));
        }
        if let Some(current) = self.research.get(&name) {
            return Ok((current.activation == Some(activation), false));
        }
        if self.last_input_at.is_some_and(|last| activation.at < last)
            || self.subscribed_at.is_none_or(|ack| activation.at < ack)
            || (!self.profile_definitions.contains_key(&name)
                && self.profile_definitions.len() >= MAX_NAMED_PROFILES)
            || self.activation_ids.len() >= 4096
            || !self.activation_ids.insert(activation.id)
        {
            return Ok((false, false));
        }
        self.profile_definitions.insert(name.clone(), definition);
        self.last_input_at = Some(activation.at);
        self.research
            .insert(name, ResearchState::activate(config, activation));
        Ok((true, true))
    }

    pub fn deactivate_profile(&mut self, name: &str, activation_id: Uuid) -> bool {
        if self
            .research
            .get(name)
            .and_then(|state| state.activation)
            .is_some_and(|activation| activation.id == activation_id)
        {
            self.research.remove(name);
            true
        } else {
            false
        }
    }

    pub fn subscribed(&mut self) {
        self.transport_ready = true;
        for quality in [
            &mut self.book_quality,
            &mut self.trades_quality,
            &mut self.ticker_quality,
            &mut self.liquidation_quality,
            &mut self.heartbeat_quality,
        ] {
            if *quality == Quality::Connecting {
                *quality = Quality::WarmingUp;
            }
        }
    }

    pub fn gap(&mut self, channel: SourceChannel) {
        for research in self.research.values_mut() {
            research.gap(channel);
        }
        if channel == SourceChannel::All {
            self.research.retain(|name, _| name.is_empty());
        }
        if channel == SourceChannel::All {
            self.transport_ready = false;
            self.dynamic_generation = None;
            self.explicit_session = true;
            self.subscribed_at = None;
            self.last_seen.clear();
            self.last_successful_received_at.clear();
            self.book_recovery = false;
            self.last_coinbase_trade_id = None;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Book) {
            self.last_seen.remove(&SourceChannel::Book);
            self.last_successful_received_at
                .remove(&SourceChannel::Book);
            self.book.reset();
            self.book_quality = Quality::Degraded;
            self.last_book_sequence = None;
        }
        if matches!(
            channel,
            SourceChannel::All | SourceChannel::Trades | SourceChannel::Heartbeat
        ) {
            self.trades_quality = Quality::Degraded;
            self.last_successful_received_at
                .remove(&SourceChannel::Trades);
            self.trade_warmup_since = None;
            self.trade_warmup_trades = 0;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Ticker) {
            self.last_seen.remove(&SourceChannel::Ticker);
            self.last_successful_received_at
                .remove(&SourceChannel::Ticker);
            self.ticker.reset();
            self.ticker_quality = Quality::Degraded;
            self.last_ticker_sequence = None;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Liquidations) {
            self.liquidation_quality = Quality::Degraded;
            self.last_successful_received_at
                .remove(&SourceChannel::Liquidations);
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Heartbeat) {
            self.heartbeat_quality = Quality::Degraded;
            self.last_successful_received_at
                .remove(&SourceChannel::Heartbeat);
            self.last_heartbeat_id = None;
        }
    }
}

impl InstrumentState {
    pub fn observe(&mut self, channel: SourceChannel, at: Instant) {
        let last = self.last_seen.entry(channel).or_insert(at);
        *last = (*last).max(at);
    }

    pub fn expire(&mut self, venue: MarketVenue, at: Instant) -> Vec<SourceChannel> {
        let Some(since) = self.subscribed_at.filter(|_| self.transport_ready) else {
            return Vec::new();
        };
        let mut expired = Vec::new();
        for (channel, quality, seconds, supported) in [
            (SourceChannel::Trades, self.trades_quality, 30, true),
            (
                SourceChannel::Book,
                self.book_quality,
                5,
                matches!(venue, MarketVenue::Bybit | MarketVenue::Coinbase),
            ),
            (
                SourceChannel::Ticker,
                self.ticker_quality,
                5,
                venue == MarketVenue::Bybit,
            ),
            (
                SourceChannel::Heartbeat,
                self.heartbeat_quality,
                5,
                venue == MarketVenue::Coinbase,
            ),
        ] {
            if !supported
                || !matches!(
                    quality,
                    Quality::Ready | Quality::WarmingUp | Quality::Connecting
                )
            {
                continue;
            }
            let last = self
                .last_seen
                .get(&channel)
                .copied()
                .unwrap_or(since)
                .max(since);
            if at.saturating_duration_since(last) < Duration::from_secs(seconds) {
                continue;
            }
            self.gap(channel);
            match channel {
                SourceChannel::Trades => self.trades_quality = Quality::Stale,
                SourceChannel::Book => self.book_quality = Quality::Stale,
                SourceChannel::Ticker => self.ticker_quality = Quality::Stale,
                SourceChannel::Heartbeat => self.heartbeat_quality = Quality::Stale,
                _ => {}
            }
            expired.push(channel);
        }
        expired
    }
}
