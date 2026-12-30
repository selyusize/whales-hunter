pub use crate::observation::entity::instrument_key::instrument_key::{
    InstrumentKey, SourceChannel,
};
use crate::observation::entity::{
    book::book::Book,
    market_event::market_event::{MarketEvent, MarketVenue, Trade},
    research::research::ResearchState,
    ticker::ticker::Ticker,
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::{Duration, Instant},
};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Quality {
    Connecting,
    WarmingUp,
    Ready,
    Degraded,
    Recovering,
    Stale,
}

pub enum FeedInput {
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
    pub last_book_sequence: Option<u64>,
    pub last_ticker_sequence: Option<u64>,
    pub last_heartbeat_id: Option<u64>,
    pub last_coinbase_trade_id: Option<u64>,
    pub trades: HashMap<TradeKey, (Trade, Option<OffsetDateTime>)>,
    pub trade_order: VecDeque<TradeKey>,
    pub research: Option<ResearchState>,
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
            last_book_sequence: None,
            last_ticker_sequence: None,
            last_heartbeat_id: None,
            last_coinbase_trade_id: None,
            trades: HashMap::new(),
            trade_order: VecDeque::new(),
            research: None,
        }
    }

    pub fn begin(&mut self, session_id: Uuid) {
        self.retired.insert(self.session_id);
        self.session_id = session_id;
        self.explicit_session = false;
        self.transport_ready = false;
        self.gap(SourceChannel::All);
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
        if let Some(research) = &mut self.research {
            research.gap(channel);
        }
        if channel == SourceChannel::All {
            self.transport_ready = false;
            self.explicit_session = true;
            self.subscribed_at = None;
            self.last_seen.clear();
            self.book_recovery = false;
            self.last_coinbase_trade_id = None;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Book) {
            self.last_seen.remove(&SourceChannel::Book);
            self.book.reset();
            self.book_quality = Quality::Degraded;
            self.last_book_sequence = None;
        }
        if matches!(
            channel,
            SourceChannel::All | SourceChannel::Trades | SourceChannel::Heartbeat
        ) {
            self.trades_quality = Quality::Degraded;
            self.trade_warmup_since = None;
            self.trade_warmup_trades = 0;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Ticker) {
            self.last_seen.remove(&SourceChannel::Ticker);
            self.ticker.reset();
            self.ticker_quality = Quality::Degraded;
            self.last_ticker_sequence = None;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Liquidations) {
            self.liquidation_quality = Quality::Degraded;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Heartbeat) {
            self.heartbeat_quality = Quality::Degraded;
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
