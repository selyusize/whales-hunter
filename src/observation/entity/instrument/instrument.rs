use crate::observation::entity::{
    book::book::Book,
    market_event::market_event::{MarketEvent, MarketKind, MarketVenue, Trade},
    ticker::ticker::Ticker,
};
use std::collections::{HashMap, HashSet, VecDeque};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct InstrumentKey {
    pub venue: MarketVenue,
    pub market: MarketKind,
    pub symbol: String,
}

impl From<&MarketEvent> for InstrumentKey {
    fn from(event: &MarketEvent) -> Self {
        Self {
            venue: event.venue,
            market: event.market,
            symbol: event.symbol.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Quality {
    Connecting,
    WarmingUp,
    Ready,
    Degraded,
    Recovering,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceChannel {
    All,
    Trades,
    Book,
    Ticker,
    Liquidations,
    Heartbeat,
}

pub enum FeedInput {
    Event(Box<MarketEvent>),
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
    pub trades_quality: Quality,
    pub ticker_quality: Quality,
    pub liquidation_quality: Quality,
    pub heartbeat_quality: Quality,
    pub last_book_sequence: Option<u64>,
    pub last_ticker_sequence: Option<u64>,
    pub last_heartbeat_id: Option<u64>,
    pub trades: HashMap<TradeKey, (Trade, Option<OffsetDateTime>)>,
    pub trade_order: VecDeque<TradeKey>,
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
            trades_quality: Quality::Connecting,
            ticker_quality: Quality::Connecting,
            liquidation_quality: Quality::Connecting,
            heartbeat_quality: Quality::Connecting,
            last_book_sequence: None,
            last_ticker_sequence: None,
            last_heartbeat_id: None,
            trades: HashMap::new(),
            trade_order: VecDeque::new(),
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
        if channel == SourceChannel::All {
            self.transport_ready = false;
            self.explicit_session = true;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Book) {
            self.book.reset();
            self.book_quality = Quality::Degraded;
            self.last_book_sequence = None;
        }
        if matches!(
            channel,
            SourceChannel::All | SourceChannel::Trades | SourceChannel::Heartbeat
        ) {
            self.trades_quality = Quality::Degraded;
        }
        if matches!(channel, SourceChannel::All | SourceChannel::Ticker) {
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
