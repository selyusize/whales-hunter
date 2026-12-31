use crate::observation::entity::market_event::market_event::{
    MarketEvent, MarketKind, MarketVenue,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq, serde::Deserialize, serde::Serialize)]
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

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceChannel {
    All,
    Trades,
    Book,
    Ticker,
    Liquidations,
    Heartbeat,
}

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
