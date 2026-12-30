use rust_decimal::Decimal;
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize)]
pub struct AddressVolume {
    pub buy_usd: Decimal,
    pub sell_usd: Decimal,
    pub gross_usd: Decimal,
    pub net_usd: Decimal,
    pub instruments: BTreeMap<String, InstrumentVolume>,
}

#[derive(Clone, Debug, Serialize)]
pub struct InstrumentVolume {
    pub buy_qty: Decimal,
    pub sell_qty: Decimal,
    pub net_qty: Decimal,
    pub gross_usd: Decimal,
    pub passive_usd: Option<Decimal>,
    pub passive_share: Option<Decimal>,
}
impl Default for InstrumentVolume {
    fn default() -> Self {
        Self {
            buy_qty: Decimal::ZERO,
            sell_qty: Decimal::ZERO,
            net_qty: Decimal::ZERO,
            gross_usd: Decimal::ZERO,
            passive_usd: Some(Decimal::ZERO),
            passive_share: None,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct SelectedAddress {
    pub account_ref: String,
    pub public_address: String,
    pub volume: AddressVolume,
    pub selection: &'static str,
}

#[derive(Serialize)]
pub struct RankReport {
    pub cutoff_ms: i64,
    pub ready: bool,
    pub reason: Option<String>,
    pub unique_trades: usize,
    pub venue_notional: Decimal,
    pub selected: Vec<SelectedAddress>,
}
