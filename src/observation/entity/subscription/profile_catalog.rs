use super::{
    application::SupportedProfiles,
    subscription::{EventType, RequiredQuality, Spec},
};
use crate::observation::{
    entity::{
        instrument_key::instrument_key::InstrumentKey,
        research::research::{MAX_NAMED_PROFILES, ResearchProfile},
    },
    error::SubscriptionError,
};
use rust_decimal::Decimal;
use std::collections::{BTreeSet, HashMap};

pub struct ProfileCatalog {
    configured: HashMap<(InstrumentKey, String), ResearchProfile>,
    supported: SupportedProfiles,
}

impl ProfileCatalog {
    pub fn new(profiles: Vec<(String, ResearchProfile)>) -> Result<Self, SubscriptionError> {
        let mut configured = HashMap::new();
        let mut supported = HashMap::new();
        let mut counts = HashMap::new();
        for (name, profile) in profiles {
            let key = &profile.flow.key;
            let mut events = BTreeSet::new();
            if profile.flow.single.is_some_and(|v| v > Decimal::ZERO) {
                events.insert(EventType::LargeTrade);
            }
            if profile.flow.net.is_some_and(|v| v > Decimal::ZERO) {
                events.insert(EventType::FlowBurst);
            }
            let spec = Spec {
                enabled: true,
                venue: key.venue,
                market: key.market.into(),
                symbols: vec![key.symbol.clone()],
                profile: name.clone(),
                events: events.iter().copied().collect(),
                required_quality: RequiredQuality::Complete,
                max_age_ms: 1,
            }
            .normalized()?;
            if !profile.valid() || spec.symbols != [key.symbol.clone()] {
                return Err(SubscriptionError::Invalid("profile configuration"));
            }
            let count = counts.entry(key.clone()).or_insert(0usize);
            *count += 1;
            if *count > MAX_NAMED_PROFILES {
                return Err(SubscriptionError::Invalid("too many profiles"));
            }
            let identity = (key.clone(), name);
            if configured.insert(identity.clone(), profile).is_some() {
                return Err(SubscriptionError::Invalid("duplicate profile"));
            }
            supported.insert(identity, events);
        }
        Ok(Self {
            configured,
            supported,
        })
    }

    pub fn supported(&self) -> SupportedProfiles {
        self.supported.clone()
    }

    pub fn get(&self, key: &InstrumentKey, name: &str) -> Option<&ResearchProfile> {
        self.configured.get(&(key.clone(), name.to_owned()))
    }
}
