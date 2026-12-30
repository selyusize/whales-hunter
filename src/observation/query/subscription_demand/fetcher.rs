use crate::observation::{
    entity::{instrument_key::instrument_key::InstrumentKey, subscription::repository::Repository},
    error::SubscriptionError,
};
use std::collections::{BTreeSet, HashMap};

pub struct Fetcher<'a, R> {
    subscriptions: &'a R,
}

impl<'a, R: Repository> Fetcher<'a, R> {
    pub fn new(subscriptions: &'a R) -> Self {
        Self { subscriptions }
    }

    pub async fn fetch(
        &self,
    ) -> Result<HashMap<InstrumentKey, BTreeSet<String>>, SubscriptionError> {
        let mut demand: HashMap<InstrumentKey, BTreeSet<String>> = HashMap::new();
        for declaration in self.subscriptions.active().await? {
            for key in declaration.spec.instrument_keys() {
                demand
                    .entry(key)
                    .or_default()
                    .insert(declaration.spec.profile.clone());
            }
        }
        Ok(demand)
    }
}
