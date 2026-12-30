use crate::observation::{
    error::HistoryError,
    query::{
        get_evidence::{self, HistoricalDeclaration, HistoricalSource},
        get_signal::{self, ObservationDto, Principal, Repository},
    },
};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Serialize)]
pub struct OverviewDto {
    pub observation: ObservationDto,
    pub declaration: HistoricalDeclaration,
    pub calculation_parameters: BTreeMap<String, String>,
    pub source_states: Vec<HistoricalSource>,
    pub evidence_refs: Vec<String>,
}

pub struct Aggregate<R> {
    signal: get_signal::fetcher::Fetcher<R>,
    evidence: get_evidence::fetcher::Fetcher<R>,
}
impl<R: Repository> Aggregate<R> {
    pub fn new(
        signal: get_signal::fetcher::Fetcher<R>,
        evidence: get_evidence::fetcher::Fetcher<R>,
    ) -> Self {
        Self { signal, evidence }
    }
    pub async fn fetch(
        &self,
        principal: Principal,
        id: String,
    ) -> Result<OverviewDto, HistoryError> {
        let observation = self
            .signal
            .fetch(get_signal::query::Query {
                principal: principal.clone(),
                id: id.clone(),
            })
            .await?;
        let evidence = self
            .evidence
            .fetch(get_evidence::query::Query {
                principal,
                id,
                delivery_id: observation.event.id().into(),
            })
            .await?;
        Ok(OverviewDto {
            observation,
            declaration: evidence.declaration,
            calculation_parameters: evidence.explanation.calculation_parameters,
            source_states: evidence.explanation.source_states,
            evidence_refs: evidence.evidence_refs,
        })
    }
}
