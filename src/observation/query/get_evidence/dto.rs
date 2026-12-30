use crate::observation::{
    entity::delivery_signal::delivery_signal::Explanation, port::history::HistoricalDeclaration,
};

pub struct EvidenceDto {
    pub declaration: HistoricalDeclaration,
    pub explanation: Explanation,
    pub evidence_refs: Vec<String>,
}
