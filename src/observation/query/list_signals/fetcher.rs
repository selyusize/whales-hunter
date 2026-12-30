use super::{
    dto::{Page, decode_cursor, encode_cursor},
    query::Query,
};
use crate::observation::{
    entity::subscription::subscription::topic_token,
    error::HistoryError,
    port::history::{Position, Repository},
};
use std::sync::Arc;

pub struct Fetcher<R> {
    history: Arc<R>,
}
impl<R: Repository> Fetcher<R> {
    pub fn new(history: Arc<R>) -> Self {
        Self { history }
    }
    pub async fn fetch(&self, query: Query) -> Result<Page, HistoryError> {
        if !topic_token(&query.symbol) || !(1..=100).contains(&query.limit) {
            return Err(HistoryError::Invalid);
        }
        let symbol = query.symbol.to_ascii_uppercase();
        let after = query
            .cursor
            .as_deref()
            .map(|cursor| decode_cursor(cursor, &query.principal, &symbol))
            .transpose()?;
        let mut rows = self
            .history
            .list(&query.principal, &symbol, query.limit + 1, after.as_ref())
            .await?;
        let next_cursor = if rows.len() > query.limit as usize {
            rows.truncate(query.limit as usize);
            let last = rows
                .last()
                .ok_or_else(|| HistoryError::Corrupt("empty page".into()))?;
            Some(encode_cursor(
                Position {
                    occurred_micros: last.occurred_micros,
                    id: last.observation.observation_id.clone(),
                },
                &query.principal,
                &symbol,
            )?)
        } else {
            None
        };
        Ok(Page {
            items: rows.into_iter().map(|r| r.observation).collect(),
            next_cursor,
        })
    }
}
