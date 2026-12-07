//! Query parameters and keyset paging for node and group inventories.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::cursor;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use utoipa::IntoParams;

use crate::error::{ServerError, ServerResult};

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct InventoryQuery {
    /// Opaque next_cursor from the preceding page with the same filter.
    pub cursor: Option<String>,
    /// Maximum rows per page, default 100, clamped to 1 through 500.
    pub limit: Option<usize>,
    /// Case-insensitive substring to match against the listed records.
    pub q: Option<String>,
}

impl InventoryQuery {
    pub fn limit(&self) -> usize {
        self.limit.unwrap_or(100).clamp(1, 500)
    }

    pub fn after<K: DeserializeOwned>(&self) -> ServerResult<Option<K>> {
        self.cursor
            .as_ref()
            .map(cursor::decode_value)
            .transpose()
            .map_err(|_| ServerError::BadRequest)
    }

    pub fn matches(&self, fields: &[&str]) -> bool {
        self.q.as_deref().is_none_or(|text| {
            let needle = text.trim().to_lowercase();
            fields
                .iter()
                .any(|field| field.to_lowercase().contains(&needle))
        })
    }

    pub fn page<T, K>(
        &self,
        rows: &mut Vec<T>,
        key: impl Fn(&T) -> K,
    ) -> ServerResult<Option<String>>
    where
        K: Ord + Serialize + DeserializeOwned,
    {
        if let Some(after) = self.after()? {
            rows.retain(|row| key(row) > after);
        }
        rows.sort_by_cached_key(&key);
        self.finish(rows, key)
    }

    pub fn finish<T, K: Serialize>(
        &self,
        rows: &mut Vec<T>,
        key: impl Fn(&T) -> K,
    ) -> ServerResult<Option<String>> {
        if rows.len() <= self.limit() {
            return Ok(None);
        }
        rows.truncate(self.limit());
        rows.last()
            .map(|row| cursor::encode_value(&key(row)))
            .transpose()
            .map_err(|error| ServerError::InternalError(error.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumes_removed_row() {
        let mut query = InventoryQuery {
            limit: Some(2),
            q: Some("LAB".into()),
            ..Default::default()
        };
        let mut records = vec![("3", "lab"), ("2", "laboratory"), ("1", "Lab")];
        records.retain(|(_, name)| query.matches(&[name]));
        query.cursor = query.page(&mut records, |row| row.0.to_owned()).unwrap();
        assert_eq!(records, [("1", "Lab"), ("2", "laboratory")]);
        let mut later = vec![("1", "Lab"), ("3", "lab")];
        assert!(
            query
                .page(&mut later, |row| row.0.to_owned())
                .unwrap()
                .is_none()
        );
        assert_eq!(later, [("3", "lab")]);
    }
}
