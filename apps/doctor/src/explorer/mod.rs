//! Owns the read-only inspection of a stopped node's persisted state.
//! Note that node-state prints the persisted identity including its network secret.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub(crate) mod commands;
mod decode;
mod present;
mod reader;
pub(crate) mod sql;

#[derive(Debug, thiserror::Error)]
pub(super) enum ExplorerError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Database(#[from] commonstorage::Error),
    #[error(transparent)]
    Irokle(#[from] irokle::Error),
    #[error(transparent)]
    Craqle(Box<craqle::CraqleError>),
    #[error("keyspace not found: {0}")]
    KeyspaceNotFound(String),
    #[error("no database at {0}: name the folder of a node's database")]
    MissingDatabase(String),
    #[error("the database at {0} is in use: stop the node first")]
    InUse(String),
    #[error("decode failed: {0}")]
    Decode(String),
    #[error("refused: {0}")]
    Refused(String),
    #[error("the query failed: {0}")]
    Sql(#[source] rusqlite::Error),
}

impl From<craqle::CraqleError> for ExplorerError {
    fn from(error: craqle::CraqleError) -> Self {
        Self::Craqle(Box::new(error))
    }
}

impl From<rusqlite::Error> for ExplorerError {
    fn from(error: rusqlite::Error) -> Self {
        match error.sqlite_error_code() {
            Some(rusqlite::ErrorCode::AuthorizationForStatementDenied) => {
                Self::Refused("the database is only read; use SELECT, WITH or EXPLAIN".to_string())
            }
            _ => Self::Sql(error),
        }
    }
}
