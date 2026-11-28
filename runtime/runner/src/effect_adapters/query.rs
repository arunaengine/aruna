//! Hands query tasks to the node's worker supervisor; a node built without query workers
//! answers every task as unavailable.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::query::{QueryEffect, QueryError, QueryOutput};

use crate::driver::DriverContext;

pub(super) async fn dispatch_query(
    effect: QueryEffect,
    context: &DriverContext,
) -> Result<QueryOutput, QueryError> {
    let QueryEffect::Run { class, grant, task } = effect;
    match context.query_handle.as_ref() {
        Some(runner) => runner.run(class, *grant, *task).await,
        None => Err(QueryError::Unavailable(
            "this node runs no query workers".to_string(),
        )),
    }
}
