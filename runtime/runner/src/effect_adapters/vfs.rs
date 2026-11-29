//! Hands file server calls to the node's VFS adapter, answering unconfigured when none runs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::effects::{VfsEffect, VfsEvent, VfsFailure};

use crate::driver::DriverContext;

pub(super) async fn dispatch_vfs(effect: VfsEffect, context: &DriverContext) -> VfsEvent {
    match context.vfs_handle.as_ref() {
        Some(handle) => handle.execute(effect).await,
        None => VfsEvent::Failed(VfsFailure::Unconfigured),
    }
}
