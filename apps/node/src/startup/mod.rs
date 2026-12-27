//! Groups the startup phases: resources, realm, federation, listeners, background and test hooks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod backends;
pub mod background;
pub mod federation;
pub mod https;
pub mod layout;
pub mod listeners;
pub mod meeting;
pub mod query;
pub mod realm;
pub mod recovery;
pub mod resources;
pub mod restored;
mod sweeps;
pub mod test_hooks;
