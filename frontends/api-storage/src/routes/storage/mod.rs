//! Groups the storage routes: blobs, bucket usage, compression, connectors, backends, imports,
//! provider bucket limits, routing, deletion and NFS administration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod abe;
pub mod archive;
pub mod blobs;
pub mod bucket;
pub mod checks;
pub mod compression;
pub mod connectors;
pub mod deletion;
pub mod discovery;
pub mod distributed;
pub mod encryption;
pub mod group_backends;
pub mod imports;
pub mod moves;
pub mod nfs;
pub mod objects;
pub mod organize;
pub mod origin;
pub mod overflow;
pub mod query;
pub mod releases;
pub mod rename;
pub mod routing;
pub mod set_changes;
pub mod source_edit;
pub mod source_health;
pub mod table_jobs;
pub mod tables;
pub mod tabular;
pub mod text;
pub mod vfs_tunnel;
pub mod writes;

#[cfg(test)]
#[path = "reads_tests.rs"]
mod reads;
