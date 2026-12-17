//! Groups the storage records: backends, blobs, versions, uploads, usage and routing rules.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod abe;
pub mod abe_access;
pub mod backend_import;
pub mod backends;
pub mod blob;
pub mod broken;
pub mod bucket_metadata;
pub mod cleanup;
pub mod data;
pub mod dataset_description;
pub mod dataset_location;
pub mod delete_audit;
pub mod discovery;
pub mod distribution;
pub mod encryption;
pub mod format;
pub mod glob;
pub mod global_id;
pub mod group_backend;
pub mod holders;
pub mod key_audit;
pub mod link;
pub mod linked_job;
pub mod listing;
pub mod metadata_registry;
pub mod mirror_repair;
pub mod multipart;
pub mod node_info;
pub mod object_read;
pub mod origin;
pub mod pithos;
pub mod proof;
pub mod read_grant;
pub mod release;
pub mod replication;
pub mod replication_queue;
pub mod routing;
pub mod share;
pub mod storage_purge;
pub mod table_bucket;
pub mod table_job;
pub mod transition;
pub mod usage;
pub mod vfs;
