//! Writes the smaller rows anew that earlier releases stored in another form.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{Fate, RowError, Run, decode};
use aruna_core::auth::LASTING_GRANT_SECS;
use aruna_core::keyspaces::JOB_KEYSPACE;
use aruna_core::structs::execution::job::identity::EXTERNAL_DUE_PREFIX;
use aruna_core::structs::execution::job::local::{JobRecord, job_record_key, parse_schedule_key};
use aruna_core::structs::execution::job::rows::job_schedule_key;
use aruna_core::structs::execution::notification::{
    NotificationClass, NotificationKind, NotificationOutboxRecord, NotificationRecord,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, TokenRevocation};
use aruna_core::structs::storage::distribution::source_root::SourceRoot;
use aruna_core::structs::storage::group_backend::{BUCKET_TEMPLATE, GroupStorage};
use aruna_core::structs::storage::multipart::{
    MultipartChecksumType, MultipartObjectKey, MultipartObjectPart, MultipartObjectSummary,
};
use aruna_core::user::id::UserId;
use aruna_ops_data::transfer::abe_rekey::RekeyProgress;
use commonstorage::backup::BackupError;
use std::collections::{BTreeMap, HashMap};
use ulid::Ulid;

/// Former public setting of a group's own storage: each new bucket got `<prefix><name>` there.
const BUCKET_PREFIX: &str = "bucket_prefix";
/// The bytes of the key of a source root. One more byte marked it as checked.
const ROOT_KEY_BYTES: usize = 48;

/// What becomes of the value of a row whose key stays.
enum Renewed {
    Same,
    Value(Vec<u8>),
    Gone,
}

/// Notices and their outbox gain the watch they were sent for, which older ones do not name.
pub(super) fn renew_notices(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    renew(run, name, |_, value| {
        if decode::<NotificationRecord>(value).is_ok() {
            return Ok(Renewed::Same);
        }
        let notice = renew_notice(decode(value)?);
        Ok(Renewed::Value(postcard::to_allocvec(&notice)?))
    })
}

pub(super) fn renew_outbox(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    renew(run, name, |_, value| {
        if decode::<NotificationOutboxRecord>(value).is_ok() {
            return Ok(Renewed::Same);
        }
        let (outbox_id, notice): (Ulid, OldNotice) = decode(value)?;
        let record = renew_notice(notice);
        let notice = NotificationOutboxRecord { outbox_id, record };
        Ok(Renewed::Value(postcard::to_allocvec(&notice)?))
    })
}

/// The summary of an object of several parts gains the hashes that cover all of them. The rows of
/// the parts and of the versions that share them stay.
pub(super) fn renew_summaries(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    renew(run, name, |key, value| {
        match MultipartObjectKey::from_bytes(key)? {
            MultipartObjectKey::Part { .. } => {
                decode::<MultipartObjectPart>(value)?;
                return Ok(Renewed::Same);
            }
            MultipartObjectKey::Owner { .. } if value.is_empty() => return Ok(Renewed::Same),
            MultipartObjectKey::Owner { .. } => return Err(RowError::unreadable("it has a value")),
            MultipartObjectKey::Summary { .. } => {}
        }
        let Ok((checksum_type, part_count)) = decode::<(MultipartChecksumType, usize)>(value)
        else {
            let form: (MultipartChecksumType, usize, HashMap<String, Vec<u8>>) = decode(value)?;
            drop(form);
            return Ok(Renewed::Same);
        };
        let summary = MultipartObjectSummary {
            checksum_type,
            part_count,
            composite_hashes: HashMap::new(),
        };
        Ok(Renewed::Value(summary.to_bytes()?))
    })
}

/// An unfinished pass over an encrypted bucket gains its revision.
pub(super) fn renew_passes(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    renew(run, name, |_, value| {
        if RekeyProgress::decode(value).is_ok() {
            return Ok(Renewed::Same);
        }
        let (prefix, epoch, cursor, rekeyed) = decode(value)?;
        let progress = RekeyProgress {
            prefix,
            epoch,
            cursor,
            rekeyed,
            revision: 0,
        };
        Ok(Renewed::Value(postcard::to_allocvec(&progress)?))
    })
}

/// The former prefix for the buckets of a group's own storage becomes the template of today.
pub(super) fn renew_storages(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    renew(run, name, |_, value| {
        let mut storage: GroupStorage = decode(value)?;
        let Some(prefix) = storage.public_config.remove(BUCKET_PREFIX) else {
            return Ok(Renewed::Same);
        };
        let template = storage.public_config.entry(BUCKET_TEMPLATE.to_string());
        template.or_insert_with(|| format!("{prefix}{{bucket}}"));
        Ok(Renewed::Value(storage.to_bytes()?))
    })
}

/// The row of a source root keeps the root alone. The marks of checked roots are gone, so a new
/// coordinator checks each root again.
pub(super) fn renew_roots(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    renew(run, name, |key, value| {
        if key.len() == ROOT_KEY_BYTES + 1 {
            return Ok(Renewed::Gone);
        }
        let (root, _path, _config): (SourceRoot, String, BTreeMap<String, String>) = decode(value)?;
        Ok(Renewed::Value(root.to_bytes()?))
    })
}

/// A queued job that runs outside the node waits in a queue of its own now.
pub(super) fn split_queue(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    run.each_row(name, |new, key, value| {
        let (due_at, job_id) = parse_schedule_key(key)?;
        let job = old.get(JOB_KEYSPACE, &job_record_key(job_id))?;
        let job = job.map(|job| decode::<JobRecord>(&job)).transpose()?;
        let queued = job.as_ref().and_then(job_schedule_key).filter(|queued| {
            let same = parse_schedule_key(queued).is_ok_and(|entry| entry == (due_at, job_id));
            same && queued.starts_with(EXTERNAL_DUE_PREFIX) && queued.as_ref() != key
        });
        Ok(match queued {
            Some(queued) => {
                new.write(name, &queued, value)?;
                Fate::Rewritten
            }
            None => {
                new.write(name, key, value)?;
                Fate::Kept
            }
        })
    })
}

/// Moves the end of each revocation in the realm config. The rest of the config is left to the
/// decision over the rights of the realm.
pub(super) fn renew_config(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    renew(run, name, |_, value| {
        let mut config: RealmConfigDocument = decode(value)?;
        if config.revoked_tokens.is_empty() {
            return Ok(Renewed::Same);
        }
        extend_revocations(&mut config.revoked_tokens);
        Ok(Renewed::Value(postcard::to_allocvec(&config)?))
    })
}

/// Lets each entry of release 3.0.0-alpha.159 end as this one writes it: a week after the token.
/// Without it, the cut-off of a user is read as a week earlier, and tokens from it work again.
pub(super) fn extend_revocations(entries: &mut [TokenRevocation]) {
    for entry in entries {
        entry.expires_at = entry.expires_at.saturating_add(LASTING_GRANT_SECS);
    }
}

fn renew(
    run: &mut Run<'_>,
    name: &str,
    renewed: impl Fn(&[u8], &[u8]) -> Result<Renewed, RowError>,
) -> Result<(), BackupError> {
    run.each_row(name, |new, key, value| {
        Ok(match renewed(key, value)? {
            Renewed::Same => {
                new.write(name, key, value)?;
                Fate::Kept
            }
            Renewed::Value(value) => {
                new.write(name, key, &value)?;
                Fate::Rewritten
            }
            Renewed::Gone => Fate::Dropped,
        })
    })
}

/// A notice before it named the watch it was sent for.
type OldNotice = (
    Ulid,
    UserId,
    NotificationClass,
    NotificationKind,
    u64,
    Option<u64>,
);

fn renew_notice(notice: OldNotice) -> NotificationRecord {
    let (notification_id, recipient, class, kind, created_at_ms, read_at_ms) = notice;
    NotificationRecord {
        notification_id,
        recipient,
        class,
        kind,
        created_at_ms,
        read_at_ms,
        watch_authorization: None,
    }
}
