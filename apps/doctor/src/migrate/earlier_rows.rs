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

#[cfg(test)]
mod tests {
    use super::super::tests::OldFolder;
    use super::*;
    use crate::bundle::tests::insert;
    use crate::copy::tests::node_rows;
    use crate::tests::fixtures::{named_kind, open_database};
    use aruna_core::auth::{MAX_TOKEN_LIFETIME, user_cutoff_hash};
    use aruna_core::calls::{IoResult, Next};
    use aruna_core::keyspaces::{
        ABE_REKEY_KEYSPACE, NOTIFICATION_INBOX_KEYSPACE, NOTIFICATION_OUTBOX_KEYSPACE,
        OBJECT_METADATA_KEYSPACE, REALM_CONFIG_KEYSPACE, SCHEDULE_INDEX_KEYSPACE,
        SOURCE_ROOT_KEYSPACE, STORAGE_BACKEND_KEYSPACE, USER_KEYSPACE,
    };
    use aruna_core::operation::Operation;
    use aruna_core::structs::execution::job::identity::{JobExecutionClass, JobState};
    use aruna_core::structs::execution::job::local::{due_index_key, external_due_key};
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::identity::user::User;
    use aruna_core::structs::storage::backend_import::TokenGrant;
    use aruna_core::structs::storage::group_backend::GroupBackendKind;
    use aruna_ops_identity::auth::bearer_token::GrantValidOperation;
    use serde::Serialize;

    /// The first row of the keyspace `name` in `old`.
    fn first_row(old: &OldFolder, name: &str) -> (Vec<u8>, Vec<u8>) {
        let rows = node_rows(&old.from).into_iter();
        let mut rows = rows.filter(|((space, _), _)| space == name);
        let ((_, key), value) = rows.next().unwrap();
        (key, value)
    }

    /// The value that the step of the keyspace `name` writes for the only row `value`.
    fn renewed(name: &str, key: &[u8], value: &impl Serialize) -> Option<Vec<u8>> {
        let old = OldFolder::new(named_kind(), 2);
        let database = open_database(&old.from);
        let rows = database.keyspace(name, Default::default()).unwrap();
        rows.clear().unwrap();
        insert(&database, name, key, &postcard::to_allocvec(value).unwrap());
        drop((rows, database));
        let new = old.step(name);
        assert_eq!(new.unreadable, Vec::<String>::new());
        new.rows.get(&(name.to_string(), key.to_vec())).cloned()
    }

    #[test]
    fn current_rows_stay() {
        for number in 1..=3 {
            let old = OldFolder::new(named_kind(), number);
            let before = node_rows(&old.from);
            for name in [
                NOTIFICATION_INBOX_KEYSPACE,
                NOTIFICATION_OUTBOX_KEYSPACE,
                OBJECT_METADATA_KEYSPACE,
                STORAGE_BACKEND_KEYSPACE,
                SCHEDULE_INDEX_KEYSPACE,
            ] {
                let new = old.step(name);
                assert_eq!(new.unreadable, Vec::<String>::new());
                let mut kept = before.clone();
                kept.retain(|(space, _), _| space == name);
                assert_eq!(new.rows, kept, "{name}");
            }
        }
    }

    #[test]
    fn notices_gain_watch() {
        let old = OldFolder::new(named_kind(), 1);
        let (key, value) = first_row(&old, NOTIFICATION_INBOX_KEYSPACE);
        let mut notice: NotificationRecord = decode(&value).unwrap();
        notice.watch_authorization = None;
        let former: OldNotice = (
            notice.notification_id,
            notice.recipient,
            notice.class,
            notice.kind.clone(),
            notice.created_at_ms,
            notice.read_at_ms,
        );
        let value = renewed(NOTIFICATION_INBOX_KEYSPACE, &key, &former).unwrap();
        assert_eq!(NotificationRecord::from_bytes(&value).unwrap(), notice);
        let outbox_id = Ulid::from_parts(1, 1);
        let value = renewed(NOTIFICATION_OUTBOX_KEYSPACE, &key, &(outbox_id, former)).unwrap();
        let sent = NotificationOutboxRecord::from_bytes(&value).unwrap();
        assert_eq!((sent.outbox_id, sent.record), (outbox_id, notice));
    }

    #[test]
    fn summaries_gain_hashes() {
        let former = (MultipartChecksumType::Composite, 3_usize);
        let key = MultipartObjectKey::summary(Ulid::from_parts(1, 1));
        let key = key.to_bytes().unwrap();
        let value = renewed(OBJECT_METADATA_KEYSPACE, &key, &former).unwrap();
        let summary = MultipartObjectSummary::from_bytes(&value).unwrap();
        assert_eq!((summary.checksum_type, summary.part_count), former);
        assert!(summary.composite_hashes.is_empty());
    }

    #[test]
    fn passes_gain_revision() {
        let former = ("reads/", 7_u64, vec![1_u8, 2], 5_u64);
        let value = renewed(ABE_REKEY_KEYSPACE, b"bucket", &former).unwrap();
        let pass = RekeyProgress::decode(&value).unwrap();
        assert_eq!(
            (pass.prefix.as_str(), pass.epoch, pass.cursor, pass.rekeyed),
            former
        );
        assert_eq!(pass.revision, 0);
    }

    #[test]
    fn prefix_becomes_template() {
        let old = OldFolder::new(named_kind(), 1);
        let (_, user) = first_row(&old, USER_KEYSPACE);
        let user: User = decode(&user).unwrap();
        let time = std::time::SystemTime::UNIX_EPOCH;
        let mut storage = GroupStorage {
            backend_id: Ulid::from_parts(1, 1),
            group_id: Ulid::from_parts(1, 2),
            name: "lab".to_string(),
            kind: GroupBackendKind::S3,
            public_config: HashMap::from([(BUCKET_PREFIX.to_string(), "lab-".to_string())]),
            created_at: time,
            updated_at: time,
            created_by: user.user_id,
            disabled: false,
            cleanup: Default::default(),
        };
        let value = renewed(STORAGE_BACKEND_KEYSPACE, b"storage", &storage).unwrap();
        storage.public_config =
            HashMap::from([(BUCKET_TEMPLATE.to_string(), "lab-{bucket}".to_string())]);
        assert_eq!(GroupStorage::from_bytes(&value).unwrap(), storage);
    }

    #[test]
    fn roots_stand_alone() {
        let root = SourceRoot {
            kind: SourceConnectorKind::S3,
            public_config: BTreeMap::from([("bucket".to_string(), "reads".to_string())]),
            namespace: None,
        };
        let config = BTreeMap::from([("file".to_string(), "a.fa".to_string())]);
        let key = [1; ROOT_KEY_BYTES];
        let value = renewed(SOURCE_ROOT_KEYSPACE, &key, &(&root, "a.fa", config)).unwrap();
        assert_eq!(value, root.to_bytes().unwrap());
        let mark = [1; ROOT_KEY_BYTES + 1];
        assert_eq!(renewed(SOURCE_ROOT_KEYSPACE, &mark, &()), None);
    }

    #[test]
    fn external_jobs_requeue() {
        let old = OldFolder::new(named_kind(), 1);
        let (_, value) = first_row(&old, JOB_KEYSPACE);
        let mut job: JobRecord = decode(&value).unwrap();
        (job.state, job.locally_exhausted) = (JobState::Queued, false);
        let queued = due_index_key(job.due_at_ms, job.job_id);
        for (class, expected) in [
            (JobExecutionClass::InProcess, queued.clone()),
            (
                JobExecutionClass::ExternalAttempt,
                external_due_key(job.due_at_ms, job.job_id),
            ),
        ] {
            job.execution_class = class;
            let database = open_database(&old.from);
            let rows = database.keyspace(SCHEDULE_INDEX_KEYSPACE, Default::default());
            rows.unwrap().clear().unwrap();
            insert(&database, SCHEDULE_INDEX_KEYSPACE, &queued, b"");
            let key = job_record_key(job.job_id);
            insert(&database, JOB_KEYSPACE, &key, &job.to_bytes().unwrap());
            drop(database);
            let rows = old.step(SCHEDULE_INDEX_KEYSPACE).rows;
            let keys: Vec<_> = rows.into_keys().map(|(_, key)| key).collect();
            assert_eq!(keys, [expected.to_vec()]);
        }
    }

    /// Release 3.0.0-alpha.159 wrote a cut-off as its moment plus 366 days, and a revoked token
    /// with its own end.
    #[test]
    fn old_cutoffs_hold() {
        const CUTOFF: u64 = 2_000_000_000;
        let old = OldFolder::new(named_kind(), 1);
        let (key, value) = first_row(&old, REALM_CONFIG_KEYSPACE);
        let mut config: RealmConfigDocument = decode(&value).unwrap();
        let users = node_rows(&old.from).into_iter();
        let users = users.filter(|((space, _), _)| space == USER_KEYSPACE);
        let users = users.map(|(_, value)| decode::<User>(&value).unwrap().user_id);
        let users: Vec<_> = users.collect();
        let [switched_off, all_revoked, unlinked, other, ..] = users[..] else {
            panic!("the realm has {} users", users.len());
        };
        let cutoff = |user| TokenRevocation {
            token_hash: user_cutoff_hash(user),
            expires_at: CUTOFF + MAX_TOKEN_LIFETIME,
        };
        config.revoked_tokens = [&switched_off, &all_revoked, &unlinked].map(cutoff).into();
        config.revoked_tokens.push(TokenRevocation {
            token_hash: "revoked".to_string(),
            expires_at: CUTOFF + 900,
        });
        config.revocation_floor = CUTOFF;
        let value = postcard::to_allocvec(&config).unwrap();
        insert(
            &open_database(&old.from),
            REALM_CONFIG_KEYSPACE,
            &key,
            &value,
        );

        let new = old.step(REALM_CONFIG_KEYSPACE);

        let renewed = &new.rows[&(REALM_CONFIG_KEYSPACE.to_string(), key)];
        // The answer of the node a minute after the cut-off for a token of `issued`.
        let is_valid = |config: &[u8], issued, token: &str, user, via| {
            let grant = TokenGrant {
                token_hash: token.to_string(),
                issuer: config_realm(config),
                issued_at_secs: issued,
                expires_at_secs: issued + 30 * 24 * 60 * 60,
                via,
            };
            let mut check = GrantValidOperation::new(&grant, &user);
            check.stamp((CUTOFF + 60) * 1000);
            check.first().unwrap();
            let config = IoResult::Values(vec![Some(config.to_vec().into())]);
            // A linked login that is not cut off is looked up next.
            !matches!(check.next(config), Ok(Next::Done(false)))
        };
        let day_before = CUTOFF - 24 * 60 * 60;
        for (user, via) in [
            (switched_off, None),
            (all_revoked, None),
            (other, Some(unlinked)),
        ] {
            assert!(!is_valid(renewed, day_before, "old", user, via));
            assert!(!is_valid(renewed, CUTOFF - 1, "old", user, via));
            assert!(is_valid(renewed, CUTOFF, "new", user, via));
            // Without the step the last week before the cut-off works again.
            assert!(is_valid(&value, day_before, "old", user, via));
        }
        assert!(is_valid(renewed, day_before, "old", other, None));
        assert!(!is_valid(renewed, day_before, "revoked", other, None));
        // Nothing else of the config changed.
        let mut renewed: RealmConfigDocument = decode(renewed).unwrap();
        for entry in &mut renewed.revoked_tokens {
            entry.expires_at -= LASTING_GRANT_SECS;
        }
        assert_eq!(renewed, config);
    }

    fn config_realm(config: &[u8]) -> aruna_core::structs::identity::realm::RealmId {
        decode::<RealmConfigDocument>(config).unwrap().realm_id
    }
}
