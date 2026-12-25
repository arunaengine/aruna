//! Writes the smaller rows anew that earlier releases stored in another form.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::admin_events::OldAdminEvent;
use super::rows::{Fate, RowError, Run, decode};
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::auth::LASTING_GRANT_SECS;
use aruna_core::compute::ExecutorCapability;
use aruna_core::compute::quota::{ComputeDemandSnapshot, DemandFamily};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::JOB_KEYSPACE;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::reducer::revocation::{revoked_token_entry, revoked_token_path};
use aruna_core::structs::execution::job::identity::EXTERNAL_DUE_PREFIX;
use aruna_core::structs::execution::job::local::{JobRecord, job_record_key, parse_schedule_key};
use aruna_core::structs::execution::job::rows::job_schedule_key;
use aruna_core::structs::execution::notification::{
    NotificationClass, NotificationKind, NotificationOutboxRecord, NotificationRecord,
};
use aruna_core::structs::identity::group_delete::{
    GroupDeletePhase, GroupDeletePlan, GroupDeleteRecord,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, TokenRevocation};
use aruna_core::structs::storage::distribution::source_root::SourceRoot;
use aruna_core::structs::storage::group_backend::{BUCKET_TEMPLATE, GroupStorage};
use aruna_core::structs::storage::multipart::{
    MultipartChecksumType, MultipartObjectKey, MultipartObjectPart, MultipartObjectSummary,
};
use aruna_core::structs::storage::node_info::{
    AdvertisementEpoch, NodeInfoDocument, NodeUrls, NodeUtilization,
};
use aruna_core::structs::storage::share::{ShareLink, ShareTarget};
use aruna_core::types::GroupId;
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

/// The record of a deleted group loses its event, which has another form now and belongs to the
/// history that stays behind. An attempt that is still open ends on every node, and with it the
/// fence that keeps new nodes out. If one node had finished it, the realm decides on that deletion.
pub(super) fn renew_deletions(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let mut open = Vec::new();
    renew(run, name, |key, value| {
        if key.starts_with(b"realm") {
            return Ok(Renewed::Gone);
        }
        if key.len() != size_of::<Ulid>() {
            return Ok(Renewed::Same);
        }
        type OldDeletion = (GroupDeletePlan, GroupDeletePhase, Option<UserId>);
        let ((plan, phase, deleted_by), _event): (OldDeletion, Option<OldAdminEvent>) =
            decode(value)?;
        if phase == GroupDeletePhase::Preparing {
            open.push(plan.group_id);
            return Ok(Renewed::Gone);
        }
        let record = GroupDeleteRecord {
            plan,
            phase,
            deleted_by,
            event: None,
        };
        Ok(Renewed::Value(record.to_bytes()?))
    })?;
    run.notes.extend(open.into_iter().map(|group_id| {
        format!(
            "the deletion of group {group_id} was still open here and ends. The group stays, unless \
             another node had finished the deletion"
        )
    }));
    Ok(())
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

/// Nobody noted where the parts of a dataset lay in buckets of other groups when its link was made.
/// So the link opens none there any more, and its owner has to make a new one for them.
pub(super) fn renew_links(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let (old, mut narrowed) = (run.old, 0_u64);
    renew(run, name, |key, value| {
        let link = read_link(&old.open_sealed(name, key, value)?)?;
        if !matches!(link.target, ShareTarget::Dataset { .. }) {
            return Ok(Renewed::Same);
        }
        narrowed += u64::from(link.revoked_at.is_none());
        Ok(Renewed::Value(old.seal(name, key, &link.to_bytes()?)?))
    })?;
    if narrowed > 0 {
        run.notes.push(format!(
            "{NARROW_LINKS}: {narrowed}. Their owners have to make new ones for the other parts"
        ));
    }
    Ok(())
}

/// What `migrate` and `check` tell of the links from [`renew_links`] that are not revoked.
pub(super) const NARROW_LINKS: &str =
    "links to datasets that open only the buckets of their own group now";

/// Reads the opened row of a link. That of a dataset named nothing but the dataset.
pub(super) fn read_link(link: &[u8]) -> Result<ShareLink, RowError> {
    const DATASET: u32 = 3;
    let ((id, group_id, kind), rest) = postcard::take_from_bytes::<(Ulid, GroupId, u32)>(link)?;
    if kind != DATASET {
        return decode(link);
    }
    let (document_id, rest) = postcard::take_from_bytes(rest)?;
    let target = ShareTarget::Dataset {
        document_id,
        places: Some(Vec::new()),
        contents: Vec::new(),
    };
    decode(&[&postcard::to_allocvec(&(id, group_id, target))?[..], rest].concat())
}

/// Keeps only the node's own facts, without the open jobs of its groups, see [`read_facts`]. If the
/// first step deleted the own row of another node, that one numbers its facts from 1 again, and an
/// older row here would refuse them. Each node announces its own.
pub(super) fn renew_facts(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let own = run.old.node;
    renew(run, name, |key, value| {
        if key != own.as_bytes() {
            return Ok(Renewed::Gone);
        }
        let facts = read_facts(value)?.to_bytes()?;
        Ok(match facts == value {
            true => Renewed::Same,
            false => Renewed::Value(facts),
        })
    })
}

/// Reads the facts of a node without the open jobs of its groups, which had another form. The node
/// counts them anew at its start, and until then its row says that some are missing.
pub(super) fn read_facts(value: &[u8]) -> Result<NodeInfoDocument, RowError> {
    type Head = (
        (NodeId, Vec<ExecutorCapability>, BTreeMap<String, String>),
        (NodeUrls, NodeUtilization, u64, AdvertisementEpoch),
        [bool; 2],
    );
    type OldDemand = (
        AdvertisementEpoch,
        Vec<(GroupId, Vec<DemandFamily>, bool)>,
        bool,
    );
    let (_, rest) = postcard::take_from_bytes::<Head>(value)?;
    let head = &value[..value.len() - rest.len()];
    let ((epoch, groups, truncated), rest) = postcard::take_from_bytes::<OldDemand>(rest)?;
    let demand = ComputeDemandSnapshot {
        epoch,
        groups: Vec::new(),
        truncated: truncated || !groups.is_empty(),
    };
    decode(&[head, &postcard::to_allocvec(&demand)?, rest].concat())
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

/// Moves the same ends in the state that every config is built from, where the path of a revocation
/// names its end too. The states of other documents stay.
pub(super) fn renew_state(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    renew(run, name, |_, value| {
        let mut state: AdminDocumentState = decode(value)?;
        let AdminDocumentTarget::RealmConfig { .. } = &state.target else {
            return Ok(Renewed::Same);
        };
        let moved = |path: &str| {
            let (hash, end, owner) = revoked_token_entry(path)?;
            let new = end.saturating_add(LASTING_GRANT_SECS);
            Some((end, new, revoked_token_path(hash, new, &owner)))
        };
        if state.conflicts.keys().any(|path| moved(path).is_some()) {
            return Err(RowError::unreadable("a revocation in it has two values"));
        }
        let mut is_changed = false;
        for (path, mut version) in std::mem::take(&mut state.user_subject_ids) {
            let Some((end, new, renamed)) = moved(&path) else {
                state.user_subject_ids.insert(path, version);
                continue;
            };
            if version.value != Some(end.to_string()) {
                return Err(RowError::unreadable("a revocation in it names two ends"));
            }
            version.value = Some(new.to_string());
            state.user_subject_ids.insert(renamed, version);
            is_changed = true;
        }
        for (path, dots) in std::mem::take(&mut state.equivalent_value_dots) {
            let renamed = moved(&path).map(|(_, _, renamed)| renamed);
            is_changed |= renamed.is_some();
            (state.equivalent_value_dots).insert(renamed.unwrap_or(path), dots);
        }
        if !is_changed {
            return Ok(Renewed::Same);
        }
        let next = state.revocation_next_expiry;
        state.revocation_next_expiry = next.map(|end| end.saturating_add(LASTING_GRANT_SECS));
        Ok(Renewed::Value(postcard::to_allocvec(&state)?))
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
    mut renewed: impl FnMut(&[u8], &[u8]) -> Result<Renewed, RowError>,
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
        ABE_REKEY_KEYSPACE, DOCUMENT_STATE_KEYSPACE, GROUP_DELETE_KEYSPACE,
        NOTIFICATION_INBOX_KEYSPACE, NOTIFICATION_OUTBOX_KEYSPACE, OBJECT_METADATA_KEYSPACE,
        REALM_CONFIG_KEYSPACE, SCHEDULE_INDEX_KEYSPACE, SOURCE_ROOT_KEYSPACE,
        STORAGE_BACKEND_KEYSPACE, USER_ACCESS_KEYSPACE, USER_KEYSPACE,
    };
    use aruna_core::operation::Operation;
    use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
    use aruna_core::reducer::overlay::materialized_realm_config;
    use aruna_core::structs::execution::job::identity::{JobExecutionClass, JobState};
    use aruna_core::structs::execution::job::local::{due_index_key, external_due_key};
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::identity::user::User;
    use aruna_core::structs::storage::backend_import::TokenGrant;
    use aruna_core::structs::storage::blob::UserAccess;
    use aruna_core::structs::storage::group_backend::GroupBackendKind;
    use aruna_ops_data::s3::access::cutoff::{CutoffSweepConfig, CutoffSweepOperation};
    use aruna_ops_identity::auth::bearer_token::GrantValidOperation;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_storage::storage::worker::FjallStorage;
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
        for number in 1..=6 {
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
    fn deletions_lose_events() {
        let old = OldFolder::new(named_kind(), 1);
        let group_id = old.add_deleted(true);
        let mut before = node_rows(&old.from);
        before.retain(|(space, _), _| space == GROUP_DELETE_KEYSPACE);
        let mut new = old.step(GROUP_DELETE_KEYSPACE);
        assert_eq!(new.unreadable, Vec::<String>::new());
        let key = &group_id.to_bytes()[..];
        let row = (GROUP_DELETE_KEYSPACE.to_string(), key.to_vec());
        let record = GroupDeleteRecord::from_bytes(&new.rows.remove(&row).unwrap()).unwrap();
        assert_eq!(record.phase, GroupDeletePhase::Deleted);
        assert_eq!((record.plan.group_id, record.event), (group_id, None));
        // The mark of an attempt that was cancelled stays as it was.
        before.remove(&row);
        assert_eq!((new.rows, before.len()), (before.clone(), 1));

        // An open attempt ends together with its fence.
        let old = OldFolder::new(named_kind(), 1);
        old.add_deleted(false);
        let new = old.step(GROUP_DELETE_KEYSPACE);
        assert_eq!((new.unreadable, new.rows), (Vec::new(), before));
        assert!(
            new.notes[0].contains(&group_id.to_string()),
            "{:?}",
            new.notes
        );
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

    /// A node that joins later builds its config from the state alone, so the cut-off has to hold
    /// there as well.
    #[test]
    fn state_moves_too() {
        for number in 1..=6 {
            let old = OldFolder::new(named_kind(), number);
            let before = node_rows(&old.from);
            let config = |row: &[u8]| -> RealmConfigDocument { decode(row).unwrap() };
            let new = old.step(DOCUMENT_STATE_KEYSPACE);
            assert_eq!(new.unreadable, Vec::<String>::new());
            let mut revoked = 0;
            for (row, value) in &new.rows {
                let old: AdminDocumentState = decode(&before[row]).unwrap();
                let AdminDocumentTarget::RealmConfig { .. } = &old.target else {
                    assert_eq!(value, &before[row]);
                    continue;
                };
                let new: AdminDocumentState = decode(value).unwrap();
                let now = old.revocation_floor;
                let ends = old.revocation_index(now).materialized().into_iter();
                let ends = ends.map(|(hash, end)| (hash, end + LASTING_GRANT_SECS));
                let moved = new.revocation_index(now).materialized();
                assert_eq!(moved, ends.collect());
                // Who revoked what stays, and the next look for ended entries is a week later.
                for hash in moved.keys() {
                    assert_eq!(new.revocation_origin(hash), old.revocation_origin(hash));
                }
                let next = old.revocation_next_expiry;
                let next = next.map(|end| end + LASTING_GRANT_SECS);
                assert_eq!(new.revocation_next_expiry, next);
                assert_eq!(new.clock, old.clock);
                revoked = moved.len();
            }
            // The state and the config of a migrated node name the same ends.
            let (_, value) = first_row(&old, REALM_CONFIG_KEYSPACE);
            assert_eq!(revoked, config(&value).revoked_tokens.len());
            assert_ne!(revoked, 0);
        }
    }

    /// The S3 keys of the second realm are real and live for a year. The node deletes those from
    /// before a cut-off, also with a config that is built from the state alone.
    #[tokio::test]
    async fn revoked_keys_end() {
        let mut saved = 0;
        for number in 4..=6 {
            let old = OldFolder::new(named_kind(), number);
            let (row, value) = first_row(&old, REALM_CONFIG_KEYSPACE);
            let config: RealmConfigDocument = decode(&value).unwrap();
            let states = old.step(DOCUMENT_STATE_KEYSPACE).rows.into_values();
            let mut states = states.map(|state| decode::<AdminDocumentState>(&state).unwrap());
            let state = states
                .find(|state| matches!(state.target, AdminDocumentTarget::RealmConfig { .. }))
                .unwrap();
            let now = state.revocation_floor;
            let index = state.revocation_index(now);
            let joined =
                materialized_realm_config(config.realm_id, &state, now, now * 1000, Some(&index));
            let joined = postcard::to_allocvec(&joined.unwrap()).unwrap();
            let renewed = old.step(REALM_CONFIG_KEYSPACE).rows;
            let renewed = &renewed[&(REALM_CONFIG_KEYSPACE.to_string(), row.clone())];

            let node = *old.open().node.as_bytes();
            let accesses = node_rows(&old.from).into_iter();
            let accesses = accesses.filter(|((space, _), _)| space == USER_ACCESS_KEYSPACE);
            let is_ended = |access: &UserAccess| {
                let hash = user_cutoff_hash(&access.user_identity);
                let entries = config.revoked_tokens.iter();
                let mut entries = entries.filter(|entry| entry.token_hash == hash);
                let made = Ulid::from_string(&access.access_key)
                    .unwrap()
                    .timestamp_ms()
                    / 1000;
                access.issued_by == node
                    && entries.any(|entry| made < entry.expires_at - MAX_TOKEN_LIFETIME)
            };
            let ended = accesses
                .map(|(_, value)| decode::<UserAccess>(&value).unwrap())
                .filter(is_ended)
                .count();
            assert_eq!(end_keys(number, &row, renewed, now).await, ended);
            assert_eq!(end_keys(number, &row, &joined, now).await, ended);
            saved += ended - end_keys(number, &row, &value, now).await;
        }
        assert!(saved > 0, "without the step no key would work again");
    }

    /// How many S3 keys the node `number` deletes at `now` with the realm config `value`.
    async fn end_keys(number: u8, row: &[u8], value: &[u8], now: u64) -> usize {
        let old = OldFolder::new(named_kind(), number);
        insert(&open_database(&old.from), REALM_CONFIG_KEYSPACE, row, value);
        let node_id = old.open().node;
        let storage = FjallStorage::open_database(
            named_kind(),
            old.from.to_str().unwrap(),
            FjallPersistPolicy::default(),
            CACHE_BYTES,
            SLOW_CALL,
        );
        let sweep = CutoffSweepOperation::new(CutoffSweepConfig {
            realm_id: config_realm(value),
            node_id,
            now,
        });
        let context = DriverContext::storage_only(storage.unwrap());
        drive(sweep, &context).await.unwrap()
    }

    fn config_realm(config: &[u8]) -> aruna_core::structs::identity::realm::RealmId {
        decode::<RealmConfigDocument>(config).unwrap().realm_id
    }
}
