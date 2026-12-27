//! Checks authoritative local resource rows before confirming that a group is empty.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::time::SystemTime;

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::applet::record::{Applet, Lifecycle, record_prefix};
use aruna_core::automation::keys::group_prefix;
use aruna_core::calls::{IoCall, IoResult};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::*;
use aruna_core::metadata::MetadataEventRecord;
use aruna_core::rows::PrefixPages;
use aruna_core::secret_registers::{SecretDocument, SecretOwner, current_entry, owner_prefix};
use aruna_core::storage_entries::{
    logged_event_reads, logged_event_value, pending_projection_target, reducer_state_key,
};
use aruna_core::structs::execution::job::family::{
    JobFamilyRecord, JobRecordEnvelope, PhysicalExecutionState,
};
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::execution::job::membership::NotRun;
use aruna_core::structs::execution::job::prune::work_settled;
use aruna_core::structs::execution::workflow::{ToolRecord, WorkflowRecord};
use aruna_core::structs::identity::group_delete::GroupDeletionError;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::document::PlacementPolicyDocument;
use aruna_core::structs::storage::blob::{BucketInfo, UserAccess};
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::structs::storage::routing::GroupStorageRouting;
use aruna_core::types::{GroupId, Key, Value};
use ulid::Ulid;

use crate::secrets::owner::WriterView;

const MAX_NAMED: usize = 5;
const PAGE_ROWS: usize = 128;

// Harvest sources are left out: they are dead without their connector and its running jobs.
const TABLES: &[(&str, &str, bool)] = &[
    (METADATA_INDEX_KEYSPACE, "metadata documents", true),
    (SOURCE_INDEX_KEYSPACE, "source connectors", true),
    (CONNECTOR_INDEX_KEYSPACE, "repository connectors", true),
    (S3_BUCKET_KEYSPACE, "S3 buckets", false),
    (STORAGE_BACKEND_KEYSPACE, "storage backends", false),
    (USER_ACCESS_KEYSPACE, "active S3 access keys", false),
    (PLACEMENT_POLICY_KEYSPACE, "owned placement policies", false),
    (STORAGE_ROUTING_KEYSPACE, "default storage routing", true),
    (BACKEND_IMPORT_KEYSPACE, "backend imports", true),
    (JOB_KEYSPACE, "job records", false),
    (FAMILY_RECORD_KEYSPACE, "job families", false),
    (FAMILY_PENDING_KEYSPACE, "pending job families", false),
    (
        PENDING_PROJECTION_KEYSPACE,
        "pending metadata creation",
        false,
    ),
    (WORKFLOW_KEYSPACE, "workflows", false),
    (WORKFLOW_TOOL_KEYSPACE, "workflow tools", false),
    (AUTOMATIONS_KEYSPACE, "automations", true),
    (APPLETS_KEYSPACE, "applets", false),
    (OWNER_SECRETS_KEYSPACE, "group secrets", true),
];

/// Pages through every resource table and names what still belongs to the group.
#[derive(Debug, PartialEq)]
pub(super) struct EmptyCheck {
    group_id: GroupId,
    realm_id: RealmId,
    node: NodeId,
    now: SystemTime,
    table: usize,
    pages: PrefixPages,
    /// Set while the rows are read that decide about the rows of the last page.
    pending: bool,
    /// The events of a pending projection page while their event log rows are read.
    events: Vec<Ulid>,
    /// Every secret write of the group; the current ones are known once all are read.
    secrets: Vec<SecretDocument>,
    /// The records of the job family that the last page may have cut.
    family: Vec<JobRecordEnvelope>,
    /// Every kind of resource found so far; the check names them all.
    found: Vec<&'static str>,
    /// Names of the first blocking buckets, and whether more exist.
    buckets: Vec<String>,
    more: bool,
}

/// The pages of one table: the group's own rows, or the whole table where rows name the group.
fn table_pages(table: usize, group_id: GroupId) -> PrefixPages {
    let (space, _, scoped) = TABLES[table];
    let prefix = match (space, scoped) {
        (AUTOMATIONS_KEYSPACE, _) => group_prefix(group_id).to_vec(),
        (APPLETS_KEYSPACE, _) => record_prefix().to_vec(),
        (OWNER_SECRETS_KEYSPACE, _) => owner_prefix(&SecretOwner::Group(group_id)),
        (_, true) => group_id.to_bytes().to_vec(),
        (_, false) => Vec::new(),
    };
    PrefixPages::new(space, prefix, PAGE_ROWS)
}

impl EmptyCheck {
    /// The check of `node` in `realm_id`, which decides about the applets it hosts.
    pub fn new(group_id: GroupId, realm_id: RealmId, node: NodeId, now: SystemTime) -> Self {
        Self {
            group_id,
            realm_id,
            node,
            now,
            table: 0,
            pages: table_pages(0, group_id),
            pending: false,
            events: Vec::new(),
            secrets: Vec::new(),
            family: Vec::new(),
            found: Vec::new(),
            buckets: Vec::new(),
            more: false,
        }
    }

    /// The call for the next page of the current table.
    pub fn call(&self) -> IoCall {
        self.pages.call()
    }

    /// Takes the answer to the last call: the next call, `None` when the group is empty, or the
    /// resources that block it.
    pub fn take(&mut self, result: IoResult) -> Result<Option<IoCall>, GroupDeletionError> {
        let (space, reason, scoped) = TABLES[self.table];
        let stop = if self.pending {
            self.pending = false;
            match space {
                OWNER_SECRETS_KEYSPACE => self.secrets_owned(result, reason)?,
                _ => self.pending_owned(result, reason)?,
            }
        } else {
            let rows = (self.pages.take(result))
                .map_err(|_| GroupDeletionError::Unavailable("invalid resource scan".into()))?;
            if space == PENDING_PROJECTION_KEYSPACE && !rows.is_empty() {
                self.pending = true;
                let mut reads = Vec::with_capacity(rows.len().saturating_mul(2));
                for (key, _) in rows {
                    let (document_id, event_id) =
                        pending_projection_target(&key).ok_or_else(missing_event)?;
                    reads.extend(logged_event_reads(document_id, event_id));
                    self.events.push(event_id);
                }
                return Ok(Some(IoCall::Read(reads)));
            }
            if space == OWNER_SECRETS_KEYSPACE {
                for (_, value) in rows {
                    self.secrets.push(SecretDocument::from_bytes(&value)?);
                }
                if self.pages.done() && !self.secrets.is_empty() {
                    self.pending = true;
                    let realm_id = self.realm_id;
                    let key = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id });
                    return Ok(Some(IoCall::Read(vec![(DOCUMENT_STATE_KEYSPACE, key)])));
                }
                false
            } else if space == FAMILY_RECORD_KEYSPACE {
                self.families_open(rows, reason)?
            } else {
                self.scan(space, reason, scoped, rows)?
            }
        };
        if stop || self.pages.done() {
            self.table += 1;
            if self.table == TABLES.len() {
                return self.outcome();
            }
            self.pages = table_pages(self.table, self.group_id);
        }
        Ok(Some(self.pages.call()))
    }

    /// Whether a pending metadata creation of the last page belongs to the group.
    fn pending_owned(
        &mut self,
        result: IoResult,
        reason: &'static str,
    ) -> Result<bool, GroupDeletionError> {
        let IoResult::Values(values) = result else {
            return Err(GroupDeletionError::Unavailable(
                "invalid pending metadata read".into(),
            ));
        };
        let mut values = values.into_iter();
        for event_id in std::mem::take(&mut self.events) {
            let value = logged_event_value(event_id, &mut values).ok_or_else(missing_event)?;
            let record: MetadataEventRecord = postcard::from_bytes(&value)
                .map_err(|error| GroupDeletionError::Unavailable(error.to_string()))?;
            if record.record.group_id == self.group_id {
                self.found.push(reason);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether a secret of the group still stands; the writes of deleted ones stay stored.
    fn secrets_owned(
        &mut self,
        result: IoResult,
        reason: &'static str,
    ) -> Result<bool, GroupDeletionError> {
        let unavailable = |error: String| GroupDeletionError::Unavailable(error);
        let state = result
            .value()
            .map_err(|error| unavailable(error.to_string()))?;
        let view =
            WriterView::read(state.as_deref()).map_err(|error| unavailable(error.to_string()))?;
        let mut names = self.secrets.chunk_by(|one, next| one.name == next.name);
        let owned = names.any(|writes| current_entry(writes, |write| view.counts(write)).is_some());
        if owned {
            self.found.push(reason);
        }
        Ok(owned)
    }

    /// Whether a job family of the group is not finished; the rows of one family stand together.
    fn families_open(
        &mut self,
        rows: Vec<(Key, Value)>,
        reason: &'static str,
    ) -> Result<bool, GroupDeletionError> {
        let mut open = false;
        for (_, value) in rows {
            let record: JobRecordEnvelope =
                aruna_core::structs::execution::job::record_rows::from_bytes(&value)?;
            let ended =
                (self.family.first()).is_some_and(|first| first.family() != record.family());
            if ended {
                open |= self.family_open();
            }
            self.family.push(record);
        }
        if self.pages.done() {
            open |= self.family_open();
        }
        if open {
            self.found.push(reason);
        }
        Ok(open)
    }

    /// Whether the collected family belongs to the group and has no outcome or still has work.
    /// A finished one only waits for its retention purge, as a finished job does.
    fn family_open(&mut self) -> bool {
        let records = std::mem::take(&mut self.family);
        let owned = records.iter().any(|envelope| {
            matches!(&envelope.record, JobFamilyRecord::Spec(spec) if spec.group_id == self.group_id)
        });
        let decided = records.iter().any(|envelope| match &envelope.record {
            JobFamilyRecord::Update(update) => matches!(
                update.state,
                PhysicalExecutionState::Succeeded | PhysicalExecutionState::Failed
            ),
            JobFamilyRecord::Cancel(_) => true,
            _ => false,
        });
        owned && !(decided && work_settled(&records, &BTreeSet::new(), &NotRun::default()))
    }

    /// Records the group's resources in one page; true once the table needs no further page.
    fn scan(
        &mut self,
        space: &str,
        reason: &'static str,
        scoped: bool,
        rows: Vec<(Key, Value)>,
    ) -> Result<bool, GroupDeletionError> {
        for (key, value) in rows {
            let owned = match space {
                // A finished job only waits for its retention purge, so it does not block.
                JOB_KEYSPACE => {
                    let record = JobRecord::from_bytes(&value)?;
                    record.payload.owner_group() == Some(self.group_id) && !record.is_settled()
                }
                FAMILY_PENDING_KEYSPACE => {
                    let pending: aruna_core::structs::execution::job::record_rows::PendingRecord =
                        aruna_core::structs::execution::job::record_rows::from_bytes(&value)?;
                    matches!(pending.envelope.record, JobFamilyRecord::Spec(spec) if spec.group_id == self.group_id)
                }
                S3_BUCKET_KEYSPACE => BucketInfo::from_bytes(&value)?.group_id == self.group_id,
                // A disabled `retain` backend keeps its bytes in tenant storage; the commit drops it.
                STORAGE_BACKEND_KEYSPACE => {
                    let record = GroupStorage::from_bytes(&value)?;
                    record.group_id == self.group_id
                        && !(record.disabled && record.cleanup == CleanupStrategy::Retain)
                }
                USER_ACCESS_KEYSPACE => {
                    let record = UserAccess::from_bytes(&value)?;
                    record.group_id == self.group_id
                        && record.revoked_at.is_none()
                        && record.expiry > self.now
                }
                PLACEMENT_POLICY_KEYSPACE => {
                    PlacementPolicyDocument::from_bytes(&value)?
                        .policy
                        .owner_group_id
                        == Some(self.group_id)
                }
                STORAGE_ROUTING_KEYSPACE => GroupStorageRouting::from_bytes(&value)?
                    .default_target
                    .is_some(),
                WORKFLOW_KEYSPACE => WorkflowRecord::from_bytes(&value)?.group_id == self.group_id,
                WORKFLOW_TOOL_KEYSPACE => ToolRecord::from_bytes(&value)?.group_id == self.group_id,
                // Only its host node changes an applet, and a taken down one never serves again.
                APPLETS_KEYSPACE => {
                    let applet = Applet::from_bytes(&value)?;
                    applet.group_id == self.group_id
                        && applet.host_node == self.node
                        && applet.lifecycle != Lifecycle::TakenDown
                }
                _ => scoped,
            };
            if owned && space == S3_BUCKET_KEYSPACE {
                if self.buckets.is_empty() {
                    self.found.push(reason);
                }
                if self.buckets.len() == MAX_NAMED {
                    self.more = true;
                    return Ok(true);
                }
                self.buckets
                    .push(String::from_utf8_lossy(&key).into_owned());
            } else if owned {
                self.found.push(reason);
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn outcome(&self) -> Result<Option<IoCall>, GroupDeletionError> {
        if self.found.is_empty() {
            return Ok(None);
        }
        Err(GroupDeletionError::NotEmpty {
            kinds: self.found.iter().map(|kind| kind.to_string()).collect(),
            buckets: self.buckets.clone(),
            more: self.more,
            hidden: 0,
        })
    }
}

fn missing_event() -> GroupDeletionError {
    GroupDeletionError::Unavailable("pending metadata event is missing".into())
}

/// Joins the kinds and puts the visible bucket names and the hidden count after `S3 buckets`.
pub(super) fn render(kinds: &[String], names: &[String], hidden: u64, more: bool) -> String {
    let kinds = match kinds.split_last() {
        None => String::new(),
        Some((last, [])) => last.clone(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
    };
    let mut shown = names.to_vec();
    if hidden > 0 {
        shown.push(format!("{hidden} you cannot read"));
    }
    if shown.is_empty() {
        return kinds;
    }
    let more = if more { ", and more" } else { "" };
    kinds.replacen(
        "S3 buckets",
        &format!("S3 buckets ({}{more})", shown.join(", ")),
        1,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::node;

    fn realm() -> RealmId {
        RealmId::from_bytes([1; 32])
    }

    #[test]
    fn names_every_kind() {
        let group_id = ulid::Ulid::from_bytes([1u8; 16]);
        let mut check = EmptyCheck::new(group_id, realm(), node(1), SystemTime::UNIX_EPOCH);
        let mut result = Ok(None);
        for table in 0..TABLES.len() {
            // The first two tables are scoped by group, so any row there is owned.
            let values = match table < 2 {
                true => vec![(Key::from(vec![1]), vec![0].into())],
                false => Vec::new(),
            };
            result = check.take(IoResult::Page {
                rows: values,
                next: None,
            });
        }
        let Err(GroupDeletionError::NotEmpty { kinds, .. }) = result else {
            panic!("expected a non-empty group, got {result:?}");
        };
        assert_eq!(kinds, ["metadata documents", "source connectors"]);
    }

    #[test]
    fn sources_never_block() {
        let group_id = ulid::Ulid::from_bytes([1u8; 16]);
        let mut check = EmptyCheck::new(group_id, realm(), node(1), SystemTime::UNIX_EPOCH);
        let mut call = Some(check.call());
        while let Some(IoCall::Page { space, .. }) = call {
            let left = (space == HARVEST_SOURCE_KEYSPACE)
                .then(|| (Key::from(group_id.to_bytes().to_vec()), vec![0].into()));
            call = check
                .take(IoResult::Page {
                    rows: left.into_iter().collect(),
                    next: None,
                })
                .unwrap();
        }
        assert_eq!(call, None);
    }

    fn bucket(group_id: GroupId) -> aruna_core::types::Value {
        BucketInfo {
            group_id,
            created_at: SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: aruna_core::structs::storage::format::Compression::Off,
            distribution: None,
        }
        .to_bytes()
        .unwrap()
        .into()
    }

    fn page(rows: &[(&str, GroupId)], next: Option<&str>) -> IoResult {
        IoResult::Page {
            rows: rows
                .iter()
                .map(|(name, group)| (Key::from(name.as_bytes().to_vec()), bucket(*group)))
                .collect(),
            next: next.map(|next| Key::from(next.as_bytes().to_vec())),
        }
    }

    fn run(
        first: &[(&str, GroupId)],
        second: &[(&str, GroupId)],
        paged: bool,
    ) -> (Vec<String>, bool) {
        let group_id = ulid::Ulid::from_bytes([1u8; 16]);
        let mut check = EmptyCheck::new(group_id, realm(), node(1), SystemTime::UNIX_EPOCH);
        let empty = || page(&[], None);
        let mut events = vec![empty(), empty(), empty()];
        events.push(page(first, paged.then_some("p1")));
        if paged {
            events.push(page(second, None));
        }
        events.extend((4..TABLES.len()).map(|_| empty()));
        let mut result = Ok(None);
        for event in events {
            result = check.take(event);
        }
        let Err(GroupDeletionError::NotEmpty { buckets, more, .. }) = result else {
            panic!("expected a non-empty group, got {result:?}");
        };
        (buckets, more)
    }

    #[test]
    fn names_buckets() {
        let mine = ulid::Ulid::from_bytes([1u8; 16]);
        let other = ulid::Ulid::from_bytes([2u8; 16]);
        let first = [("a)x", mine), ("x", other), ("b", mine), ("c", mine)];
        let second = [
            ("d", mine),
            ("y", other),
            ("e", mine),
            ("f", mine),
            ("g", mine),
        ];
        let names = ["a)x", "b", "c", "d", "e"].map(String::from);
        assert_eq!(run(&first, &second, true), (names.to_vec(), true));
        assert_eq!(run(&first, &[], false), (names[..3].to_vec(), false));
    }

    #[test]
    fn renders_names() {
        let names = ["a)x".to_string(), "b".to_string()];
        let kinds = ["metadata documents", "job records", "S3 buckets"].map(String::from);
        assert_eq!(
            render(&kinds, &names, 0, true),
            "metadata documents, job records and S3 buckets (a)x, b, and more)"
        );
        assert_eq!(render(&kinds[2..], &[], 0, true), "S3 buckets");
        assert_eq!(
            render(&kinds[2..], &names[..1], 2, false),
            "S3 buckets (a)x, 2 you cannot read)"
        );
    }
}
