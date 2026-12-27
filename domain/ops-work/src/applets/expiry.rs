//! Applies the days of an applet's guest policy: keeps the note since when they are shown and
//! deletes the files of guests with their receipts once those days are over.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::applet::expiry::{GuestNote, note_key};
use aruna_core::applet::record::{
    Applet, Lifecycle, SubmissionReceipt, applet_key, submission_prefix,
};
use aruna_core::automation::keys::{active_prefix, firing_key};
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, AUTOMATION_RUNS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{PrefixPages, decode, decoded, encoded_row, read_row, values};
use aruna_core::structs::execution::workflow_run::WorkflowRunRecord;
use aruna_core::structs::identity::admin_audit::{AdminAuditAction, AdminAuditRecord};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BlobVersion, BucketInfo, VersionKey};
use aruna_core::structs::storage::release::MembershipQuery;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use aruna_ops_data::transfer::unpinned::{
    PurgeOutcome, PurgeVersionsError, PurgeVersionsInput, PurgeVersionsOperation,
};
use ulid::Ulid;

use super::AppletError;
use super::identity::identity_ids;

/// Rows one page reads.
const PAGE: usize = 256;
/// A pass reads no further page once it deleted this many files.
const PASS_FILES: usize = 1000;

/// Keeps the note of one hosted applet and deletes what is due, as a person's permanent delete
/// does; answers the number of files. What a guard keeps is silently tried again by later passes.
#[derive(Debug, PartialEq)]
pub struct ExpireGuestsOperation {
    applet: Applet,
    account: UserId,
    now_ms: u64,
    ids: IdMint,
    note: GuestNote,
    /// The record and note rows each delete must still find, so a raised number stops the pass.
    fences: Vec<(KeySpace, Key, Option<Value>)>,
    receipts: PrefixPages,
    due: Vec<(Key, SubmissionReceipt)>,
    /// The due receipts of the bucket at hand.
    batch: Vec<(Key, SubmissionReceipt)>,
    runs: PrefixPages,
    active: PrefixPages,
    /// The rows of the unfinished workflow and automation runs as text.
    working: Vec<String>,
    last_page: bool,
    deleted: usize,
    step: Step,
}

#[derive(Debug, PartialEq)]
enum Step {
    Record,
    /// The stored note takes in the days shown now, after which the pass ends.
    Noted,
    Receipts,
    Runs,
    /// Collects the rows of the automation runs that go on.
    Active(Vec<(KeySpace, Key)>),
    Firings,
    Bucket(String),
    Versions(String, BucketInfo, Vec<MembershipQuery>),
    Purge,
    Receipted,
    /// The write of the audit row, after which the pass ends.
    Written,
}

type Turn = Result<Next<usize>, AppletError>;
type PurgeOutcomes = Vec<(MembershipQuery, PurgeOutcome)>;

impl Operation for ExpireGuestsOperation {
    type Output = usize;
    type Error = AppletError;

    /// A receipt goes only after its file, and neither of them ever comes back.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> Turn {
        let id = self.applet.applet_id;
        let rows = [applet_key(id), note_key(id)].map(|key| (APPLETS_KEYSPACE, key));
        Ok(Next::Call(IoCall::Read(rows.into())))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.step, Step::Written) {
            Step::Record => self.record_read(values(result)?),
            Step::Noted => {
                result.child::<(), AppletError>()??;
                Ok(Next::Done(0))
            }
            Step::Receipts => self.receipts_read(result),
            Step::Runs => self.runs_read(result),
            Step::Active(reads) => self.active_read(reads, result),
            Step::Firings => {
                self.working
                    .extend(result.values()?.iter().flatten().map(text));
                self.skip_running()
            }
            Step::Bucket(bucket) => self.bucket_read(bucket, result.child()?),
            Step::Versions(bucket, info, files) => {
                self.purge((bucket, info), files, result.values()?)
            }
            Step::Purge => self.purged(result.child()?),
            Step::Receipted => {
                result.done()?;
                self.next_bucket()
            }
            Step::Written => {
                result.done()?;
                Ok(Next::Done(self.deleted))
            }
        }
    }
}

impl ExpireGuestsOperation {
    pub fn new(applet: &Applet, realm_id: RealmId, now_ms: u64) -> Self {
        let prefix = submission_prefix(applet.applet_id);
        Self {
            applet: applet.clone(),
            account: identity_ids(applet, realm_id).0,
            now_ms,
            ids: IdMint::new(0),
            note: GuestNote::default(),
            fences: Vec::new(),
            receipts: PrefixPages::new(APPLETS_KEYSPACE, prefix, PAGE),
            due: Vec::new(),
            batch: Vec::new(),
            runs: PrefixPages::new(WORKFLOW_RUN_KEYSPACE, Vec::new(), PAGE),
            active: PrefixPages::new(AUTOMATION_RUNS_KEYSPACE, active_prefix().to_vec(), PAGE),
            working: Vec::new(),
            last_page: false,
            deleted: 0,
            step: Step::Record,
        }
    }

    /// Without guests, and with 0 days, the last number goes on. A pass that changes the note
    /// deletes nothing.
    fn record_read(&mut self, [record, note]: [Option<Value>; 2]) -> Turn {
        let id = self.applet.applet_id;
        let Some((shown, changed)) = shown_note([&record, &note], self.now_ms)? else {
            return Ok(Next::Done(0));
        };
        if changed {
            let write = NoteDaysOperation {
                applet_id: id,
                now_ms: self.now_ms,
                writing: false,
            };
            self.step = Step::Noted;
            return Ok(Next::Call(IoCall::retry(write, &id.to_bytes())));
        }
        self.note = shown;
        self.fences = vec![
            (APPLETS_KEYSPACE, applet_key(id), record),
            (APPLETS_KEYSPACE, note_key(id), note),
        ];
        self.last_page = !self.is_due(0);
        self.next_bucket()
    }

    fn is_due(&self, at_ms: u64) -> bool {
        (self.note.due_at(at_ms)).is_some_and(|due_ms| due_ms <= self.now_ms)
    }

    /// Takes the due receipts of the next bucket, else reads the next page, else ends.
    fn next_bucket(&mut self) -> Turn {
        if let Some((_, receipt)) = self.due.first() {
            let bucket = receipt.bucket.clone();
            (self.batch, self.due) = (std::mem::take(&mut self.due).into_iter())
                .partition(|(_, receipt)| receipt.bucket == bucket);
            self.step = Step::Bucket(bucket.clone());
            return Ok(Next::Call(IoCall::child(GetBucketOperation::new(bucket))));
        }
        if self.last_page || self.deleted >= PASS_FILES {
            return self.audit();
        }
        self.step = Step::Receipts;
        Ok(Next::Call(self.receipts.call()))
    }

    /// Receipts lie in the order of their versions, so a page with one that is not due is the
    /// last one.
    fn receipts_read(&mut self, result: IoResult) -> Turn {
        let rows = self.receipts.take(result)?;
        self.last_page = self.receipts.done();
        for (key, value) in rows {
            let receipt = SubmissionReceipt::from_bytes(&value)?;
            match self.is_due(receipt.created_at_ms) {
                true if receipt.guest => self.due.push((key, receipt)),
                due => self.last_page |= !due,
            }
        }
        match self.due.is_empty() || self.runs.done() {
            true => self.skip_running(),
            false => {
                self.step = Step::Runs;
                Ok(Next::Call(self.runs.call()))
            }
        }
    }

    fn runs_read(&mut self, result: IoResult) -> Turn {
        for (_, value) in self.runs.take(result)? {
            if WorkflowRunRecord::from_bytes(&value)?.state.is_active() {
                self.working.push(text(&value));
            }
        }
        if self.runs.done() {
            self.step = Step::Active(Vec::new());
            return Ok(Next::Call(self.active.call()));
        }
        self.step = Step::Runs;
        Ok(Next::Call(self.runs.call()))
    }

    /// An automation run that waits between two stages has no workflow run, but needs its files.
    fn active_read(&mut self, mut reads: Vec<(KeySpace, Key)>, result: IoResult) -> Turn {
        let id = |bytes: &[u8]| Some(Ulid::from_bytes(bytes.try_into().ok()?));
        let rows = self.active.take(result)?;
        reads.extend(rows.iter().filter_map(|(key, automation)| {
            let key = firing_key(id(automation)?, id(key.get(1..)?)?);
            Some((AUTOMATION_RUNS_KEYSPACE, key))
        }));
        if !self.active.done() {
            self.step = Step::Active(reads);
            return Ok(Next::Call(self.active.call()));
        }
        self.step = Step::Firings;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// A run names its files in its inputs, values, output or pins, so a row that holds the
    /// folder name of a guest anywhere keeps all files of that guest.
    fn skip_running(&mut self) -> Turn {
        let working = &self.working;
        (self.due)
            .retain(|(_, receipt)| !working.iter().any(|run| run.contains(&receipt.pseudonym)));
        self.next_bucket()
    }

    fn bucket_read(&mut self, bucket: String, info: Result<BucketInfo, GetBucketError>) -> Turn {
        let info = match info {
            Ok(info) if info.group_id == self.applet.group_id && info.distribution.is_none() => {
                info
            }
            // The files went with their bucket.
            Err(GetBucketError::NotFound) => return self.drop_receipts(&[]),
            // A distributed bucket refuses each delete of a single version.
            _ => return self.next_bucket(),
        };
        let files: Vec<_> = (self.batch.iter())
            .map(|(_, receipt)| handed_in(receipt))
            .collect();
        let mut reads = Vec::with_capacity(files.len());
        for file in &files {
            let key = VersionKey::new(&bucket, &file.key, file.version_id).to_bytes()?;
            reads.push((BLOB_VERSIONS_KEYSPACE, key.into()));
        }
        self.step = Step::Versions(bucket, info, files);
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Only versions that the applet's own account wrote come from a guest; the others stay.
    fn purge(
        &mut self,
        (bucket, info): (String, BucketInfo),
        files: Vec<MembershipQuery>,
        rows: Vec<Option<Value>>,
    ) -> Turn {
        let mut candidates = Vec::new();
        for (file, row) in files.into_iter().zip(rows) {
            let version = row.as_deref().map(BlobVersion::from_bytes).transpose()?;
            if version.is_some_and(|version| version.created_by == self.account) {
                candidates.push(file);
            }
        }
        let realm_id = self.account.realm_id;
        self.step = Step::Purge;
        Ok(Next::Call(IoCall::child(PurgeVersionsOperation::new(
            PurgeVersionsInput {
                realm_id,
                node_id: self.applet.host_node,
                bucket,
                info,
                // The nil user only names the deleter; it is never authorized for anything.
                auth: AuthContext::new(UserId::nil(realm_id), realm_id),
                candidates,
                fences: self.fences.clone(),
                table: None,
            },
        ))))
    }

    fn purged(&mut self, outcomes: Result<PurgeOutcomes, PurgeVersionsError>) -> Turn {
        let Ok(outcomes) = outcomes else {
            return self.next_bucket();
        };
        let (gone, kept): (Vec<_>, Vec<_>) =
            (outcomes.into_iter()).partition(|(_, outcome)| *outcome == PurgeOutcome::Purged);
        self.deleted += gone.len();
        let kept: Vec<_> = kept.into_iter().map(|(file, _)| file).collect();
        self.drop_receipts(&kept)
    }

    /// Drops each receipt of the batch whose file is not among `kept`.
    fn drop_receipts(&mut self, kept: &[MembershipQuery]) -> Turn {
        let gone = (self.batch.drain(..))
            .filter(|(_, receipt)| !kept.contains(&handed_in(receipt)))
            .map(|(key, _)| (APPLETS_KEYSPACE, key));
        self.step = Step::Receipted;
        Ok(Next::Call(IoCall::Delete(gone.collect())))
    }

    /// One row of the group's audit trail for a pass that deleted something, without file names.
    fn audit(&mut self) -> Turn {
        if self.deleted == 0 {
            return Ok(Next::Done(0));
        }
        let action = AdminAuditAction::GuestFilesDeleted {
            applet_id: self.applet.applet_id,
            files: self.deleted as u64,
        };
        let audit_id = self.ids.mint(self.now_ms);
        let mut row = AdminAuditRecord::new(audit_id, action, self.account, self.account);
        row.group_id = Some(self.applet.group_id);
        Ok(Next::Call(IoCall::Write(row.entries()?)))
    }
}

/// The note of an applet with its present days taken in, and whether that changed it; `None` for
/// one that is taken down and for a clock behind its creation, which would start it too early.
fn shown_note(
    [record, note]: [&Option<Value>; 2],
    now_ms: u64,
) -> Result<Option<(GuestNote, bool)>, AppletError> {
    let applet = record.as_deref().map(Applet::from_bytes).transpose()?;
    let applet = applet.filter(|applet| applet.lifecycle != Lifecycle::TakenDown);
    let Some(applet) = applet.filter(|applet| applet.created_at_ms <= now_ms) else {
        return Ok(None);
    };
    let mut note: GuestNote = note.as_deref().map(decode).transpose()?.unwrap_or_default();
    let days = applet.guests.map_or(0, |policy| policy.expiry_days);
    let changed = days > 0 && note.show(days, now_ms);
    Ok(Some((note, changed)))
}

/// Takes the present days into the note. It reads both rows again, so a policy that a person
/// sets meanwhile is never overwritten.
#[derive(Clone, Debug, PartialEq)]
struct NoteDaysOperation {
    applet_id: Ulid,
    now_ms: u64,
    writing: bool,
}

impl Operation for NoteDaysOperation {
    type Output = ();
    type Error = AppletError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, AppletError> {
        let id = self.applet_id;
        let rows = [applet_key(id), note_key(id)].map(|key| (APPLETS_KEYSPACE, key));
        Ok(Next::Call(IoCall::Read(rows.into())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, AppletError> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let [record, note] = values(result)?;
        let Some((note, true)) = shown_note([&record, &note], self.now_ms)? else {
            return Ok(Next::Done(()));
        };
        self.writing = true;
        let row = encoded_row(APPLETS_KEYSPACE, note_key(self.applet_id), &note)?;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// Reads the first moment at which this node may delete files of an applet's guests; `None` when
/// guests were never on, or when another node hosts the applet.
#[derive(Debug, PartialEq)]
pub struct FirstDeletionOperation(pub Ulid);

impl Operation for FirstDeletionOperation {
    type Output = Option<u64>;
    type Error = AppletError;

    fn first(&mut self) -> Result<Next<Option<u64>>, AppletError> {
        Ok(Next::Call(read_row(APPLETS_KEYSPACE, note_key(self.0))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<u64>>, AppletError> {
        let note = decoded::<GuestNote>(result)?;
        Ok(Next::Done(note.and_then(|note| note.due_at(0))))
    }
}

fn text(row: &Value) -> String {
    String::from_utf8_lossy(row).into_owned()
}

/// The version the node stored for the guest of `receipt`. What its form names besides is no
/// proof, since the guest wrote those names; each upload has a receipt of its own.
fn handed_in(receipt: &SubmissionReceipt) -> MembershipQuery {
    MembershipQuery {
        key: receipt.key.clone(),
        version_id: receipt.version_id,
    }
}

#[cfg(test)]
#[path = "expiry_tests.rs"]
mod tests;
