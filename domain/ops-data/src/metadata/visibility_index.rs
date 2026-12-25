//! Keeps a timestamp-ordered index of the records an anonymous caller may read.
//! A background pass publishes a generation that readers re-check instead of scanning.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, IterStart, StorageEffect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{VISIBILITY_INDEX_KEYSPACE, VISIBILITY_STATE_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{GroupId, Key, PageRows, Value};
use byteview::ByteView;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::metadata::record_reads::DocumentRecordOperation;
use crate::metadata::updated_page::{UpdatedPageError, UpdatedPageOperation, UpdatedRecordsPage};
use aruna_core::errors::StorageReadError;
use aruna_core::request_policy::{PolicyRequestExtras, policy_request_with};
use aruna_core::storage_read::parse_storage_scan;
use aruna_ops_identity::auth::enforcement::{
    PolicyBulkOperation, PolicyEvaluator, PolicyLoadOperation,
};
use aruna_ops_identity::auth::error::PolicyEnforcementError;

/// Registry rows evaluated per rebuild batch, and index rows per scan batch.
const BUILD_BATCH: usize = 256;
const SCAN_BATCH: usize = 256;
/// Index rows a single reader request may inspect before it must stop and hand
/// the caller a cursor. Bounds request work independently of registry size.
pub const CANDIDATE_BUDGET: usize = 512;
/// Continuations `earliest_visible` may follow through denied candidates.
const EARLIEST_PAGES: usize = 64;
const PRUNE_BATCH: usize = 256;
/// Registry batches one maintenance pass may walk before it yields, so shutdown
/// is observed within a fixed amount of work.
const PASS_BATCHES: usize = 4;
/// Passes `rebuild_index` may drive before giving up on reaching a quiet state.
const DRIVE_PASSES: usize = 100_000;
/// Pause after a pass that found nothing to do, or failed.
pub const REBUILD_INTERVAL: Duration = Duration::from_secs(60);
/// Pacing between the passes of a cycle that still has work to do.
pub const WORK_INTERVAL: Duration = Duration::from_secs(1);

type Evaluators = std::collections::HashMap<(RealmId, GroupId), PolicyEvaluator>;

type PageTurn = Result<Next<VisiblePage>, VisibilityError>;

type PassTurn = Result<Next<PassOutcome>, VisibilityError>;

#[derive(Debug, PartialEq)]
pub enum VisibilityError {
    /// No complete generation exists, or the policy evaluation behind a page
    /// failed. Anonymous enumeration must fail rather than widen its scan.
    Unavailable,
    Storage(StorageReadError),
}

impl From<StorageReadError> for VisibilityError {
    fn from(error: StorageReadError) -> Self {
        Self::Storage(error)
    }
}

impl From<UpdatedPageError> for VisibilityError {
    fn from(error: UpdatedPageError) -> Self {
        Self::Storage(match error {
            UpdatedPageError::Storage(error) => StorageReadError::Storage(error),
            UpdatedPageError::Conversion(error) => StorageReadError::Conversion(error),
            error => StorageReadError::Storage(StorageError::ReadError(error.to_string())),
        })
    }
}

impl From<IoError> for VisibilityError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

/// What one bounded maintenance pass accomplished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassOutcome {
    /// Work remains; run the next pass without waiting out the idle interval.
    Continue,
    /// The published generation matches the registry and nothing is left to prune.
    Idle,
}

/// One page of anonymously visible records with the index cursor of each, so a
/// caller stopping early can resume at exactly the record it emitted last.
#[derive(Debug, PartialEq)]
pub struct VisiblePage {
    pub entries: Vec<(Key, MetadataRegistryRecord)>,
    /// Index cursor to resume after. It names the last key the scan inspected,
    /// which may be a candidate the policy re-check discarded, so a page emptied
    /// by authorization still continues instead of ending the enumeration.
    pub next_after: Option<Key>,
    /// Index rows remain inside the window beyond `next_after`. False only when
    /// the window is genuinely exhausted.
    pub more: bool,
    /// The scan stopped on the candidate budget rather than on `limit` or the end
    /// of the window.
    pub budget_hit: bool,
}

/// Whether an anonymous caller may read one record right now, for the read-by-id path that
/// does not go through the index.
#[derive(Debug, PartialEq)]
pub struct AnonReadableOperation {
    record: MetadataRegistryRecord,
}

impl Operation for AnonReadableOperation {
    type Output = bool;
    type Error = VisibilityError;

    fn first(&mut self) -> Result<Next<bool>, VisibilityError> {
        if !self.record.public {
            return Ok(Next::Done(false));
        }
        Ok(Next::Call(evaluators_call(std::slice::from_ref(
            &self.record,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, VisibilityError> {
        let evaluators = evaluators(result)?;
        Ok(Next::Done(record_visible(&self.record, &evaluators)))
    }
}

impl AnonReadableOperation {
    pub fn new(record: MetadataRegistryRecord) -> Self {
        Self { record }
    }
}

/// Effective OAI datestamp for a currently published record. A missing row means the
/// visibility generation has not yet caught up, so GetRecord must fail closed rather than
/// expose an old datestamp that an incremental harvest cannot find.
#[derive(Debug, PartialEq)]
pub struct EffectiveDatestampOperation {
    record: MetadataRegistryRecord,
    state_read: bool,
}

impl Operation for EffectiveDatestampOperation {
    type Output = u64;
    type Error = VisibilityError;

    fn first(&mut self) -> Result<Next<u64>, VisibilityError> {
        Ok(Next::Call(state_read()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<u64>, VisibilityError> {
        if !self.state_read {
            let state = read_state(result)?.filter(|state| state.ready);
            let state = state.ok_or(VisibilityError::Unavailable)?;
            self.state_read = true;
            let record = &self.record;
            let row = index_row(state.generation, record.updated_at_ms, record.document_id);
            return Ok(Next::Call(IoCall::Read(vec![row])));
        }
        let effective = datestamp_value(result.value()?)?.ok_or(VisibilityError::Unavailable)?;
        if effective < self.record.updated_at_ms {
            return Err(VisibilityError::Unavailable);
        }
        Ok(Next::Done(effective))
    }
}

impl EffectiveDatestampOperation {
    pub fn new(record: MetadataRegistryRecord) -> Self {
        Self {
            record,
            state_read: false,
        }
    }
}

/// Pages anonymously visible records in `[from_ms, until_ms]` after `after`. Fails closed: no
/// published generation or an unevaluable per-record check yields `Unavailable` rather than a
/// wider scan.
#[derive(Debug, PartialEq)]
pub struct VisiblePageOperation {
    window: (u64, u64),
    after: Option<Key>,
    limit: usize,
    generation: u64,
    start: Option<IterStart>,
    batch: std::collections::VecDeque<(Key, Value)>,
    next: Option<Key>,
    entries: Vec<(Key, MetadataRegistryRecord)>,
    pending: Vec<(Key, MetadataRegistryRecord)>,
    cursor: Option<Key>,
    scanned: usize,
    budget_hit: bool,
    more: bool,
    /// The scan ended; the page waits only for its last re-check.
    ended: bool,
    stage: PageStage,
}

#[derive(Debug, PartialEq)]
enum PageStage {
    State,
    Scan,
    Record(Key, u64),
    Admit,
}

impl Operation for VisiblePageOperation {
    type Output = VisiblePage;
    type Error = VisibilityError;

    /// A rebuild that replaces the index meanwhile would look like the end of the list.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }

    fn first(&mut self) -> PageTurn {
        Ok(Next::Call(state_read()))
    }

    fn next(&mut self, result: IoResult) -> PageTurn {
        match std::mem::replace(&mut self.stage, PageStage::Scan) {
            PageStage::State => {
                let state = read_state(result)?.ok_or(VisibilityError::Unavailable)?;
                if !state.ready {
                    return Err(VisibilityError::Unavailable);
                }
                self.generation = state.generation;
                let from_ms = self.window.0;
                let scan_from_ms = if from_ms <= state.max_uplift_ms {
                    0
                } else {
                    from_ms
                };
                let rebased =
                    (self.after.as_ref()).and_then(|key| rebase_cursor(key, state.generation));
                self.start = Some(match rebased {
                    Some(cursor) => IterStart::After(cursor),
                    None => IterStart::At(index_key(state.generation, scan_from_ms, Ulid::nil())),
                });
                self.scan()
            }
            PageStage::Scan => {
                let (batch, next) = scanned(result)?;
                if batch.is_empty() {
                    self.more = false;
                    return self.end();
                }
                self.batch = batch.into();
                self.next = next;
                self.rows()
            }
            PageStage::Record(key, effective_ms) => {
                let record =
                    result.child::<Option<MetadataRegistryRecord>, StorageReadError>()??;
                let (_, updated_at_ms, _) =
                    parse_index_key(key.as_ref()).map_err(StorageReadError::Conversion)?;
                if let Some(mut record) =
                    record.filter(|record| record.updated_at_ms == updated_at_ms)
                {
                    record.updated_at_ms = effective_ms;
                    self.pending.push((key, record));
                }
                if let Some(turn) = self.checked() {
                    return turn;
                }
                self.rows()
            }
            PageStage::Admit => {
                let evaluators = evaluators(result)?;
                let pending = std::mem::take(&mut self.pending);
                let visible = pending
                    .into_iter()
                    .filter(|(_, record)| record_visible(record, &evaluators));
                self.entries.extend(visible);
                self.admitted()
            }
        }
    }
}

impl VisiblePageOperation {
    pub fn new((from_ms, until_ms): (u64, u64), after: Option<Key>, limit: usize) -> Self {
        Self {
            window: (from_ms, until_ms),
            after,
            limit,
            generation: 0,
            start: None,
            batch: std::collections::VecDeque::new(),
            next: None,
            entries: Vec::new(),
            pending: Vec::new(),
            cursor: None,
            scanned: 0,
            budget_hit: false,
            more: true,
            ended: false,
            stage: PageStage::State,
        }
    }

    fn scan(&mut self) -> PageTurn {
        let start = (self.start.take()).ok_or(VisibilityError::Unavailable)?;
        self.stage = PageStage::Scan;
        Ok(Next::Call(scan_call(start, SCAN_BATCH)))
    }

    /// Ends the scan and re-checks the candidates still in hand.
    fn end(&mut self) -> PageTurn {
        self.ended = true;
        self.admit()
    }

    fn admit(&mut self) -> PageTurn {
        if self.pending.is_empty() {
            return self.admitted();
        }
        let records: Vec<_> = self
            .pending
            .iter()
            .map(|(_, record)| record.clone())
            .collect();
        self.stage = PageStage::Admit;
        Ok(Next::Call(evaluators_call(&records)))
    }

    fn admitted(&mut self) -> PageTurn {
        if self.ended || self.entries.len() >= self.limit {
            return Ok(Next::Done(self.page()));
        }
        if let Some(turn) = self.budget() {
            return turn;
        }
        self.rows()
    }

    /// Walks the batch in hand until a row needs its record or the scan ends.
    fn rows(&mut self) -> PageTurn {
        let (from_ms, until_ms) = self.window;
        while let Some((key, value)) = self.batch.pop_front() {
            let (generation, updated_at_ms, document_id) =
                parse_index_key(key.as_ref()).map_err(StorageReadError::Conversion)?;
            if generation != self.generation || updated_at_ms > until_ms {
                self.more = false;
                return self.end();
            }
            let effective_ms =
                index_datestamp(value.as_ref()).map_err(StorageReadError::Conversion)?;
            if effective_ms < updated_at_ms {
                return Err(VisibilityError::Unavailable);
            }
            self.scanned += 1;
            self.cursor = Some(key.clone());
            if effective_ms >= from_ms && effective_ms <= until_ms {
                self.stage = PageStage::Record(key, effective_ms);
                let read = DocumentRecordOperation::new(document_id);
                return Ok(Next::Call(IoCall::child(read)));
            }
            if let Some(turn) = self.checked() {
                return turn;
            }
        }
        match self.next.take() {
            Some(next) => {
                self.start = Some(IterStart::After(next));
                self.scan()
            }
            None => {
                self.more = false;
                self.end()
            }
        }
    }

    /// Re-checks as soon as the candidates in hand could fill the page, so denied leading
    /// candidates are replaced instead of ending the page; stops at the candidate budget.
    fn checked(&mut self) -> Option<PageTurn> {
        if self.entries.len() + self.pending.len() >= self.limit {
            return Some(self.admit());
        }
        self.budget()
    }

    /// Stops the scan once it inspected [`CANDIDATE_BUDGET`] index rows.
    fn budget(&mut self) -> Option<PageTurn> {
        if self.scanned < CANDIDATE_BUDGET {
            return None;
        }
        self.budget_hit = true;
        Some(self.end())
    }

    fn page(&mut self) -> VisiblePage {
        let mut entries = std::mem::take(&mut self.entries);
        let mut cursor = self.cursor.take();
        let mut more = self.more;
        // A batch that authorized past `limit` resumes at the last kept entry; the surplus is
        // served by the next request rather than dropped.
        if entries.len() > self.limit {
            entries.truncate(self.limit);
            cursor = entries.last().map(|(key, _)| key.clone());
            more = true;
        }
        VisiblePage {
            entries,
            next_after: cursor,
            more,
            budget_hit: self.budget_hit,
        }
    }
}

/// The datestamp of the oldest anonymously visible record, for `earliestDatestamp`. Follows
/// continuations so denied leading candidates do not report an empty repository, and fails
/// closed once the walk budget is spent without a record. Spent behind one, it answers a day that
/// is surely not too late.
#[derive(Debug, PartialEq, Default)]
pub struct EarliestVisibleOperation {
    pages: usize,
    earliest: Option<u64>,
}

impl Operation for EarliestVisibleOperation {
    type Output = Option<u64>;
    type Error = VisibilityError;

    fn first(&mut self) -> Result<Next<Option<u64>>, VisibilityError> {
        self.page(None)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<u64>>, VisibilityError> {
        let page = result.child::<VisiblePage, VisibilityError>()??;
        if let Some((_, record)) = page.entries.first() {
            // The index follows the last change. One that opened late shows its opening, which can
            // lie behind the date of a later row, so the rows before that date are read as well.
            self.earliest = Some(record.updated_at_ms);
        }
        match page.next_after.filter(|_| page.more) {
            Some(after) => self.page(Some(after)),
            None => Ok(Next::Done(self.earliest)),
        }
    }
}

impl EarliestVisibleOperation {
    pub fn new() -> Self {
        Self::default()
    }

    fn page(&mut self, after: Option<Key>) -> Result<Next<Option<u64>>, VisibilityError> {
        if self.pages == EARLIEST_PAGES {
            let earliest = self.earliest.ok_or(VisibilityError::Unavailable)?;
            // No row shows a date before its own place in the index.
            let place = after.as_deref().map(parse_index_key).transpose();
            let place = place.map_err(StorageReadError::Conversion)?;
            let unread = place.map_or(earliest, |(_, changed_ms, _)| changed_ms);
            return Ok(Next::Done(Some(earliest.min(unread))));
        }
        self.pages += 1;
        let until = (self.earliest).map_or(u64::MAX, |earliest| earliest.saturating_sub(1));
        let page = VisiblePageOperation::new((0, until), after, 1);
        Ok(Next::Call(IoCall::child(page)))
    }
}

/// One bounded step of index maintenance. A cycle writes a new generation only once the
/// visible set differs, so a steady-state pass rewrites nothing; a persisted cursor keeps
/// the walk bounded.
#[derive(Debug, PartialEq)]
pub struct VisibilityPassOperation {
    bounds: PassBounds,
    state: VisibilityState,
    pass: Option<PassState>,
    batches: usize,
    next_after: Option<Key>,
    now_ms: u64,
    stage: PassStage,
}

#[derive(Debug, PartialEq)]
enum PassStage {
    State,
    Page,
    /// The bulk policy load failed, so each group loads alone; a group whose policy state
    /// cannot be read is left out of the index instead of blocking every other group.
    Groups(Box<GroupLoads>),
    Evaluators(Vec<MetadataRegistryRecord>),
    Datestamps(Vec<MetadataRegistryRecord>),
    Written,
    Saved(PassOutcome),
    PruneScan,
    Pruned(Option<Key>),
}

impl Operation for VisibilityPassOperation {
    type Output = PassOutcome;
    type Error = VisibilityError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> PassTurn {
        Ok(Next::Call(state_read()))
    }

    fn next(&mut self, result: IoResult) -> PassTurn {
        match std::mem::replace(&mut self.stage, PassStage::Written) {
            PassStage::State => {
                self.state = read_state(result)?.unwrap_or_default();
                if self.state.pruning {
                    let start = match self.state.prune_after.clone() {
                        Some(cursor) => IterStart::After(Key::from(cursor)),
                        None => IterStart::At(index_key(0, 0, Ulid::nil())),
                    };
                    self.stage = PassStage::PruneScan;
                    return Ok(Next::Call(scan_call(start, self.bounds.prune)));
                }
                let state = &self.state;
                self.pass = Some(state.pass.clone().unwrap_or_else(|| PassState {
                    cursor: None,
                    digest: [0u8; 32],
                    // Nothing is published yet, so there is nothing to compare against.
                    building: (!state.ready).then_some(state.generation + 1),
                    changed_at_ms: None,
                    max_uplift_ms: 0,
                }));
                self.page()
            }
            PassStage::Page => {
                let page = result.child::<UpdatedRecordsPage, UpdatedPageError>()??;
                self.next_after = page.next_after;
                self.stage = PassStage::Evaluators(page.records.clone());
                Ok(Next::Call(evaluators_call(&page.records)))
            }
            PassStage::Evaluators(records) => {
                match result.child::<Evaluators, PolicyEnforcementError>()? {
                    Ok(evaluators) => self.evaluated(records, &evaluators),
                    Err(_) => {
                        let mut scopes: Vec<_> = (records.iter())
                            .map(|record| (record.realm_id, record.group_id))
                            .collect();
                        scopes.sort();
                        scopes.dedup();
                        let loads = GroupLoads {
                            records,
                            scopes: scopes.into(),
                            loading: (RealmId::from_bytes([0; 32]), GroupId::nil()),
                            evaluators: Evaluators::new(),
                        };
                        self.load_group(loads)
                    }
                }
            }
            PassStage::Groups(mut loads) => {
                if let Ok(evaluator) = result.child::<PolicyEvaluator, PolicyEnforcementError>()? {
                    loads.evaluators.insert(loads.loading, evaluator);
                }
                self.load_group(*loads)
            }
            PassStage::Datestamps(visible) => {
                let values = result.values()?;
                let datestamps = (values.into_iter())
                    .map(datestamp_value)
                    .collect::<Result<Vec<_>, _>>()?;
                self.build(visible, datestamps)
            }
            PassStage::Written => {
                result.done()?;
                self.batched()
            }
            PassStage::Saved(outcome) => {
                result.done()?;
                Ok(Next::Done(outcome))
            }
            PassStage::PruneScan => self.prune(result),
            PassStage::Pruned(next) => {
                result.done()?;
                match next {
                    Some(next) => self.state.prune_after = Some(next.as_ref().to_vec()),
                    None => {
                        self.state.pruning = false;
                        self.state.prune_after = None;
                    }
                }
                let outcome = match self.state.pruning {
                    true => PassOutcome::Continue,
                    false => PassOutcome::Idle,
                };
                self.save(outcome)
            }
        }
    }
}

impl VisibilityPassOperation {
    pub fn new() -> Self {
        Self::default()
    }

    fn bounded(bounds: PassBounds) -> Self {
        Self {
            bounds,
            state: VisibilityState::default(),
            pass: None,
            batches: 0,
            next_after: None,
            now_ms: 0,
            stage: PassStage::State,
        }
    }

    fn pass(&mut self) -> Result<&mut PassState, VisibilityError> {
        (self.pass.as_mut()).ok_or(VisibilityError::Unavailable)
    }

    fn page(&mut self) -> PassTurn {
        if self.batches == self.bounds.batches {
            let pass = self.pass.take();
            self.state.pass = pass;
            return self.save(PassOutcome::Continue);
        }
        self.batches += 1;
        let cursor = self.pass()?.cursor.clone().map(Key::from);
        self.stage = PassStage::Page;
        let page = UpdatedPageOperation::new(0, u64::MAX, cursor, self.bounds.batch);
        Ok(Next::Call(IoCall::child(page)))
    }

    fn save(&mut self, outcome: PassOutcome) -> PassTurn {
        self.stage = PassStage::Saved(outcome);
        Ok(Next::Call(state_write(&self.state)?))
    }

    /// Folds the visible records of one page and, while building, reads their datestamps in
    /// the published generation when the change needs them.
    fn evaluated(
        &mut self,
        records: Vec<MetadataRegistryRecord>,
        evaluators: &Evaluators,
    ) -> PassTurn {
        let visible: Vec<_> = (records.into_iter())
            .filter(|record| record_visible(record, evaluators))
            .collect();
        let pass = self.pass()?;
        for record in &visible {
            fold_visible(&mut pass.digest, record.updated_at_ms, record.document_id);
        }
        let (building, changed) = (pass.building, pass.changed_at_ms);
        if building.is_none() || visible.is_empty() {
            return self.batched();
        }
        if changed.is_none() {
            let datestamps = vec![None; visible.len()];
            return self.build(visible, datestamps);
        }
        let generation = self.state.generation;
        let rows = (visible.iter())
            .map(|record| index_row(generation, record.updated_at_ms, record.document_id))
            .collect();
        self.stage = PassStage::Datestamps(visible);
        Ok(Next::Call(IoCall::Read(rows)))
    }

    /// Writes the visible records into the generation being built.
    fn build(
        &mut self,
        visible: Vec<MetadataRegistryRecord>,
        datestamps: Vec<Option<u64>>,
    ) -> PassTurn {
        let pass = self.pass()?;
        let generation = pass.building.ok_or(VisibilityError::Unavailable)?;
        let mut writes = Vec::with_capacity(visible.len());
        for (record, published) in visible.iter().zip(datestamps) {
            let effective_ms = match pass.changed_at_ms {
                Some(changed_at_ms) => {
                    published.unwrap_or_else(|| record.updated_at_ms.max(changed_at_ms))
                }
                None => record.updated_at_ms,
            };
            if effective_ms < record.updated_at_ms {
                return Err(VisibilityError::Unavailable);
            }
            if effective_ms > record.updated_at_ms {
                pass.max_uplift_ms = pass.max_uplift_ms.max(effective_ms);
            }
            let (key_space, key) = index_row(generation, record.updated_at_ms, record.document_id);
            writes.push((
                key_space,
                key,
                ByteView::from(effective_ms.to_be_bytes().to_vec()),
            ));
        }
        self.stage = PassStage::Written;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// Loads the next group's policies alone, then evaluates the page with those that loaded.
    fn load_group(&mut self, mut loads: GroupLoads) -> PassTurn {
        let Some((realm_id, group_id)) = loads.scopes.pop_front() else {
            let GroupLoads {
                records,
                evaluators,
                ..
            } = loads;
            return self.evaluated(records, &evaluators);
        };
        loads.loading = (realm_id, group_id);
        self.stage = PassStage::Groups(Box::new(loads));
        let load = PolicyLoadOperation::new(realm_id, Some(group_id));
        Ok(Next::Call(IoCall::child(load)))
    }

    fn batched(&mut self) -> PassTurn {
        match self.next_after.take() {
            Some(next) => {
                self.pass()?.cursor = Some(next.as_ref().to_vec());
                self.page()
            }
            None => self.finish(),
        }
    }

    /// Closes a walk that reached the end of the registry: publish what it built, start
    /// building when the comparison found a difference, or go quiet.
    fn finish(&mut self) -> PassTurn {
        let pass = self.pass.take().ok_or(VisibilityError::Unavailable)?;
        match pass.building {
            Some(generation) => {
                let state = &mut self.state;
                state.generation = generation;
                state.ready = true;
                state.digest = pass.digest;
                state.max_uplift_ms = pass.max_uplift_ms;
                state.pass = None;
                state.pruning = true;
                state.prune_after = None;
                self.save(PassOutcome::Continue)
            }
            None if pass.digest == self.state.digest => {
                if self.state.pass.is_none() {
                    return Ok(Next::Done(PassOutcome::Idle));
                }
                self.state.pass = None;
                self.save(PassOutcome::Idle)
            }
            None => {
                self.state.pass = Some(PassState {
                    cursor: None,
                    digest: [0u8; 32],
                    building: Some(self.state.generation + 1),
                    changed_at_ms: Some(self.now_ms),
                    max_uplift_ms: 0,
                });
                self.save(PassOutcome::Continue)
            }
        }
    }

    /// Deletes one bounded batch of index rows outside the published generation.
    fn prune(&mut self, result: IoResult) -> PassTurn {
        let (batch, next) = scanned(result)?;
        let mut stale = Vec::new();
        for (key, _) in batch {
            let (generation, _, _) =
                parse_index_key(key.as_ref()).map_err(StorageReadError::Conversion)?;
            if generation != self.state.generation {
                stale.push((VISIBILITY_INDEX_KEYSPACE, key));
            }
        }
        self.stage = PassStage::Pruned(next);
        Ok(Next::Call(IoCall::Delete(stale)))
    }
}

impl Default for VisibilityPassOperation {
    fn default() -> Self {
        Self::bounded(PassBounds::default())
    }
}

/// Drives maintenance to a quiet state and returns the published generation; a bootstrap
/// and test step, as the background task runs one pass per tick.
#[derive(Debug, PartialEq, Default)]
pub struct RebuildIndexOperation {
    bounds: PassBounds,
    passes: usize,
    reading: bool,
}

impl Operation for RebuildIndexOperation {
    type Output = u64;
    type Error = VisibilityError;

    fn first(&mut self) -> Result<Next<u64>, VisibilityError> {
        self.pass()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<u64>, VisibilityError> {
        if self.reading {
            let generation = read_state(result)?.map(|state| state.generation);
            return Ok(Next::Done(generation.unwrap_or(0)));
        }
        let outcome = result.child::<PassOutcome, VisibilityError>()??;
        if outcome == PassOutcome::Continue && self.passes < DRIVE_PASSES {
            return self.pass();
        }
        self.reading = true;
        Ok(Next::Call(state_read()))
    }
}

impl RebuildIndexOperation {
    pub fn new() -> Self {
        Self::default()
    }

    fn pass(&mut self) -> Result<Next<u64>, VisibilityError> {
        self.passes += 1;
        let pass = VisibilityPassOperation::bounded(self.bounds);
        Ok(Next::Call(IoCall::child(pass)))
    }
}

/// The per-group policy loads of one page after its bulk load failed.
#[derive(Debug, PartialEq)]
struct GroupLoads {
    records: Vec<MetadataRegistryRecord>,
    scopes: std::collections::VecDeque<(RealmId, GroupId)>,
    loading: (RealmId, GroupId),
    evaluators: Evaluators,
}

/// The single row naming the generation readers may serve, plus the resumable
/// state of the maintenance cycle.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct VisibilityState {
    generation: u64,
    ready: bool,
    /// Fingerprint of the visible set the published generation was built from.
    /// A pass whose fingerprint matches it publishes nothing.
    digest: [u8; 32],
    /// Largest effective OAI datestamp lifted above a registry timestamp because
    /// the record was newly exposed by a visibility change.
    max_uplift_ms: u64,
    /// The registry walk in flight, if any.
    pass: Option<PassState>,
    /// Superseded generations may still hold rows; resume deleting after this key.
    prune_after: Option<Vec<u8>>,
    pruning: bool,
}

/// A resumable registry walk. It compares the registry against the published
/// generation until a difference shows up, and only then writes a new one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct PassState {
    /// Timestamp-index cursor to resume the walk after.
    cursor: Option<Vec<u8>>,
    /// Fingerprint accumulated so far.
    digest: [u8; 32],
    /// The generation being written; `None` while the walk only compares.
    building: Option<u64>,
    /// Time the visible-set change was detected. Initial construction preserves
    /// registry timestamps; later additions use this as their OAI creation time.
    changed_at_ms: Option<u64>,
    /// Largest uplift copied or created while building this generation.
    max_uplift_ms: u64,
}

/// Per-pass work limits, so shutdown latency stays independent of registry size. Tests
/// shrink them to drive many passes over a small registry.
#[derive(Debug, Clone, Copy, PartialEq)]
struct PassBounds {
    /// Registry records per scan batch.
    batch: usize,
    /// Scan batches per pass.
    batches: usize,
    /// Index rows inspected per prune pass.
    prune: usize,
}

impl Default for PassBounds {
    fn default() -> Self {
        Self {
            batch: BUILD_BATCH,
            batches: PASS_BATCHES,
            prune: PRUNE_BATCH,
        }
    }
}

fn index_key(generation: u64, updated_at_ms: u64, document_id: Ulid) -> Key {
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(&generation.to_be_bytes());
    bytes.extend_from_slice(&updated_at_ms.to_be_bytes());
    bytes.extend_from_slice(&document_id.to_bytes());
    ByteView::from(bytes)
}

fn parse_index_key(key: &[u8]) -> Result<(u64, u64, Ulid), ConversionError> {
    if key.len() != 32 {
        return Err(ConversionError::InvalidLength(format!(
            "expected 32-byte visibility index key, got {}",
            key.len()
        )));
    }
    let generation = u64::from_be_bytes(key[..8].try_into()?);
    let updated_at_ms = u64::from_be_bytes(key[8..16].try_into()?);
    let document_id = Ulid::from_bytes(key[16..32].try_into()?);
    Ok((generation, updated_at_ms, document_id))
}

fn index_datestamp(value: &[u8]) -> Result<u64, ConversionError> {
    if value.len() != 8 {
        return Err(ConversionError::InvalidLength(format!(
            "expected 8-byte visibility datestamp, got {}",
            value.len()
        )));
    }
    Ok(u64::from_be_bytes(value.try_into()?))
}

fn state_key() -> Key {
    ByteView::from(b"visibility".to_vec())
}

/// Whether an anonymous caller may read `record` right now. Public documents are
/// still subject to the group's `metadata.read` request policies.
fn record_visible(record: &MetadataRegistryRecord, evaluators: &Evaluators) -> bool {
    if !record.public {
        return false;
    }
    let request = policy_request_with(
        &record.permission_path,
        &Permission::READ,
        None,
        PolicyRequestExtras::operation("metadata.read"),
    );
    evaluators
        .get(&(record.realm_id, record.group_id))
        .is_some_and(|evaluator| evaluator.evaluate(&request).is_ok())
}

fn scan_effect(start: IterStart, limit: usize) -> Effect {
    Effect::Storage(StorageEffect::Iter {
        key_space: VISIBILITY_INDEX_KEYSPACE,
        prefix: None,
        start: Some(start),
        limit,
        txn_id: None,
    })
}

/// Rewrites a cursor minted against an older generation onto the current one, so
/// a resumption token survives a rebuild without restarting the enumeration.
fn rebase_cursor(cursor: &Key, generation: u64) -> Option<Key> {
    let (_, updated_at_ms, document_id) = parse_index_key(cursor.as_ref()).ok()?;
    Some(index_key(generation, updated_at_ms, document_id))
}

fn state_read() -> IoCall {
    IoCall::Read(vec![(VISIBILITY_STATE_KEYSPACE, state_key())])
}

/// The visibility state a [`state_read`] answered; an unreadable row reads as none.
fn read_state(result: IoResult) -> Result<Option<VisibilityState>, VisibilityError> {
    let value = result.value()?;
    Ok(value.and_then(|value| postcard::from_bytes::<VisibilityState>(value.as_ref()).ok()))
}

fn state_write(state: &VisibilityState) -> Result<IoCall, VisibilityError> {
    let value: Value = postcard::to_allocvec(state)
        .map_err(|error| StorageReadError::Conversion(ConversionError::PostcardError(error)))?
        .into();
    let row = (VISIBILITY_STATE_KEYSPACE, state_key(), value);
    Ok(IoCall::Write(vec![row]))
}

fn index_row(generation: u64, updated_at_ms: u64, document_id: Ulid) -> (&'static str, Key) {
    let key = index_key(generation, updated_at_ms, document_id);
    (VISIBILITY_INDEX_KEYSPACE, key)
}

fn datestamp_value(value: Option<Value>) -> Result<Option<u64>, VisibilityError> {
    let datestamp = value
        .map(|value| index_datestamp(value.as_ref()))
        .transpose();
    Ok(datestamp.map_err(StorageReadError::Conversion)?)
}

fn scan_call(start: IterStart, limit: usize) -> IoCall {
    IoCall::Effect(Box::new(scan_effect(start, limit)))
}

fn scanned(result: IoResult) -> Result<PageRows, VisibilityError> {
    Ok(parse_storage_scan(result.event()?)?)
}

fn evaluators_call(records: &[MetadataRegistryRecord]) -> IoCall {
    let scopes = records
        .iter()
        .map(|record| (record.realm_id, record.group_id));
    IoCall::child(PolicyBulkOperation::new(scopes))
}

/// The evaluators of an [`evaluators_call`]; a failed load fails closed.
fn evaluators(result: IoResult) -> Result<Evaluators, VisibilityError> {
    let loaded = result.child::<Evaluators, PolicyEnforcementError>()?;
    loaded.map_err(|_| VisibilityError::Unavailable)
}

/// Folds one visible record into a pass fingerprint. XOR keeps the fold order-independent
/// and resumable, so a pass can persist it and continue later.
fn fold_visible(digest: &mut [u8; 32], updated_at_ms: u64, document_id: Ulid) {
    let mut bytes = [0u8; 24];
    bytes[..8].copy_from_slice(&updated_at_ms.to_be_bytes());
    bytes[8..].copy_from_slice(&document_id.to_bytes());
    for (slot, byte) in digest.iter_mut().zip(blake3::hash(&bytes).as_bytes()) {
        *slot ^= byte;
    }
}

#[cfg(test)]
#[path = "visibility_index_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "anonymous_index_tests.rs"]
mod call_tests;
