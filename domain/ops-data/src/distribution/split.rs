//! Splits the accounting of one range: freezes the parent's counters as the charged snapshot,
//! opens two child ranges with pending rows and rebuilds, divides sample and reservation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::{
    CAPACITY_RESERVATION_KEYSPACE, KEY_SAMPLE_KEYSPACE, RANGE_ACCOUNT_KEYSPACE,
    RANGE_COUNTER_KEYSPACE, RANGE_INDEX_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::rows::PrefixPages;
use aruna_core::structs::storage::distribution::KeyRange;
use aruna_core::structs::storage::distribution::accounting::{
    Charge, RangeAccount, RangeCounters, RangeSlot, Rebuild, SAMPLE_SIZE, SampleEntry, account_key,
    generation_key, pending_key, sample_count_key, sample_prefix, slot_key,
};
use aruna_core::structs::storage::distribution::snapshot::DistributionSnapshot;
use aruna_core::types::{Key, Value};
use thiserror::Error;
use ulid::Ulid;

#[derive(Debug, Error, PartialEq)]
pub enum SplitError {
    #[error("range {0} has no account row")]
    RangeMissing(Ulid),
    #[error("range {0} cannot split now: {1}")]
    Refused(Ulid, &'static str),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Io(#[from] IoError),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SplitConfig {
    pub set_id: Ulid,
    pub range_id: Ulid,
    /// The first key of the right child.
    pub split_key: String,
    pub left: Ulid,
    pub right: Ulid,
}

/// Splits one range's accounting in one transaction.
#[derive(Debug, PartialEq)]
pub struct SplitOperation {
    config: SplitConfig,
    state: State,
    parent: Option<RangeAccount>,
    /// The bytes this node reserved for the parent at admission.
    reserved: Option<u64>,
    deletes: Vec<(&'static str, Key)>,
    counts: Vec<(Key, RangeCounters)>,
}

/// What the pending call of a split does.
#[derive(Clone, Debug, Eq, PartialEq)]
enum State {
    ReadAccount,
    ReadSample,
    Write,
    Delete,
    Count,
}

impl Operation for SplitOperation {
    type Output = ();
    type Error = SplitError;

    fn first(&mut self) -> Result<Next<()>, SplitError> {
        let key = Key::from(account_key(self.config.set_id, self.config.range_id));
        Ok(Next::Call(IoCall::Read(vec![
            (RANGE_ACCOUNT_KEYSPACE, key.clone()),
            (CAPACITY_RESERVATION_KEYSPACE, key),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, SplitError> {
        let call = match self.state {
            State::ReadAccount => self.read_account(result)?,
            State::ReadSample => {
                let (sample, next) = result.page()?;
                // Entries beyond the read would stay behind under the retired parent.
                if next.is_some() {
                    let range_id = self.config.range_id;
                    return Err(SplitError::Refused(
                        range_id,
                        "the key sample needs a refill",
                    ));
                }
                self.state = State::Write;
                IoCall::Write(self.plan(sample)?)
            }
            State::Write => {
                result.done()?;
                self.state = State::Delete;
                IoCall::Delete(std::mem::take(&mut self.deletes))
            }
            State::Delete => {
                result.done()?;
                self.state = State::Count;
                IoCall::AddCounters {
                    space: RANGE_COUNTER_KEYSPACE,
                    deltas: std::mem::take(&mut self.counts),
                }
            }
            State::Count => {
                result.done()?;
                return Ok(Next::Done(()));
            }
        };
        Ok(Next::Call(call))
    }

    fn transaction(&self) -> aruna_core::operation::TransactionMode {
        aruna_core::operation::TransactionMode::Write
    }
}

impl SplitOperation {
    pub fn new(config: SplitConfig) -> Self {
        Self {
            config,
            state: State::ReadAccount,
            parent: None,
            reserved: None,
            deletes: Vec::new(),
            counts: Vec::new(),
        }
    }

    fn check(&self, parent: &RangeAccount) -> Result<u64, SplitError> {
        let refused = |reason| SplitError::Refused(self.config.range_id, reason);
        let Charge::Active(generation) = parent.charge else {
            return Err(refused("its counters are not active"));
        };
        if parent.rebuild.is_some() {
            return Err(refused("its counters are being rebuilt"));
        }
        let key = self.config.split_key.as_str();
        if key <= parent.lower.as_str() || !parent.contains(key) {
            return Err(refused("the split key leaves a child empty"));
        }
        Ok(generation)
    }

    /// The parent, child and index rows of the split, with the sample moved to the children.
    fn plan(
        &mut self,
        sample: Vec<(Key, Value)>,
    ) -> Result<Vec<(&'static str, Key, Value)>, SplitError> {
        let config = &self.config;
        let (set_id, parent_id) = (config.set_id, config.range_id);
        let parent = self
            .parent
            .clone()
            .ok_or(SplitError::RangeMissing(parent_id))?;
        let generation = self.check(&parent)?;
        let child = |lower: String, upper: Option<String>, sibling| RangeAccount {
            lower,
            upper,
            charge: Charge::Child {
                parent: parent_id,
                sibling,
                frozen: generation,
            },
            rebuild: Some(Rebuild::new(1)),
        };
        let split = config.split_key.clone();
        let left = child(parent.lower.clone(), Some(split.clone()), config.right);
        let right = child(split.clone(), parent.upper.clone(), config.left);
        let retired = RangeAccount {
            charge: Charge::Retired {
                generation,
                left: config.left,
                right: config.right,
            },
            ..parent.clone()
        };
        let left_slot = RangeSlot {
            range_id: config.left,
            lower: parent.lower.clone(),
        };
        let right_slot = RangeSlot {
            range_id: config.right,
            lower: split.clone(),
        };
        let account = |range_id| account_key(set_id, range_id);
        let mut writes = vec![
            row(
                RANGE_ACCOUNT_KEYSPACE,
                account(parent_id),
                retired.to_bytes()?,
            ),
            row(
                RANGE_ACCOUNT_KEYSPACE,
                account(config.left),
                left.to_bytes()?,
            ),
            row(
                RANGE_ACCOUNT_KEYSPACE,
                account(config.right),
                right.to_bytes()?,
            ),
            row(
                RANGE_INDEX_KEYSPACE,
                slot_key(set_id, Some(&split)),
                left_slot.to_bytes()?,
            ),
            row(
                RANGE_INDEX_KEYSPACE,
                slot_key(set_id, parent.upper.as_deref()),
                right_slot.to_bytes()?,
            ),
        ];
        let (mut left_size, mut right_size) = (0, 0);
        for (key, _) in sample {
            let Some(entry) = SampleEntry::decode(&key) else {
                continue;
            };
            let owner = match entry.key < split {
                true => (config.left, &mut left_size),
                false => (config.right, &mut right_size),
            };
            *owner.1 += 1;
            writes.push(row(
                KEY_SAMPLE_KEYSPACE,
                entry.row_key(set_id, owner.0),
                vec![],
            ));
            self.deletes.push((KEY_SAMPLE_KEYSPACE, key));
        }
        if let Some(bytes) = self.reserved {
            // The children take over the parent's reservation, divided like the sample.
            let left_bytes = match left_size + right_size {
                0 => bytes / 2,
                sampled => u64::try_from(i128::from(bytes) * left_size / sampled).unwrap_or(bytes),
            };
            for (child, part) in [
                (config.left, left_bytes),
                (config.right, bytes - left_bytes),
            ] {
                let key = account(child);
                writes.push(row(
                    CAPACITY_RESERVATION_KEYSPACE,
                    key,
                    part.to_be_bytes().into(),
                ));
            }
            let parent_row = account(parent_id).into();
            self.deletes
                .push((CAPACITY_RESERVATION_KEYSPACE, parent_row));
        }
        let parent_count = sample_count_key(set_id, parent_id);
        self.deletes
            .push((RANGE_COUNTER_KEYSPACE, parent_count.into()));
        for (child, size) in [(config.left, left_size), (config.right, right_size)] {
            let counters = RangeCounters {
                sampled: size,
                ..RangeCounters::default()
            };
            self.counts
                .push((sample_count_key(set_id, child).into(), counters));
        }
        Ok(writes)
    }

    /// Reads the parent's account and reservation, then its key sample.
    fn read_account(&mut self, result: IoResult) -> Result<IoCall, SplitError> {
        let (set_id, range_id) = (self.config.set_id, self.config.range_id);
        let mut values = result.values()?.into_iter();
        let value = values.next().flatten();
        let value = value.ok_or(SplitError::RangeMissing(range_id))?;
        let parent = RangeAccount::from_bytes(&value)?;
        self.check(&parent)?;
        self.parent = Some(parent);
        let invalid = || ConversionError::InvalidLength("capacity reservation row".into());
        let reserved = values.next().flatten().map(|value| {
            let bytes = value.as_ref().try_into().map_err(|_| invalid());
            bytes.map(u64::from_be_bytes)
        });
        self.reserved = reserved.transpose()?;
        self.state = State::ReadSample;
        let prefix = sample_prefix(set_id, range_id);
        let limit = usize::from(SAMPLE_SIZE) * 2;
        Ok(PrefixPages::new(KEY_SAMPLE_KEYSPACE, prefix, limit).call())
    }
}

/// Deletes a split parent's account, frozen row and both pending rows once neither child waits
/// for the handoff with it, as after a purge of both children; outputs whether it deleted them.
#[derive(Debug, PartialEq)]
pub struct ClearRetiredOperation {
    set_id: Ulid,
    range_id: Ulid,
    retired: RangeAccount,
    deleting: bool,
}

impl Operation for ClearRetiredOperation {
    type Output = bool;
    type Error = SplitError;

    fn first(&mut self) -> Result<Next<bool>, SplitError> {
        let Charge::Retired { left, right, .. } = self.retired.charge else {
            return Ok(Next::Done(false));
        };
        let read = |id| {
            (
                RANGE_ACCOUNT_KEYSPACE,
                Key::from(account_key(self.set_id, id)),
            )
        };
        let reads = vec![read(self.range_id), read(left), read(right)];
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, SplitError> {
        if self.deleting {
            result.done()?;
            return Ok(Next::Done(true));
        }
        let Charge::Retired {
            generation,
            left,
            right,
        } = self.retired.charge
        else {
            return Ok(Next::Done(false));
        };
        let mut accounts = Vec::new();
        for value in result.values()? {
            accounts.push(value.as_deref().map(RangeAccount::from_bytes).transpose()?);
        }
        let waits = |account: &Option<RangeAccount>| {
            account.as_ref().is_some_and(|account| {
                matches!(account.charge, Charge::Child { parent, .. } if parent == self.range_id)
            })
        };
        let unchanged = accounts.first().and_then(Option::as_ref) == Some(&self.retired);
        if !unchanged || accounts.iter().skip(1).any(waits) {
            return Ok(Next::Done(false));
        }
        let (set_id, range_id) = (self.set_id, self.range_id);
        let counters = |key: Vec<u8>| (RANGE_COUNTER_KEYSPACE, Key::from(key));
        let deletes = vec![
            (
                RANGE_ACCOUNT_KEYSPACE,
                Key::from(account_key(set_id, range_id)),
            ),
            counters(generation_key(set_id, range_id, generation)),
            counters(pending_key(set_id, left)),
            counters(pending_key(set_id, right)),
        ];
        self.deleting = true;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }

    fn transaction(&self) -> aruna_core::operation::TransactionMode {
        aruna_core::operation::TransactionMode::Write
    }
}

impl ClearRetiredOperation {
    pub fn new(set_id: Ulid, range_id: Ulid, retired: RangeAccount) -> Self {
        Self {
            set_id,
            range_id,
            retired,
            deleting: false,
        }
    }
}

/// The counter rows that make up a range's charged total: its own row, or for a split
/// parent its frozen row plus both children's pending rows. A child is charged through its
/// parent until the handoff.
pub fn charged_rows(set_id: Ulid, range_id: Ulid, account: &RangeAccount) -> Vec<Vec<u8>> {
    match account.charge {
        Charge::Active(generation) => vec![generation_key(set_id, range_id, generation)],
        Charge::Retired {
            generation,
            left,
            right,
        } => vec![
            generation_key(set_id, range_id, generation),
            pending_key(set_id, left),
            pending_key(set_id, right),
        ],
        Charge::Child { .. } => Vec::new(),
    }
}

/// The ids of `range` and of each range it was split from, nearest first; `snapshot` names the
/// retired ancestors beyond the direct parent.
pub(crate) fn lineage(snapshot: Option<&DistributionSnapshot>, range: &KeyRange) -> Vec<Ulid> {
    let mut ids = vec![range.range_id];
    let mut next = range.lineage;
    while let Some(id) = next.filter(|id| !ids.contains(id)) {
        ids.push(id);
        let retired = snapshot.and_then(|snapshot| snapshot.retired_range(id));
        next = retired.and_then(|retired| retired.lineage);
    }
    ids
}

/// Whether this node's accounting of a range is settled, from the accounts in [`lineage`]
/// order: the range's own is active and not rebuilt, or it has none and every ancestor is split
/// here or gone. Until then a local split or handoff still needs the accounts as they are.
pub(crate) fn accounting_settled(accounts: &[Option<RangeAccount>]) -> bool {
    let Some((own, ancestors)) = accounts.split_first() else {
        return false;
    };
    let retired = |account: &RangeAccount| matches!(account.charge, Charge::Retired { .. });
    match own {
        Some(account) => account.is_complete(),
        None => ancestors.iter().flatten().all(retired),
    }
}

fn row(key_space: &'static str, key: Vec<u8>, value: Vec<u8>) -> (&'static str, Key, Value) {
    (key_space, key.into(), value.into())
}

#[cfg(test)]
#[path = "split_tests.rs"]
mod tests;
