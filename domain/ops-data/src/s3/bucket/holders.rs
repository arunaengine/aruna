//! Looks up each holder's public keys in the key directory, one user after another.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::VaultQuery;
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::identity::user::vault::VaultRecords;
use aruna_core::structs::storage::holders::KeyLookup;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use thiserror::Error;

use aruna_ops_identity::document_repository::read_row;
use aruna_ops_identity::users::vault::read::{ReadVaultConfig, ReadVaultError, ReadVaultOperation};

/// How long one key directory lookup may wait for the holders of a user's vault.
const KEY_LOOKUP_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Debug, Error, PartialEq)]
pub enum LookupError {
    #[error("could not look up holder keys: {0}")]
    Io(#[from] IoError),
}

/// The key directory answer for each user, marked for an account that was merged into another and
/// joined with the keys of that one. Any failed lookup counts as unavailable, never as no keys.
#[derive(Debug, PartialEq)]
pub struct LookupKeysOperation {
    realm_id: RealmId,
    node_id: NodeId,
    pending: VecDeque<UserId>,
    asked: Option<UserId>,
    /// The account each merged user belongs to; read before the first lookup.
    primaries: Option<BTreeMap<UserId, UserId>>,
    /// The merged users whose primary lists them too; no other merge adds the primary's keys.
    confirmed: Option<BTreeSet<UserId>>,
    lookups: BTreeMap<UserId, KeyLookup>,
}

pub type Lookups = BTreeMap<UserId, KeyLookup>;

impl LookupKeysOperation {
    pub fn new(
        realm_id: RealmId,
        node_id: NodeId,
        users: impl IntoIterator<Item = UserId>,
    ) -> Self {
        Self {
            realm_id,
            node_id,
            pending: users.into_iter().collect(),
            asked: None,
            primaries: None,
            confirmed: None,
            lookups: BTreeMap::new(),
        }
    }

    fn ask_next(&mut self) -> Next<Lookups> {
        let Some(user_id) = self.pending.pop_front() else {
            return Next::Done(self.joined());
        };
        self.asked = Some(user_id);
        let config = ReadVaultConfig {
            node_id: self.node_id,
            realm_id: self.realm_id,
            user_id,
            query: VaultQuery::Keys,
            deadline: KEY_LOOKUP_DEADLINE,
        };
        Next::Call(IoCall::child(ReadVaultOperation::new(config)))
    }

    /// The answers, where one for a merged account names its primary.
    fn joined(&mut self) -> Lookups {
        let answers = std::mem::take(&mut self.lookups);
        let mut lookups = answers.clone();
        for (user_id, primary) in self.primaries.iter().flatten() {
            let answer = |user_id| answers.get(user_id).cloned();
            let mut own = answer(user_id).unwrap_or(KeyLookup::Unavailable);
            if self.confirmed.iter().flatten().any(|user| user == user_id) {
                own = with_primary(own, answer(primary).unwrap_or(KeyLookup::Unavailable));
            }
            lookups.insert(*user_id, KeyLookup::Merged(*primary, Box::new(own)));
        }
        lookups
    }
}

/// The keys of both accounts of a person. The answer of the primary decides, for its vault is the
/// one that is left; the merged account only adds the keys that this vault took over.
fn with_primary(merged: KeyLookup, primary: KeyLookup) -> KeyLookup {
    match (merged, primary) {
        (KeyLookup::Keys(merged), KeyLookup::Keys(mut keys)) => {
            keys.extend(merged);
            KeyLookup::Keys(keys)
        }
        // Its keys still open what is sealed now, also while the primary cannot be asked.
        (merged @ KeyLookup::Keys(_), _) | (merged, KeyLookup::Missing) => merged,
        (_, primary) => primary,
    }
}

fn user_row(user_id: &UserId) -> (KeySpace, Key) {
    read_row(&DocumentTarget::User { user_id: *user_id })
}

/// The user records of a read; a user of another realm has none here.
fn stored_users(result: IoResult) -> Result<Vec<User>, IoError> {
    let parse = |row: Value| User::from_bytes(&row);
    let users = result.values()?.into_iter().flatten().map(parse);
    (users.collect::<Result<_, _>>()).map_err(|error| IoError::Codec(error.to_string()))
}

/// A failed or odd answer counts as unavailable, never as a user without keys.
fn lookup_of(result: Result<VaultRecords, ReadVaultError>) -> KeyLookup {
    match result {
        Ok(VaultRecords::Keys(keys)) if keys.is_empty() => KeyLookup::Missing,
        Ok(VaultRecords::Keys(keys)) => KeyLookup::Keys(keys),
        Ok(VaultRecords::Heads(_)) | Err(_) => KeyLookup::Unavailable,
    }
}

impl Operation for LookupKeysOperation {
    type Output = Lookups;
    type Error = LookupError;

    fn first(&mut self) -> Result<Next<Lookups>, LookupError> {
        if self.pending.is_empty() {
            return Ok(self.ask_next());
        }
        let rows = self.pending.iter().map(user_row).collect();
        Ok(Next::Call(IoCall::Read(rows)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Lookups>, LookupError> {
        let Some(primaries) = &self.primaries else {
            let users = stored_users(result)?;
            let merges =
                (users.iter()).filter_map(|user| Some((user.user_id, user.merged_into()?)));
            let primaries: BTreeMap<_, _> = merges.collect();
            let rows = primaries.values().map(user_row).collect();
            self.primaries = Some(primaries);
            return Ok(Next::Call(IoCall::Read(rows)));
        };
        if self.confirmed.is_none() {
            let mut confirmed = BTreeSet::new();
            for primary in stored_users(result)? {
                let mut merged = primary.merged_user_ids();
                merged.retain(|user_id| primaries.get(user_id) == Some(&primary.user_id));
                // A primary that holds nothing itself is asked for its keys as well.
                if !merged.is_empty() && !self.pending.contains(&primary.user_id) {
                    self.pending.push_back(primary.user_id);
                }
                confirmed.extend(merged);
            }
            self.confirmed = Some(confirmed);
            return Ok(self.ask_next());
        }
        let looked = result.child::<VaultRecords, ReadVaultError>()?;
        let Some(user_id) = self.asked.take() else {
            let got = "a key lookup nobody asked for";
            let expected = "the asked key lookup";
            return Err(IoError::Unexpected { expected, got }.into());
        };
        self.lookups.insert(user_id, lookup_of(looked));
        Ok(self.ask_next())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::bucket::key::test_rows::keys;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::user::validation::{MERGED_INTO_ATTRIBUTE, MERGED_PREFIX};
    use aruna_runner::testing::test_context;
    use aruna_test_harness::s3::test_storage;
    use ulid::Ulid;

    fn user(seed: u8) -> UserId {
        UserId::new(Ulid::from_bytes([seed; 16]), RealmId::from_bytes([3; 32]))
    }

    fn node() -> NodeId {
        iroh::SecretKey::from_bytes(&[1; 32]).public()
    }

    fn looked(result: Result<VaultRecords, ReadVaultError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    /// The stored record of `user_id`, whose `attribute` names another account.
    fn account(user_id: UserId, attribute: &str, other: UserId) -> Value {
        let user = User {
            user_id,
            name: "older".to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: [(attribute.to_string(), other.to_string())].into(),
        };
        let actor = Actor {
            node_id: node(),
            user_id,
            realm_id: user_id.realm_id,
        };
        user.to_bytes(&actor).unwrap().into()
    }

    fn no_keys() -> Result<VaultRecords, ReadVaultError> {
        Ok(VaultRecords::Keys(Vec::new()))
    }

    fn unanswered() -> Result<VaultRecords, ReadVaultError> {
        Err(ReadVaultError::Unavailable("down".to_string()))
    }

    #[test]
    fn asks_users_sequentially() {
        let realm_id = RealmId::from_bytes([3; 32]);
        let mut operation = LookupKeysOperation::new(realm_id, node(), [user(1), user(2)]);
        let rows = [1, 2].map(|seed| {
            let user_id = user(seed);
            read_row(&DocumentTarget::User { user_id })
        });
        let read = Next::Call(IoCall::Read(rows.to_vec()));
        assert_eq!(operation.first(), Ok(read));
        let older = account(user(2), MERGED_INTO_ATTRIBUTE, user(3));
        let next = operation.next(IoResult::Values(vec![None, Some(older)]));
        let read = Next::Call(IoCall::Read(vec![user_row(&user(3))]));
        assert_eq!(next, Ok(read));
        let next = operation.next(IoResult::Values(vec![None]));
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
        let next = operation.next(looked(no_keys()));
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
        let Ok(Next::Done(lookups)) = operation.next(looked(unanswered())) else {
            panic!("expected the lookups");
        };
        assert_eq!(lookups.get(&user(1)), Some(&KeyLookup::Missing));
        // The answer of a merged account names its primary, also while the directory is silent.
        let silent = Box::new(KeyLookup::Unavailable);
        let expected = KeyLookup::Merged(user(3), silent);
        assert_eq!(lookups.get(&user(2)), Some(&expected));
    }

    #[test]
    fn confirmed_merge_joins() {
        // The primary holds nothing itself. Its keys count for the merged account only when its
        // own record lists that account.
        let (older, primary) = (user(2), user(3));
        let KeyLookup::Keys(records) = keys(primary) else {
            panic!("the primary has a key");
        };
        for confirmed in [false, true] {
            let mut operation = LookupKeysOperation::new(older.realm_id, node(), [older]);
            let _ = operation.first();
            let row = account(older, MERGED_INTO_ATTRIBUTE, primary);
            let _ = operation.next(IoResult::Values(vec![Some(row)]));
            let listed = if confirmed { older } else { user(4) };
            let row = account(primary, &format!("{MERGED_PREFIX}1"), listed);
            let _ = operation.next(IoResult::Values(vec![Some(row)]));
            let mut turn = operation.next(looked(no_keys()));
            if confirmed {
                assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
                turn = operation.next(looked(Ok(VaultRecords::Keys(records.clone()))));
            }
            let Ok(Next::Done(lookups)) = turn else {
                panic!("expected the lookups, got {turn:?}");
            };
            let answer = match confirmed {
                true => keys(primary),
                false => KeyLookup::Missing,
            };
            let expected = KeyLookup::Merged(primary, Box::new(answer));
            assert_eq!(lookups.get(&older), Some(&expected));
        }
    }

    #[test]
    fn silent_primary_keeps() {
        // The keys of the merged account count also while its primary cannot be asked.
        let known = with_primary(keys(user(2)), KeyLookup::Unavailable);
        assert_eq!(known, keys(user(2)));
        let unknown = with_primary(KeyLookup::Missing, KeyLookup::Unavailable);
        assert_eq!(unknown, KeyLookup::Unavailable);
    }

    #[test]
    fn empty_finishes_immediately() {
        let mut operation = LookupKeysOperation::new(RealmId::from_bytes([3; 32]), node(), []);
        assert_eq!(operation.first(), Ok(Next::Done(BTreeMap::new())));
    }

    #[test]
    fn rejects_unasked_answer() {
        // An answer nobody asked for is refused.
        let mut fresh = LookupKeysOperation::new(RealmId::from_bytes([3; 32]), node(), [user(1)]);
        assert!(fresh.next(looked(no_keys())).is_err());
        let mut asking = LookupKeysOperation::new(RealmId::from_bytes([3; 32]), node(), [user(1)]);
        let _ = asking.first();
        let _ = asking.next(IoResult::Values(vec![None]));
        let _ = asking.next(IoResult::Values(Vec::new()));
        assert!(asking.next(IoResult::Done).is_err());
    }

    #[tokio::test]
    async fn unreachable_directory_unavailable() {
        // Without a realm configuration no vault holder can be resolved: that is unknown
        // readiness, never a user without keys.
        let (_dir, storage) = test_storage();
        let context = test_context(storage);
        let user = user(7);
        let lookup = LookupKeysOperation::new(user.realm_id, node(), [user]);
        let lookups = aruna_runner::driver::drive(lookup, &context).await.unwrap();
        assert_eq!(lookups.get(&user), Some(&KeyLookup::Unavailable));
    }
}
