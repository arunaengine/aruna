//! Looks up each holder's public keys in the key directory, one user after another.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, VecDeque};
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
use aruna_core::types::Value;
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

/// The key directory answer for each user, marked for an account that was merged into another.
/// Any failed lookup counts as unavailable, never as a user without keys.
#[derive(Debug, PartialEq)]
pub struct LookupKeysOperation {
    realm_id: RealmId,
    node_id: NodeId,
    pending: VecDeque<UserId>,
    asked: Option<UserId>,
    /// The account each merged user belongs to; read before the first lookup.
    primaries: Option<BTreeMap<UserId, UserId>>,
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
            lookups: BTreeMap::new(),
        }
    }

    /// The merges the records of the users name; a user of another realm has no record here.
    fn merges(&self, rows: Vec<Option<Value>>) -> Result<BTreeMap<UserId, UserId>, IoError> {
        let mut primaries = BTreeMap::new();
        for (user_id, row) in self.pending.iter().zip(rows) {
            let Some(row) = row else { continue };
            let user = User::from_bytes(&row).map_err(|error| IoError::Codec(error.to_string()))?;
            primaries.extend(user.merged_into().map(|primary| (*user_id, primary)));
        }
        Ok(primaries)
    }

    fn ask_next(&mut self) -> Next<Lookups> {
        let Some(user_id) = self.pending.pop_front() else {
            return Next::Done(std::mem::take(&mut self.lookups));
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
        let row = |user_id: &UserId| read_row(&DocumentTarget::User { user_id: *user_id });
        Ok(Next::Call(IoCall::Read(
            self.pending.iter().map(row).collect(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Lookups>, LookupError> {
        let Some(primaries) = &self.primaries else {
            self.primaries = Some(self.merges(result.values()?)?);
            return Ok(self.ask_next());
        };
        let looked = result.child::<VaultRecords, ReadVaultError>()?;
        let Some(user_id) = self.asked.take() else {
            let got = "a key lookup nobody asked for";
            let expected = "the asked key lookup";
            return Err(IoError::Unexpected { expected, got }.into());
        };
        let mut lookup = lookup_of(looked);
        if let Some(primary) = primaries.get(&user_id) {
            lookup = KeyLookup::Merged(*primary, Box::new(lookup));
        }
        self.lookups.insert(user_id, lookup);
        Ok(self.ask_next())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::user::validation::MERGED_INTO_ATTRIBUTE;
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

    /// The stored record of `user_id` after a merge into `primary`.
    fn merged(user_id: UserId, primary: UserId) -> Value {
        let user = User {
            user_id,
            name: "older".to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: [(MERGED_INTO_ATTRIBUTE.to_string(), primary.to_string())].into(),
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
        let next = operation.next(IoResult::Values(vec![None, Some(merged(user(2), user(3)))]));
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
