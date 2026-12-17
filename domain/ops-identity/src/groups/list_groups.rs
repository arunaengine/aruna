//! Lists stored groups with a limit and an offset, and every group in which a user holds a role.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::document_repository::GetGroupError;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use thiserror::Error;

/// A group in which the user holds a role, with its authorization document.
type Membership = (Group, GroupAuthorizationDocument);

/// Reads one page of groups from the start of the keyspace and skips `offset` of them.
#[derive(Debug, PartialEq)]
pub struct ListGroupOperation {
    limit: usize,
    offset: usize,
}

impl Default for ListGroupOperation {
    fn default() -> Self {
        Self::new()
    }
}

impl ListGroupOperation {
    const DEFAULT_LIMIT: usize = 10_000;

    pub fn new() -> Self {
        Self::with_pagination(Self::DEFAULT_LIMIT, 0)
    }

    pub fn with_pagination(limit: usize, offset: usize) -> Self {
        ListGroupOperation { limit, offset }
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum ListGroupError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("Listing groups did not finish")]
    NotFinished,
    #[error("Unexpected event: expected {expected}, got {got}")]
    UnexpectedEvent {
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for ListGroupError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent { expected, got },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

impl Operation for ListGroupOperation {
    type Output = Vec<Group>;
    type Error = ListGroupError;

    fn first(&mut self) -> Result<Next<Vec<Group>>, ListGroupError> {
        Ok(Next::Call(IoCall::Page {
            space: GROUP_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: self.offset.saturating_add(self.limit).max(1),
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Vec<Group>>, ListGroupError> {
        let IoResult::Page { rows, .. } = result else {
            return Err(ListGroupError::UnexpectedEvent {
                expected: "IoResult::Page",
                got: result.label(),
            });
        };
        let groups = (rows.into_iter().skip(self.offset).take(self.limit))
            .map(|(_, value)| Group::from_bytes(&value))
            .collect::<Result<_, _>>()?;
        Ok(Next::Done(groups))
    }
}

/// Pages through all groups in one snapshot and follows the page cursor until the last page,
/// reading the authorization documents of each page in one call.
#[derive(Debug, PartialEq)]
pub struct MemberGroupsOperation {
    user_id: UserId,
    page_size: usize,
    cursor: Option<Key>,
    pending: Option<Vec<Group>>,
    members: Vec<Membership>,
}

impl Operation for MemberGroupsOperation {
    type Output = Vec<Membership>;
    type Error = GetGroupError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }

    fn first(&mut self) -> Result<Next<Vec<Membership>>, GetGroupError> {
        Ok(self.page(None))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Vec<Membership>>, GetGroupError> {
        let Some(groups) = self.pending.take() else {
            let (rows, next) = result.page()?;
            self.cursor = next;
            let groups = rows
                .into_iter()
                .map(|(_, value)| Group::from_bytes(&value))
                .collect::<Result<Vec<_>, _>>()?;
            let reads = groups
                .iter()
                .map(|group| (AUTH_KEYSPACE, Key::from(group.group_id.to_bytes())))
                .collect();
            self.pending = Some(groups);
            return Ok(Next::Call(IoCall::Read(reads)));
        };
        let values = result.values()?;
        if values.len() != groups.len() {
            return Err(IoError::Unexpected {
                expected: "one authorization document per group",
                got: "IoResult::Values",
            }
            .into());
        }
        for (group, value) in groups.into_iter().zip(values) {
            let value = value.ok_or(GetGroupError::DocNotFound)?;
            let authorization = GroupAuthorizationDocument::from_bytes(&value)?;
            if holds_role(&authorization, self.user_id) {
                self.members.push((group, authorization));
            }
        }
        match self.cursor.take() {
            Some(after) => Ok(self.page(Some(after))),
            None => Ok(Next::Done(std::mem::take(&mut self.members))),
        }
    }
}

impl MemberGroupsOperation {
    const PAGE_SIZE: usize = 1_000;

    pub fn new(user_id: UserId) -> Self {
        Self::with_page(user_id, Self::PAGE_SIZE)
    }

    /// Reads `page_size` groups per page; the size changes the number of calls, not the result.
    pub fn with_page(user_id: UserId, page_size: usize) -> Self {
        Self {
            user_id,
            page_size: page_size.max(1),
            cursor: None,
            pending: None,
            members: Vec::new(),
        }
    }

    fn page(&self, after: Option<Key>) -> Next<Vec<Membership>> {
        Next::Call(IoCall::Page {
            space: GROUP_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: self.page_size,
        })
    }
}

fn holds_role(authorization: &GroupAuthorizationDocument, user_id: UserId) -> bool {
    authorization
        .roles
        .values()
        .any(|role| role.assigned_users.contains(&user_id))
}

#[cfg(test)]
mod test {
    use crate::groups::create_group::{CreateGroupConfig, CreateGroupOperation};
    use crate::groups::list_groups::ListGroupOperation;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::user::id::UserId;
    use aruna_p2p::NetHandle;
    use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_scheduler::TaskHandle;
    use aruna_storage::storage;
    use ulid::Ulid;

    #[tokio::test]
    pub async fn test_list_group() {
        let storage_handle = storage::memory::MemoryStorage::open();
        let net_handle = NetHandle::new(
            NetConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                discovery_method: DiscoveryMethod::None,
                relay_method: RelayMethod::None,
                ..NetConfig::default()
            },
            storage_handle.clone(),
        )
        .await
        .unwrap();
        let task_handle = TaskHandle::new();

        let context = DriverContext {
            storage_handle,
            blob_handle: None,
            net_handle: Some(net_handle.clone()),
            graph_handle: None,
            task_handle: Some(task_handle),
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        };

        let mut groups = Vec::new();
        for i in 0..100 {
            let group_config = CreateGroupConfig {
                actor: Actor {
                    user_id: UserId::local(
                        Ulid::generate(),
                        aruna_core::structs::identity::realm::RealmId([0u8; 32]),
                    ),
                    realm_id: aruna_core::structs::identity::realm::RealmId([0u8; 32]),
                    node_id: iroh::SecretKey::from_bytes(&[1u8; 32]).public(),
                },
                display_name: format!("Test group {i}"),
                owner_cap: None,
            };
            let group_operation = CreateGroupOperation::new(group_config.clone());
            let create_result = drive(group_operation, &context).await.unwrap();
            groups.push(create_result.0);
        }

        let list_operation = ListGroupOperation::new();
        let mut list_result = drive(list_operation, &context).await.unwrap();
        list_result.sort_by_key(|a| a.group_id);
        groups.sort_by_key(|a| a.group_id);

        assert_eq!(list_result, groups);

        net_handle.shutdown().await;
    }
}

#[cfg(test)]
mod pure_tests {
    use super::MemberGroupsOperation;
    use aruna_core::calls::{IoCall, IoResult, Next};
    use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE};
    use aruna_core::operation::Operation;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::types::{Key, Value};
    use aruna_core::user::id::UserId;
    use std::collections::HashSet;
    use ulid::Ulid;

    fn realm() -> RealmId {
        RealmId::from_bytes([2u8; 32])
    }

    fn user(seed: u8) -> UserId {
        UserId::local(Ulid::from_bytes([seed; 16]), realm())
    }

    fn actor() -> Actor {
        Actor {
            node_id: iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
            user_id: user(9),
            realm_id: realm(),
        }
    }

    /// A group whose admin role is assigned to `owner` only.
    fn group(seed: u8, owner: UserId) -> (Group, GroupAuthorizationDocument) {
        let group_id = Ulid::from_bytes([seed; 16]);
        let group = Group {
            display_name: format!("group {seed}"),
            group_id,
            realm_id: realm(),
            roles: HashSet::new(),
            owner,
        };
        let authorization = GroupAuthorizationDocument::default_group_doc(owner, realm(), group_id);
        (group, authorization)
    }

    fn key(group: &Group) -> Key {
        Key::from(group.group_id.to_bytes())
    }

    fn row(group: &Group) -> (Key, Value) {
        (key(group), group.to_bytes(&actor()).unwrap().into())
    }

    fn document(authorization: &GroupAuthorizationDocument) -> Option<Value> {
        Some(authorization.to_bytes(&actor()).unwrap().into())
    }

    fn page(after: Option<Key>) -> Next<Vec<(Group, GroupAuthorizationDocument)>> {
        Next::Call(IoCall::Page {
            space: GROUP_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: 2,
        })
    }

    #[test]
    fn finds_later_membership() {
        // The caller's only group sorts after a full first page of other groups.
        let caller = user(7);
        let (first, first_auth) = group(2, user(3));
        let (second, second_auth) = group(4, user(5));
        let (member, member_auth) = group(6, caller);
        let mut operation = MemberGroupsOperation::with_page(caller, 2);
        assert_eq!(operation.first(), Ok(page(None)));

        let rows = vec![row(&first), row(&second)];
        let next = operation.next(IoResult::Page {
            rows,
            next: Some(key(&second)),
        });
        let reads = vec![(AUTH_KEYSPACE, key(&first)), (AUTH_KEYSPACE, key(&second))];
        assert_eq!(next, Ok(Next::Call(IoCall::Read(reads))));
        let values = vec![document(&first_auth), document(&second_auth)];
        assert_eq!(
            operation.next(IoResult::Values(values)),
            Ok(page(Some(key(&second))))
        );

        let next = operation.next(IoResult::Page {
            rows: vec![row(&member)],
            next: None,
        });
        let reads = vec![(AUTH_KEYSPACE, key(&member))];
        assert_eq!(next, Ok(Next::Call(IoCall::Read(reads))));
        let values = vec![document(&member_auth)];
        assert_eq!(
            operation.next(IoResult::Values(values)),
            Ok(Next::Done(vec![(member, member_auth)]))
        );
    }
}
