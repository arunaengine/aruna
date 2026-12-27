//! Lists the current writes under a prefix that the recipient may read, grouped by their epoch.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{KeyError, KeyOperation, KeyResult, KeyTurn, State};
use aruna_core::calls::{IoCall, Next};
use aruna_core::keyspaces::{ABE_ENVELOPE_KEYSPACE, ABE_VERSION_KEYSPACE, BLOB_HEAD_KEYSPACE};
use aruna_core::rows::StagedCall;
use aruna_core::structs::storage::abe::{AbeError, ObjectEnvelope};
use aruna_core::structs::storage::abe_access::{KeyScope, MAX_WRITES};
use aruna_core::structs::storage::blob::{BlobHeadKey, CurrentVersionPointer, VersionKey};
use aruna_core::types::{Key, PageRows, Value};
use std::collections::BTreeMap;
use ulid::Ulid;

/// Current objects one page of an enumeration scans under its prefix.
const HEADS: usize = 1024;

impl KeyOperation {
    /// Scans the current objects under `prefix` outside the transaction: a later write is never
    /// covered, so it need not conflict.
    pub(super) fn list_heads(&mut self, prefix: &str) -> KeyTurn {
        let Ok(start) = BlobHeadKey::object_prefix(&self.bucket, prefix) else {
            return self.fail(AbeError::Scope);
        };
        self.listed.clear();
        self.pending.clear();
        self.head_next = None;
        self.scan_heads(start.into(), None)
    }

    fn scan_heads(&mut self, prefix: Key, after: Option<Key>) -> KeyTurn {
        self.state = State::Heads;
        self.heads = prefix.clone();
        let scan = IoCall::Page {
            space: BLOB_HEAD_KEYSPACE,
            prefix,
            after,
            limit: HEADS,
        };
        Ok(Next::Call(StagedCall::Outside(scan).into_call()))
    }

    /// Keeps readable heads on this page and looks up their envelopes before counting them.
    pub(super) fn heads_read(&mut self, (values, next): PageRows) -> KeyTurn {
        let mut heads = Vec::new();
        for (row, value) in values {
            let head = BlobHeadKey::from_bytes(&row);
            let (Ok(head), Ok(pointer)) = (head, CurrentVersionPointer::from_bytes(&value)) else {
                return self.fail(KeyError::Storage);
            };
            heads.push((head.key, pointer.version_id));
        }
        let keys: Vec<&str> = heads.iter().map(|(key, _)| key.as_str()).collect();
        let readable = match self.readable(&keys) {
            Ok(readable) => readable,
            Err(error) => return self.fail(error),
        };
        self.head_next = next;
        self.pending = (heads.into_iter().zip(readable))
            .filter_map(|(head, ok)| ok.then_some(head))
            .collect();
        if self.pending.is_empty() {
            return self.next_heads();
        }
        let mut reads = Vec::new();
        for (key, version) in &self.pending {
            match VersionKey::new(&self.bucket, key, *version).to_bytes() {
                Ok(row) => reads.push((ABE_VERSION_KEYSPACE, row.into())),
                Err(_) => return self.fail(KeyError::Storage),
            }
        }
        self.state = State::Writes;
        self.batch(reads)
    }

    /// Keeps only versions with an envelope, then checks the bound before the next head page.
    pub(super) fn writes_read(&mut self, values: Vec<Option<Value>>) -> KeyTurn {
        for ((key, _), id) in std::mem::take(&mut self.pending).into_iter().zip(values) {
            if let Some(id) = id.and_then(|id| <[u8; 16]>::try_from(id.as_ref()).ok()) {
                self.listed.push((key, Ulid::from_bytes(id)));
            }
        }
        if self.listed.len() > MAX_WRITES {
            return self.fail(KeyError::Bound(self.listed.len() - MAX_WRITES));
        }
        self.next_heads()
    }

    fn next_heads(&mut self) -> KeyTurn {
        if let Some(after) = self.head_next.take() {
            return self.scan_heads(self.heads.clone(), Some(after));
        }
        let reads = (self.listed.iter())
            .map(|(_, id)| (ABE_ENVELOPE_KEYSPACE, id.to_bytes().to_vec().into()))
            .collect();
        self.state = State::Envelopes;
        self.batch(reads)
    }

    /// Groups the writes of the current parameters by their envelope epoch, one scope each.
    pub(super) fn envelopes_read(&mut self, values: Vec<Option<Value>>) -> KeyTurn {
        let Some(parameters) = self.snapshot.as_ref().map(|s| s.parameters.clone()) else {
            return self.fail(KeyError::Missing);
        };
        let mut groups: BTreeMap<u64, Vec<(String, Ulid)>> = BTreeMap::new();
        for ((key, id), value) in std::mem::take(&mut self.listed).into_iter().zip(values) {
            let Some(Ok(envelope)) = value.map(|v| ObjectEnvelope::from_bytes(&v)) else {
                continue;
            };
            let context = &envelope.context;
            if context.object_key == key
                && context.write_id == id
                && context.parameters == parameters
            {
                groups.entry(context.epoch).or_default().push((key, id));
            }
        }
        for (epoch, writes) in groups {
            self.groups.push(epoch);
            self.scopes.push(KeyScope::Writes(writes));
        }
        if self.scopes.is_empty() {
            self.result = Some(KeyResult::Opened(Vec::new()));
            return self.flush();
        }
        self.read_keys()
    }

    fn batch(&mut self, reads: Vec<(&'static str, Key)>) -> KeyTurn {
        if reads.is_empty() {
            return self.envelopes_read(Vec::new());
        }
        Ok(Next::Call(
            StagedCall::Outside(IoCall::Read(reads)).into_call(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::super::{KeyAction, snapshot};
    use super::*;
    use crate::auth::permission_rules::{CollectedRole, PermissionRules};
    use aruna_core::calls::IoResult;
    use aruna_core::compute::SecretBytes;
    use aruna_core::effects::{BlobEffect, Effect, StorageEffect};
    use aruna_core::keyspaces::ABE_GRANT_KEYSPACE;
    use aruna_core::operation::{Operation, TransactionMode};
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};

    use aruna_core::structs::identity::auth::{AuthContext, Permission, Role};
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::identity::user::vault::UserKeyRecord;
    use aruna_core::structs::storage::abe::{EnvelopePlan, create_envelope, create_parameters};
    use aruna_core::structs::storage::abe_access::{GrantContext, KeyGrant, KeyIssuer, KeyRequest};
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::encryption::BucketKeyRef;
    use snapshot::Snapshot;

    /// A writes run for foo/ that reads foo/ but not foo/private/, with a CEL deny on foo/tmp/x.
    fn listing() -> KeyOperation {
        let realm_id = RealmId([1; 32]);
        let user = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
        let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let auth = AuthContext {
            user_id: user,
            realm_id,
            path_restrictions: None,
            session: None,
        };
        let action = KeyAction::Writes("foo/".into());
        let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 1);
        let group_id = Ulid::from_bytes([8; 16]);
        let root = aruna_core::structs::storage::blob::bucket_permission_path(
            realm_id, group_id, node, "bucket",
        );
        let role = CollectedRole {
            role: Role {
                role_id: Ulid::from_bytes([2; 16]),
                name: "reader".into(),
                permissions: [
                    (format!("{root}/foo/**"), Permission::READ),
                    (format!("{root}/foo/private/**"), Permission::DENY),
                ]
                .into(),
                assigned_users: [user].into(),
            },
            direct: true,
            public: false,
        };
        let deny = RequestPolicy {
            policy_id: Ulid::from_bytes([9; 16]),
            name: "no-tmp".into(),
            kind: PolicyKind::Deny,
            when: None,
            expression: "path.endsWith('/foo/tmp/x')".into(),
            enabled: true,
        };
        let secret = SecretBytes::new(vec![9; 32]);
        let key = BucketKeyRef::new(Ulid::from_bytes([4; 16]), 1);
        operation.info = Some(BucketInfo {
            group_id,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: user,
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Default::default(),
            distribution: None,
        });
        operation.snapshot = Some(Snapshot {
            parameters: create_parameters(&secret, realm_id, node, key).unwrap(),
            epoch: 3,
            revisions: Vec::new(),
            rules: PermissionRules::from_roles(vec![role], None).unwrap(),
            holder: false,
            holders: Default::default(),
            policies: true,
            due: false,
            checks: [Vec::new(), vec![deny]],
        });
        operation.state = State::Heads;
        operation
    }

    fn head(key: &str, version: u8) -> (Key, Value) {
        let row = BlobHeadKey::new("bucket", key).to_bytes().unwrap();
        let pointer = CurrentVersionPointer::new(Ulid::from_bytes([version; 16]));
        (row.into(), pointer.to_bytes().unwrap().into())
    }

    /// The rows one read outside the transaction asks for.
    fn read_keys(turn: KeyTurn) -> usize {
        let Ok(Next::Call(IoCall::Child(mut child))) = turn else {
            panic!("one outside read");
        };
        match child.start().as_slice() {
            [
                Effect::Storage(StorageEffect::BatchRead {
                    reads,
                    txn_id: None,
                }),
            ] => reads.len(),
            other => panic!("one batch read: {other:?}"),
        }
    }

    #[test]
    fn lists_readable_writes() {
        // DENY and the CEL policy drop their files; a file without an envelope drops out too.
        let mut operation = listing();
        let heads = ["foo/a", "foo/private/s", "foo/c", "foo/tmp/x"];
        let values = (heads.iter().enumerate())
            .map(|(index, key)| head(key, index as u8 + 1))
            .collect();
        let turn = operation.next(IoResult::Page {
            rows: values,
            next: None,
        });
        assert_eq!(read_keys(turn), 2);
        let write = Ulid::from_bytes([11; 16]);
        let values = vec![Some(write.to_bytes().to_vec().into()), None];
        assert_eq!(read_keys(operation.next(IoResult::Values(values))), 1);
        let parameters = operation.snapshot.as_ref().unwrap().parameters.clone();
        let plan = EnvelopePlan {
            parameters,
            epoch: 2,
            write_id: write,
            object_key: "foo/a".into(),
            bucket_public: [3; 32],
        };
        let (envelope, _) =
            create_envelope(plan, &mut aruna_core::key_seal::SeedRng::new(&[7; 32])).unwrap();
        let values = vec![Some(envelope.to_bytes().unwrap().into())];
        operation.next(IoResult::Values(values)).unwrap();
        // One scope of the write's own epoch waits for the recipient's keys.
        assert_eq!(operation.state, State::Keys);
        let scope = KeyScope::Writes(vec![("foo/a".into(), write)]);
        assert_eq!(
            (operation.scopes.clone(), operation.groups.clone()),
            (vec![scope], vec![2])
        );
    }

    // Files that the recipient may not read do not count, however many come first.
    #[test]
    fn scans_every_page() {
        let mut operation = listing();
        operation.heads = Key::from(b"bucket".to_vec());
        let hidden = (0..HEADS).map(|index| head(&format!("foo/private/{index:04}"), 1));
        let page = IoResult::Page {
            rows: hidden.collect(),
            next: Some(Key::from(b"after".to_vec())),
        };
        let Ok(Next::Call(IoCall::Child(mut scan))) = operation.next(page) else {
            panic!("the next page");
        };
        let start = scan.start();
        assert!(matches!(
            start.as_slice(),
            [Effect::Storage(StorageEffect::Iter { prefix: Some(prefix), start: Some(_), .. })]
                if prefix.as_ref() == b"bucket"
        ));
        let turn = operation.next(IoResult::Page {
            rows: vec![head("foo/z", 2)],
            next: None,
        });
        assert_eq!(read_keys(turn), 1);
    }

    #[test]
    fn bound_refused() {
        let mut operation = listing();
        let values = (0..=MAX_WRITES)
            .map(|index| head(&format!("foo/{index}"), index as u8 + 1))
            .collect();
        let turn = operation.next(IoResult::Page {
            rows: values,
            next: None,
        });
        assert_eq!(read_keys(turn), MAX_WRITES + 1);
        let ids = (0..=MAX_WRITES)
            .map(|index| {
                Some(
                    Ulid::from_bytes([index as u8 + 1; 16])
                        .to_bytes()
                        .to_vec()
                        .into(),
                )
            })
            .collect();
        assert_eq!(
            operation.next(IoResult::Values(ids)),
            Err(KeyError::Bound(1))
        );
    }

    #[test]
    fn unencrypted_heads_uncounted() {
        // Deleted and plain files have no ABE version row, so they never fill MAX_WRITES.
        let mut operation = listing();
        operation.heads = Key::from(b"bucket".to_vec());
        let values = (0..=MAX_WRITES)
            .map(|index| head(&format!("foo/{index}"), index as u8 + 1))
            .collect();
        let turn = operation.next(IoResult::Page {
            rows: values,
            next: Some(Key::from(b"after".to_vec())),
        });
        assert_eq!(read_keys(turn), MAX_WRITES + 1);
        let first = Ulid::from_bytes([11; 16]);
        let mut ids = vec![None; MAX_WRITES + 1];
        ids[0] = Some(first.to_bytes().to_vec().into());
        let next_page = operation.next(IoResult::Values(ids));
        assert!(matches!(next_page, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(operation.state, State::Heads);

        let turn = operation.next(IoResult::Page {
            rows: vec![head("foo/z", 2)],
            next: None,
        });
        assert_eq!(read_keys(turn), 1);
        let second = Ulid::from_bytes([12; 16]);
        let envelopes = operation.next(IoResult::Values(vec![Some(
            second.to_bytes().to_vec().into(),
        )]));
        assert_eq!(read_keys(envelopes), 2);
        assert_eq!(operation.state, State::Envelopes);
    }

    #[test]
    fn scopes_rechecked() {
        // A write that is no longer readable fails the whole grant; a partly readable subtree
        // points to enumeration, an unreadable one is refused.
        let operation = listing();
        let id = Ulid::from_bytes([1; 16]);
        let denied = KeyScope::Writes(vec![("foo/a".into(), id), ("foo/tmp/x".into(), id)]);
        assert_eq!(operation.scope_allowed(&denied), Err(KeyError::Denied));
        let fine = KeyScope::Writes(vec![("foo/a".into(), id)]);
        assert_eq!(operation.scope_allowed(&fine), Ok(()));
        let mut continuing = listing();
        continuing.snapshot.as_mut().unwrap().policies = false;
        let scope = KeyScope::Subtree("foo/".into());
        assert_eq!(
            continuing.scope_allowed(&scope),
            Err(AbeError::Scope.into())
        );
        let scope = KeyScope::Subtree("bar/".into());
        assert_eq!(continuing.scope_allowed(&scope), Err(KeyError::Denied));
    }

    #[test]
    fn session_policy_checked() {
        // The caller's own session is evaluated; a holder publishing later cannot evaluate it.
        use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
        let session = RequestPolicy {
            policy_id: Ulid::from_bytes([10; 16]),
            name: "no-assistant".into(),
            kind: PolicyKind::Deny,
            when: None,
            expression: "permission == 'read' && request.session.kind == 'assistant'".into(),
            enabled: true,
        };
        let id = Ulid::from_bytes([1; 16]);
        let scope = KeyScope::Writes(vec![("foo/a".into(), id)]);
        let mut operation = listing();
        operation.snapshot.as_mut().unwrap().checks[1].push(session);
        assert_eq!(operation.scope_allowed(&scope), Ok(()));
        operation.auth.session = Some(SessionRef {
            sid: Ulid::from_bytes([12; 16]).to_string(),
            kind: SessionKind::Assistant,
            name: None,
            via: None,
        });
        assert_eq!(operation.scope_allowed(&scope), Err(KeyError::Denied));
        let recipient = operation.auth.user_id;
        let parameters = operation.snapshot.as_ref().unwrap().parameters.clone();
        let request = KeyRequest {
            request_id: id,
            requesting_user: recipient,
            recipient_user: recipient,
            recipient_record: Some(id),
            recipient_public: Some([1; 32]),
            recipient_fingerprint: Some([2; 32]),
            bucket: "bucket".into(),
            parameters,
            scope: scope.clone(),
            epochs: vec![3],
            credential_id: None,
            restrictions: None,
            revisions: Vec::new(),
            created_at_ms: 0,
        };
        let issuer = KeyIssuer::User(recipient);
        let grant = KeyGrant {
            context: GrantContext { request, issuer },
            enc: [0; 32],
            ciphertext: vec![0; 16],
        };
        operation.action = KeyAction::Publish(grant);
        operation.auth.session = None;
        assert_eq!(operation.scope_allowed(&scope), Err(KeyError::Session));
    }

    /// A listing run whose assistant session may not read foo/a, and a human request for foo/a.
    fn assistant(action: KeyAction) -> (KeyOperation, KeyRequest) {
        use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
        let policy = RequestPolicy {
            policy_id: Ulid::from_bytes([10; 16]),
            name: "no-assistant".into(),
            kind: PolicyKind::Deny,
            when: None,
            expression: "request.session.kind == 'assistant' && path.endsWith('/foo/a')".into(),
            enabled: true,
        };
        let mut operation = listing();
        operation.action = action;
        operation.state = State::Records;
        operation.snapshot.as_mut().unwrap().checks[1].push(policy);
        operation.auth.session = Some(SessionRef {
            sid: Ulid::from_bytes([12; 16]).to_string(),
            kind: SessionKind::Assistant,
            name: None,
            via: None,
        });
        let user = operation.auth.user_id;
        let record = UserKeyRecord {
            realm_id: user.realm_id,
            user_id: user,
            record_id: Ulid::from_bytes([14; 16]),
            key_id: "slot".into(),
            public_key: [1; 32],
            fingerprint: [2; 32],
            has_recovery: false,
            node_id: operation.node,
            placement: aruna_core::structs::placement::record::PlacementRef::NIL,
            created_at_ms: 1,
            signature: None,
        };
        let request = KeyRequest {
            request_id: Ulid::from_bytes([1; 16]),
            requesting_user: user,
            recipient_user: user,
            recipient_record: Some(record.record_id),
            recipient_public: Some(record.public_key),
            recipient_fingerprint: Some(record.fingerprint),
            bucket: "bucket".into(),
            parameters: operation.snapshot.as_ref().unwrap().parameters.clone(),
            scope: KeyScope::Writes(vec![("foo/a".into(), Ulid::from_bytes([11; 16]))]),
            epochs: vec![2],
            credential_id: None,
            restrictions: None,
            revisions: Vec::new(),
            created_at_ms: 0,
        };
        operation.recipient_keys = vec![record];
        (operation, request)
    }

    fn grant_row(request: &KeyRequest) -> (Key, Value) {
        let grant = KeyGrant {
            context: GrantContext {
                request: request.clone(),
                issuer: KeyIssuer::User(request.recipient_user),
            },
            enc: [0; 32],
            ciphertext: vec![0; 16],
        };
        (request.key().into(), grant.to_bytes().unwrap().into())
    }

    #[test]
    fn listing_withholds_human() {
        // The assistant does not see the human's foo/a grant, which stays; a stale grant goes.
        let (mut operation, request) = assistant(KeyAction::Grants(None));
        let mut stale = request.clone();
        stale.request_id = Ulid::from_bytes([2; 16]);
        stale.bucket = "other".into();
        let values = vec![grant_row(&request), grant_row(&stale)];
        assert_eq!(operation.transaction(), TransactionMode::ReadSnapshot);
        let page = || IoResult::Page {
            rows: values.clone(),
            next: None,
        };
        // The snapshot listing answers at once and leaves the stale grant to a write sweep.
        let turn = operation.next(page());
        let Ok(Next::Then { output, calls }) = turn else {
            panic!("the listing, then the sweep: {turn:?}");
        };
        assert_eq!(output, KeyResult::Grants(Vec::new(), None));
        assert!(matches!(calls.as_slice(), [IoCall::Child(_)]));
        assert!(operation.deletes.is_empty());
        let (mut operation, _) = assistant(KeyAction::Grants(None));
        operation.sweep = true;
        assert_eq!(operation.transaction(), TransactionMode::Write);
        let turn = operation.next(page());
        let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
            panic!("one delete batch: {turn:?}");
        };
        assert_eq!(deletes, vec![(ABE_GRANT_KEYSPACE, values[1].0.clone())]);
        assert_eq!(operation.result, Some(KeyResult::Grants(Vec::new(), None)));
        // The human session still lists it.
        let (mut operation, _) = assistant(KeyAction::Grants(None));
        operation.auth.session = None;
        let turn = operation.next(IoResult::Page {
            rows: values[..1].to_vec(),
            next: None,
        });
        let Ok(Next::Done(KeyResult::Grants(grants, None))) = turn else {
            panic!("a grant page");
        };
        assert_eq!(grants.len(), 1);
    }

    #[test]
    fn sibling_issuance_keeps() {
        // An assistant grant for foo/c keeps the human's open request and grant for foo/a.
        let (mut operation, request) = assistant(KeyAction::Writes("foo/".into()));
        let scope = KeyScope::Writes(vec![("foo/c".into(), Ulid::from_bytes([13; 16]))]);
        operation.scopes = vec![scope];
        operation.groups = vec![2];
        let open = (request.key().into(), request.to_bytes().unwrap().into());
        let turn = operation.next(IoResult::Page {
            rows: vec![open],
            next: None,
        });
        assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
        assert!(operation.deletes.is_empty());
        assert_eq!(operation.state, State::Reuse);
        let turn = operation.next(IoResult::Page {
            rows: vec![grant_row(&request)],
            next: None,
        });
        let Ok(Next::Call(IoCall::Effect(effect))) = turn else {
            panic!("an issuance");
        };
        assert!(matches!((*effect).as_blob(), Some(BlobEffect::Abe(_))));
        assert!(operation.deletes.is_empty());
    }
}
