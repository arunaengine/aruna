//! Holds the in-memory credentials of running query workers: minted per worker, never stored,
//! and accepted only by the loopback S3 listener.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use aruna_core::query::{QUERY_KEY_PREFIX, QueryCredential, QueryCredentialRegistrar, QueryGrant};
use ulid::Ulid;
use zeroize::Zeroizing;

struct QueryKey {
    secret: Zeroizing<String>,
    grant: QueryGrant,
}

/// The query credentials of this node, shared by the registrar and the loopback S3 listener.
#[derive(Clone, Default)]
pub struct QueryKeys {
    keys: Arc<Mutex<HashMap<String, QueryKey>>>,
}

impl QueryKeys {
    pub fn is_query_key(access_key: &str) -> bool {
        access_key.starts_with(QUERY_KEY_PREFIX)
    }

    /// The signing secret of a live key.
    pub(crate) fn secret(&self, access_key: &str) -> Option<Zeroizing<String>> {
        let keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        keys.get(access_key).map(|key| key.secret.clone())
    }

    /// The grant of a live key.
    pub(crate) fn grant(&self, access_key: &str) -> Option<QueryGrant> {
        let keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        keys.get(access_key).map(|key| key.grant.clone())
    }

    /// How many query credentials are live; each running worker holds one.
    pub fn live_count(&self) -> usize {
        self.keys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

impl QueryCredentialRegistrar for QueryKeys {
    fn register(&self, grant: QueryGrant) -> QueryCredential {
        let access_key = format!("{QUERY_KEY_PREFIX}{}", Ulid::generate());
        let secret = hex::encode(rand::random::<[u8; 30]>());
        let key = QueryKey {
            secret: Zeroizing::new(secret.clone()),
            grant,
        };
        let mut keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        keys.insert(access_key.clone(), key);
        QueryCredential { access_key, secret }
    }

    fn revoke(&self, access_key: &str) {
        let mut keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        keys.remove(access_key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::user::id::UserId;

    #[test]
    fn revoked_keys_vanish() {
        let keys = QueryKeys::default();
        let realm = RealmId::from_bytes([1; 32]);
        let grant = QueryGrant {
            auth: AuthContext::new(UserId::nil(realm), realm),
            reads: Vec::new(),
            write: None,
            expires_at_ms: 1,
            issued_at_ms: 0,
            node_owned: false,
        };

        let credential = keys.register(grant.clone());

        assert!(QueryKeys::is_query_key(&credential.access_key));
        assert!(
            credential
                .access_key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric())
        );
        assert_eq!(
            keys.secret(&credential.access_key).as_deref(),
            Some(&credential.secret)
        );
        assert_eq!(keys.grant(&credential.access_key), Some(grant));
        keys.revoke(&credential.access_key);
        assert!(keys.secret(&credential.access_key).is_none());
        assert_eq!(keys.live_count(), 0);
    }
}
