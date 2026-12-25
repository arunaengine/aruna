//! Reads automation firings and kept events with group-scoped authorization.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::cmp::Reverse;

use aruna_core::automation::firing::{Firing, FiringState};
use aruna_core::automation::keys::{
    INDEX_ROW, firing_key, firing_prefix, index_key, kept_key, kept_prefix,
};
use aruna_core::automation::record::{Automation, KeptEvent};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{AUTOMATION_RUNS_KEYSPACE, AUTOMATIONS_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_core::types::{GroupId, Key, Value};
use ulid::Ulid;

use super::{AutomationAccessOperation, AutomationError, Need, allowed, authorize_path};

pub(crate) fn decode_ulid(bytes: &[u8]) -> Option<Ulid> {
    <[u8; 16]>::try_from(bytes).ok().map(Ulid::from_bytes)
}

#[derive(Debug, PartialEq)]
enum GetStep {
    Index,
    Access,
    Firing(Box<Automation>),
}

/// Loads one firing by `firing_id` after verifying the caller reads its automation's group.
#[derive(Debug, PartialEq)]
pub struct GetFiringOperation {
    auth: AuthContext,
    firing_id: Ulid,
    local: NodeId,
    need: Need,
    step: GetStep,
}

impl GetFiringOperation {
    pub fn new(auth: &AuthContext, firing_id: Ulid, local: NodeId) -> Self {
        Self {
            auth: auth.clone(),
            firing_id,
            local,
            need: Need::Read,
            step: GetStep::Index,
        }
    }

    /// Also answers a run of a removed automation, for a caller that only shows it.
    pub fn history(mut self) -> Self {
        self.need = Need::History;
        self
    }
}

impl Operation for GetFiringOperation {
    type Output = (Firing, Automation);
    type Error = AutomationError;

    fn first(&mut self) -> Result<Next<Self::Output>, AutomationError> {
        Ok(Next::Call(IoCall::Read(vec![(
            AUTOMATION_RUNS_KEYSPACE,
            index_key(self.firing_id),
        )])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, AutomationError> {
        match std::mem::replace(&mut self.step, GetStep::Index) {
            GetStep::Index => {
                let bytes = result.value()?.ok_or(AutomationError::NotFound)?;
                let auto_id = decode_ulid(&bytes).ok_or(AutomationError::NotFound)?;
                self.step = GetStep::Access;
                let check =
                    AutomationAccessOperation::new(&self.auth, auto_id, self.local, self.need);
                Ok(Next::Call(IoCall::child(check)))
            }
            GetStep::Access => {
                let auto = result.child::<Automation, AutomationError>()??;
                let key = firing_key(auto.automation_id, self.firing_id);
                self.step = GetStep::Firing(Box::new(auto));
                Ok(Next::Call(IoCall::Read(vec![(
                    AUTOMATION_RUNS_KEYSPACE,
                    key,
                )])))
            }
            GetStep::Firing(auto) => {
                let bytes = result.value()?.ok_or(AutomationError::NotFound)?;
                let firing = Firing::from_bytes(&bytes)?;
                Ok(Next::Done((firing, *auto)))
            }
        }
    }

    fn expected_error(error: &AutomationError) -> bool {
        matches!(
            error,
            AutomationError::NotFound | AutomationError::Forbidden
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct FiringPage {
    pub items: Vec<Firing>,
    pub next: Option<Ulid>,
}

/// Lists firings for one automation or one group, newest first, filtered by optional state. Storage
/// reads forward only, so the list goes back in windows of time, each longer than the one before,
/// and stops when the page is full.
#[derive(Debug, PartialEq)]
pub struct ListFiringsOperation {
    auth: AuthContext,
    group_id: Option<GroupId>,
    automation_id: Option<Ulid>,
    state: Option<FiringState>,
    local: NodeId,
    limit: usize,
    now_ms: u64,
    /// The window read now: from this moment up to the firing `before`.
    since_ms: u64,
    span_ms: u64,
    before: Option<Ulid>,
    step: ListStep,
    found: Vec<Firing>,
}

#[derive(Debug, PartialEq)]
enum ListStep {
    Access,
    Window,
    /// The firings that a page of the index names, and the key after which it goes on.
    Named(Option<Key>),
}

/// How far back the first window reaches.
const FIRST_SPAN_MS: u64 = 24 * 60 * 60 * 1000;

impl ListFiringsOperation {
    pub fn new(
        auth: &AuthContext,
        (group_id, automation_id): (Option<GroupId>, Option<Ulid>),
        state: Option<FiringState>,
        local: NodeId,
        after: Option<Ulid>,
        limit: usize,
    ) -> Self {
        Self {
            auth: auth.clone(),
            group_id,
            automation_id,
            state,
            local,
            limit: limit.clamp(1, 500),
            now_ms: 0,
            since_ms: 0,
            span_ms: FIRST_SPAN_MS,
            before: after,
            step: ListStep::Access,
            found: Vec::new(),
        }
    }

    /// The firings of one automation, or for a group the index of all firings of the node.
    fn page(&mut self, after: Option<Key>) -> Next<FiringPage> {
        self.step = ListStep::Window;
        let start = (self.since_ms.checked_sub(1)).map(|ms| Ulid::from_parts(ms, u128::MAX));
        let (prefix, start) = match self.automation_id {
            Some(id) => (firing_prefix(id), start.map(|start| firing_key(id, start))),
            None => (Key::from(vec![INDEX_ROW]), start.map(index_key)),
        };
        Next::Call(IoCall::Page {
            space: AUTOMATION_RUNS_KEYSPACE,
            prefix,
            after: after.or(start),
            limit: 256,
        })
    }

    /// Goes on in the window, else answers a full page or reads the window before.
    fn proceed(&mut self, after: Option<Key>) -> Next<FiringPage> {
        if after.is_some() {
            return self.page(after);
        }
        if self.found.len() <= self.limit && self.since_ms > 0 {
            self.before = Some(Ulid::from_parts(self.since_ms, 0));
            self.span_ms = self.span_ms.saturating_mul(4);
            self.since_ms = self.since_ms.saturating_sub(self.span_ms);
            return self.page(None);
        }
        let mut items = std::mem::take(&mut self.found);
        items.sort_by_key(|firing| Reverse(firing.firing_id));
        let has_more = items.len() > self.limit;
        items.truncate(self.limit);
        let cursor = has_more
            .then(|| items.last().map(|item| item.firing_id))
            .flatten();
        Next::Done(FiringPage {
            items,
            next: cursor,
        })
    }

    fn collect(&mut self, value: &Value) -> Result<(), AutomationError> {
        let firing = Firing::from_bytes(value)?;
        if self.group_id.is_none_or(|g| firing.group_id == g)
            && self.state.is_none_or(|s| firing.state == s)
        {
            self.found.push(firing);
        }
        Ok(())
    }
}

impl Operation for ListFiringsOperation {
    type Output = FiringPage;
    type Error = AutomationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<FiringPage>, AutomationError> {
        if let Some(auto_id) = self.automation_id {
            let check = AutomationAccessOperation::new(&self.auth, auto_id, self.local, Need::Read);
            return Ok(Next::Call(IoCall::child(check)));
        }
        let group = self
            .group_id
            .ok_or_else(|| AutomationError::Invalid("provide group_id or automation_id".into()))?;
        let path = group_permission_path(self.auth.realm_id, group, self.local);
        Ok(Next::Call(authorize_path(
            &self.auth,
            &path,
            Permission::READ,
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<FiringPage>, AutomationError> {
        match std::mem::replace(&mut self.step, ListStep::Window) {
            ListStep::Access => {
                if self.automation_id.is_some() {
                    let auto = result.child::<Automation, AutomationError>()??;
                    self.group_id = Some(auto.group_id);
                } else if !allowed(result)? {
                    return Err(AutomationError::NotFound);
                }
                let newest = self.before.map_or(self.now_ms, |id| id.timestamp_ms());
                self.since_ms = newest.saturating_sub(self.span_ms);
                Ok(self.page(None))
            }
            ListStep::Window => {
                let (mut rows, mut next) = result.page()?;
                let read = rows.len();
                rows.retain(|(key, _)| {
                    let id = key
                        .len()
                        .checked_sub(16)
                        .and_then(|at| decode_ulid(&key[at..]));
                    id.is_some_and(|id| self.before.is_none_or(|before| id < before))
                });
                // The rows are in the order of time, so the window ends at the first later one.
                next = next.filter(|_| rows.len() == read);
                if self.automation_id.is_some() {
                    for (_, value) in rows {
                        self.collect(&value)?;
                    }
                    return Ok(self.proceed(next));
                }
                let named = rows.iter().filter_map(|(key, value)| {
                    let id = decode_ulid(key.get(1..)?)?;
                    Some((
                        AUTOMATION_RUNS_KEYSPACE,
                        firing_key(decode_ulid(value)?, id),
                    ))
                });
                let reads = named.collect();
                self.step = ListStep::Named(next);
                Ok(Next::Call(IoCall::Read(reads)))
            }
            ListStep::Named(next) => {
                for value in result.values()?.iter().flatten() {
                    self.collect(value)?;
                }
                Ok(self.proceed(next))
            }
        }
    }

    fn expected_error(error: &AutomationError) -> bool {
        error.is_expected()
    }
}

/// Lists kept (unstarted/paused/throttled) matched events for an automation, newest first.
#[derive(Debug, PartialEq)]
pub struct ListEventsOperation {
    auth: AuthContext,
    id: Ulid,
    local: NodeId,
    limit: usize,
    paged: bool,
    after: Option<Ulid>,
    authorized: bool,
    found: Vec<KeptEvent>,
}

impl ListEventsOperation {
    pub fn new(auth: &AuthContext, id: Ulid, local: NodeId, limit: usize) -> Self {
        Self {
            auth: auth.clone(),
            id,
            local,
            limit: limit.clamp(1, 500),
            authorized: false,
            paged: false,
            after: None,
            found: Vec::new(),
        }
    }

    /// Reads one forward index page and one lookahead event.
    pub fn window(mut self, after: Option<Ulid>) -> Self {
        self.paged = true;
        self.after = after;
        self
    }

    fn page(&self, after: Option<Key>) -> Next<Vec<KeptEvent>> {
        Next::Call(IoCall::Page {
            space: AUTOMATIONS_KEYSPACE,
            prefix: kept_prefix(self.id),
            after,
            limit: if self.paged { self.limit + 1 } else { 256 },
        })
    }
}

impl Operation for ListEventsOperation {
    type Output = Vec<KeptEvent>;
    type Error = AutomationError;

    fn first(&mut self) -> Result<Next<Vec<KeptEvent>>, AutomationError> {
        let check = AutomationAccessOperation::new(&self.auth, self.id, self.local, Need::Read);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Vec<KeptEvent>>, AutomationError> {
        if !self.authorized {
            result.child::<Automation, AutomationError>()??;
            self.authorized = true;
            return Ok(self.page(self.after.map(|id| kept_key(self.id, id))));
        }
        let (rows, next) = result.page()?;
        for (_, value) in rows {
            self.found.push(KeptEvent::from_bytes(&value)?);
        }
        if self.paged {
            return Ok(Next::Done(std::mem::take(&mut self.found)));
        }
        if let Some(after) = next {
            return Ok(self.page(Some(after)));
        }
        let mut items = std::mem::take(&mut self.found);
        items.sort_by_key(|ev| Reverse(ev.event_id));
        items.truncate(self.limit);
        Ok(Next::Done(items))
    }

    fn expected_error(error: &AutomationError) -> bool {
        matches!(
            error,
            AutomationError::NotFound | AutomationError::Forbidden
        )
    }
}

#[cfg(test)]
mod tests {
    use super::super::flow_tests::Env;
    use super::*;
    use crate::automations::start::new_firing_rows;
    use aruna_core::automation::firing::TriggerPayload;
    use aruna_runner::driver::drive;
    use aruna_runner::testing::write_entries;

    const DAY: u64 = 24 * 60 * 60 * 1000;

    /// Stores a firing of `auto` that is as many `days` old, and answers its id.
    async fn store_firing(env: &Env, auto: &Automation, days: u64, state: FiringState) -> Ulid {
        let id = Ulid::from_parts(aruna_core::time::unix_timestamp_millis() - days * DAY, 1);
        let mut firing = super::super::guard_tests::manual_firing(id, auto, &auto.spec, env, 10);
        assert!(matches!(firing.trigger, TriggerPayload::Manual { .. }));
        firing.state = state;
        write_entries(&env.ctx.storage_handle, new_firing_rows(&firing).unwrap()).await;
        id
    }

    // The newest runs come first over windows of any age, for one automation and for its group,
    // each page goes on after the one before, and a rare state is found far back.
    #[tokio::test]
    async fn pages_go_back() {
        let env = Env::new().await;
        let auto = env.create_active(env.base_spec()).await;
        let mut stored = Vec::new();
        for (days, state) in [
            (0, FiringState::Succeeded),
            (3, FiringState::Succeeded),
            (4, FiringState::Succeeded),
            (400, FiringState::Succeeded),
            (4_000, FiringState::Failed),
        ] {
            stored.push(store_firing(&env, &auto, days, state).await);
        }
        let list = async |scope, state, after, limit| {
            let list = ListFiringsOperation::new(&env.owner, scope, state, env.node, after, limit);
            let page = drive(list, &env.ctx).await.unwrap();
            let ids: Vec<_> = page.items.iter().map(|item| item.firing_id).collect();
            (ids, page.next)
        };
        for scope in [(None, Some(auto.automation_id)), (Some(env.group), None)] {
            let first = list(scope, None, None, 2).await;
            assert_eq!(first, (stored[..2].to_vec(), Some(stored[1])));
            let second = list(scope, None, first.1, 2).await;
            assert_eq!(second, (stored[2..4].to_vec(), Some(stored[3])));
            let last = list(scope, None, second.1, 2).await;
            assert_eq!(last, (stored[4..].to_vec(), None));
            let failed = list(scope, Some(FiringState::Failed), None, 2).await;
            assert_eq!(failed, (stored[4..].to_vec(), None));
        }
        let other = (Some(Ulid::from_bytes([99; 16])), None);
        let list = ListFiringsOperation::new(&env.owner, other, None, env.node, None, 2);
        assert!(drive(list, &env.ctx).await.is_err());
    }

    // The first window starts a day back, so old runs are not read for a page that is full.
    #[test]
    fn first_window_short() {
        let auth = AuthContext::anonymous(aruna_core::structs::identity::realm::RealmId([1; 32]));
        let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let auto = Ulid::from_bytes([3; 16]);
        let mut list = ListFiringsOperation::new(&auth, (None, Some(auto)), None, node, None, 1);
        list.since_ms = 100 * DAY;
        let Next::Call(IoCall::Page { after, .. }) = list.page(None) else {
            panic!("the window is read");
        };
        let start = Ulid::from_parts(100 * DAY - 1, u128::MAX);
        assert_eq!(after, Some(firing_key(auto, start)));
        let Next::Call(IoCall::Page { .. }) = list.proceed(None) else {
            panic!("an empty window leads to the one before");
        };
        assert_eq!(list.since_ms, 96 * DAY);
        assert_eq!(list.before, Some(Ulid::from_parts(100 * DAY, 0)));
    }
}
