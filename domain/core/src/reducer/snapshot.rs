//! Keeps one distributed bucket's highest valid snapshot from its bound publisher. Distribution
//! events bypass event-id deduplication, so no per-event history grows with them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{AdminApplyStatus, AdminAttributeVersion, AdminDocumentError, AdminDocumentState};
use crate::admin_documents::{
    AdminDocumentDot, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
};
use crate::structs::identity::realm::RealmId;
use crate::structs::storage::distribution::snapshot::{
    DistributionView, Installed, SignedSnapshot, forked, install,
};
use crate::structs::storage::distribution::validate::DistributionError;
use std::collections::BTreeMap;
use ulid::Ulid;

pub(super) const VIEW_PATH: &str = "distribution.view";

impl AdminDocumentState {
    /// Applies a distribution event without touching the clock or the applied event ids.
    pub(super) fn apply_set(
        &mut self,
        event: &AdminDocumentEvent,
        realm_id: &RealmId,
        set_id: &Ulid,
    ) -> Result<AdminApplyStatus, AdminDocumentError> {
        match &event.op {
            AdminDocumentOperation::DistributionPublished { snapshot } => {
                self.install_snapshot(event, *realm_id, *set_id, snapshot)
            }
            _ => Err(AdminDocumentError::UnsupportedTarget),
        }
    }

    fn install_snapshot(
        &mut self,
        event: &AdminDocumentEvent,
        realm_id: RealmId,
        set_id: Ulid,
        signed: &SignedSnapshot,
    ) -> Result<AdminApplyStatus, AdminDocumentError> {
        let snapshot = &signed.snapshot;
        if snapshot.set_id() != set_id {
            return Err(DistributionError::SetMismatch(snapshot.set_id()).into());
        }
        // K1: only the publisher bound into the set id publishes its revisions.
        if event.origin_node_id != snapshot.root.publisher {
            return Err(DistributionError::NotPublisher.into());
        }
        signed.verify(realm_id)?;
        match install(self.distribution_view().as_ref(), signed.clone())? {
            Installed::Changed(view) => {
                let value = hex::encode(view.to_bytes().map_err(|_| DistributionError::TooLarge)?);
                let version = AdminAttributeVersion {
                    value: Some(value),
                    dot: event.dot(),
                };
                self.user_subject_ids.insert(VIEW_PATH.to_string(), version);
                Ok(AdminApplyStatus::Applied)
            }
            Installed::Unchanged => Ok(AdminApplyStatus::Duplicate),
        }
    }

    /// Keeps a parked fork as equivocation evidence, also when a newer head was installed
    /// meanwhile: two snapshots that fork prove the publisher equivocated, whatever came after.
    pub fn keep_equivocation(
        &mut self,
        head: &AdminDocumentEvent,
        conflict: &AdminDocumentEvent,
    ) -> Result<AdminApplyStatus, AdminDocumentError> {
        let (
            AdminDocumentOperation::DistributionPublished { snapshot: first },
            AdminDocumentOperation::DistributionPublished { snapshot: second },
            AdminDocumentTarget::Distribution { realm_id, .. },
        ) = (&head.op, &conflict.op, &self.target)
        else {
            return Err(AdminDocumentError::UnsupportedTarget);
        };
        let Some(mut view) = self.distribution_view() else {
            return Ok(AdminApplyStatus::Duplicate);
        };
        for (event, signed) in [(head, first), (conflict, second)] {
            if event.origin_node_id != signed.snapshot.root.publisher {
                return Err(DistributionError::NotPublisher.into());
            }
            if signed.snapshot.root != view.head.snapshot.root {
                return Err(DistributionError::ForeignSet(signed.snapshot.set_id()).into());
            }
            signed.verify(*realm_id)?;
        }
        if view.conflicted() || !forked(&first.snapshot, &second.snapshot) {
            return Ok(AdminApplyStatus::Duplicate);
        }
        view.conflict = Some((**second).clone());
        let value = hex::encode(view.to_bytes().map_err(|_| DistributionError::TooLarge)?);
        let version = AdminAttributeVersion {
            value: Some(value),
            dot: conflict.dot(),
        };
        self.user_subject_ids.insert(VIEW_PATH.to_string(), version);
        Ok(AdminApplyStatus::Applied)
    }

    /// Keeps the highest snapshot of `states`, or two that contradict each other. They come in the
    /// order of their numbers, so the order of the states does not matter.
    pub(super) fn join_views(&mut self, states: &[Self]) {
        let mut found = BTreeMap::new();
        let views = states.iter().filter_map(|state| {
            let version = state.user_subject_ids.get(VIEW_PATH)?;
            Some((state.distribution_view()?, version.dot))
        });
        // A contradiction that one node recorded stays, whatever number the others have reached.
        let kept = views.clone().filter(|(view, _)| view.conflicted());
        let mut joined: Option<(DistributionView, AdminDocumentDot)> =
            kept.min_by_key(|(_, dot)| *dot);
        for (view, dot) in views {
            for signed in std::iter::once(view.head).chain(view.conflict) {
                let key = (signed.snapshot.number, signed.snapshot.digest());
                found.entry(key).or_insert((signed, dot));
            }
        }
        for (signed, dot) in found.into_values() {
            let view = joined.as_ref().map(|(view, _)| view);
            if let Ok(Installed::Changed(view)) = install(view, signed) {
                joined = Some((*view, dot));
            }
        }
        if let Some((view, dot)) = joined
            && let Ok(bytes) = view.to_bytes()
        {
            let value = Some(hex::encode(bytes));
            let version = AdminAttributeVersion { value, dot };
            self.user_subject_ids.insert(VIEW_PATH.to_string(), version);
        }
    }

    /// The highest valid snapshot of a distribution target and any equivocation evidence.
    pub fn distribution_view(&self) -> Option<DistributionView> {
        if !matches!(&self.target, AdminDocumentTarget::Distribution { .. }) {
            return None;
        }
        let value = self.user_subject_ids.get(VIEW_PATH)?.value.as_deref()?;
        DistributionView::from_bytes(&hex::decode(value).ok()?).ok()
    }
}
