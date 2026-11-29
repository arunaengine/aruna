//! Enforces the realm and node feature policy as a reusable sans-IO operation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::features::{Feature, Resolved, Scope, resolve};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::GroupId;
use thiserror::Error;

use crate::document_repository::{GetConfigError, GetConfigOperation};

/// Why a feature gate refused or could not evaluate a request.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum FeatureGateError {
    #[error("feature `{0:?}` is disabled")]
    FeatureOff(Feature, Resolved),
    #[error("the realm feature policy cannot be read: {0}")]
    PolicyUnavailable(String),
}

impl From<IoError> for FeatureGateError {
    fn from(error: IoError) -> Self {
        Self::PolicyUnavailable(error.to_string())
    }
}

/// Checks that `feature` is enabled for `realm_id`, optional `group_id` and node-local
/// `disabled_features`. Fails closed if disabled or if the realm config cannot be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequireFeatureOperation {
    realm_id: RealmId,
    group_id: Option<GroupId>,
    feature: Feature,
    disabled_features: BTreeSet<Feature>,
    done: bool,
}

impl RequireFeatureOperation {
    pub fn new(
        realm_id: RealmId,
        group_id: Option<GroupId>,
        feature: Feature,
        disabled_features: BTreeSet<Feature>,
    ) -> Self {
        Self {
            realm_id,
            group_id,
            feature,
            disabled_features,
            done: false,
        }
    }
}

impl Operation for RequireFeatureOperation {
    type Output = ();
    type Error = FeatureGateError;

    fn first(&mut self) -> Result<Next<()>, FeatureGateError> {
        if self.disabled_features.contains(&self.feature) {
            self.done = true;
            return Err(FeatureGateError::FeatureOff(
                self.feature,
                Resolved {
                    on: false,
                    scope: Scope::Node,
                    dependency: None,
                },
            ));
        }
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.realm_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, FeatureGateError> {
        if self.done {
            return Err(FeatureGateError::PolicyUnavailable(
                "unexpected result after feature gate completed".into(),
            ));
        }
        self.done = true;
        let config = result
            .child::<RealmConfigDocument, GetConfigError>()?
            .map_err(|error| FeatureGateError::PolicyUnavailable(error.to_string()))?;
        let resolved = resolve(
            &config,
            &self.disabled_features,
            self.feature,
            self.group_id.as_ref(),
        );
        match resolved.on {
            true => Ok(Next::Done(())),
            false => Err(FeatureGateError::FeatureOff(self.feature, resolved)),
        }
    }

    fn expected_error(error: &FeatureGateError) -> bool {
        matches!(error, FeatureGateError::FeatureOff(_, _))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::identity::features::FeatureMode;
    use std::collections::BTreeMap;
    use ulid::Ulid;

    fn realm() -> RealmId {
        RealmId::from_bytes([7; 32])
    }

    fn config(features: BTreeMap<Feature, FeatureMode>) -> RealmConfigDocument {
        let mut doc = RealmConfigDocument::new(realm(), Vec::new(), 3);
        doc.features = features;
        doc
    }

    #[test]
    fn node_off_refuses() {
        let disabled = BTreeSet::from([Feature::Workflows]);
        let mut op = RequireFeatureOperation::new(realm(), None, Feature::Workflows, disabled);
        assert_eq!(
            op.first(),
            Err(FeatureGateError::FeatureOff(
                Feature::Workflows,
                Resolved {
                    on: false,
                    scope: Scope::Node,
                    dependency: None,
                }
            ))
        );
    }

    #[test]
    fn missing_config_refuses() {
        let mut op =
            RequireFeatureOperation::new(realm(), None, Feature::Workflows, BTreeSet::new());
        assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));
        let outcome = IoResult::Child(ChildOutcome::new(
            Err::<RealmConfigDocument, GetConfigError>(GetConfigError::DocumentNotFound),
        ));
        assert!(matches!(
            op.next(outcome),
            Err(FeatureGateError::PolicyUnavailable(_))
        ));
    }

    #[test]
    fn respects_group_override() {
        let group = Ulid::from_bytes([9; 16]);
        let other = Ulid::from_bytes([10; 16]);
        let mut map = BTreeMap::new();
        map.insert(
            Feature::Applets,
            FeatureMode::Scoped {
                default: false,
                groups: BTreeMap::from([(group, true)]),
            },
        );
        let doc = config(map);

        let mut allowed =
            RequireFeatureOperation::new(realm(), Some(group), Feature::Applets, BTreeSet::new());
        assert!(matches!(allowed.first(), Ok(Next::Call(_))));
        let res = IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(doc.clone())));
        assert_eq!(allowed.next(res), Ok(Next::Done(())));
        assert!(matches!(
            allowed.next(IoResult::Done),
            Err(FeatureGateError::PolicyUnavailable(_))
        ));
        assert!(RequireFeatureOperation::expected_error(
            &FeatureGateError::FeatureOff(
                Feature::Applets,
                Resolved {
                    on: false,
                    scope: Scope::Realm,
                    dependency: None,
                }
            )
        ));
        assert!(!RequireFeatureOperation::expected_error(
            &FeatureGateError::PolicyUnavailable("down".into())
        ));

        let mut denied =
            RequireFeatureOperation::new(realm(), Some(other), Feature::Applets, BTreeSet::new());
        assert!(matches!(denied.first(), Ok(Next::Call(_))));
        let res = IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(doc)));
        assert_eq!(
            denied.next(res),
            Err(FeatureGateError::FeatureOff(
                Feature::Applets,
                Resolved {
                    on: false,
                    scope: Scope::Realm,
                    dependency: None,
                }
            ))
        );
    }
}
