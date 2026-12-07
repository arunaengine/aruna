//! Tests backend selection by kind and the sites and settings each backend advertises.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::compute::offer::WorkerSite;
use aruna_core::compute::{
    AttemptStatus, BackendError, CancelEvidence, ExecutorKind, FenceContext, LogLimits, LogTails,
    NOBODY, ReconcileEvidence, TaskOutput, TaskSpec, TombstoneEvidence, TombstoneSpec, UserSpec,
};
use aruna_core::structs::storage::node_info::{LOCATION_LABEL_KEY, NODE_LABEL_KEY};
use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

struct StubBackend(ExecutorKind, BackendCaps);

impl StubBackend {
    fn local(kind: ExecutorKind) -> Self {
        Self(
            kind,
            BackendCaps {
                file_staging: true,
                local_site: true,
                ..BackendCaps::default()
            },
        )
    }
}

#[async_trait]
impl ExecutorBackend for StubBackend {
    fn kind(&self) -> ExecutorKind {
        self.0.clone()
    }
    fn capabilities(&self) -> BackendCaps {
        self.1.clone()
    }
    fn run_identity(&self) -> UserSpec {
        NOBODY
    }
    async fn health(&self) -> Result<(), BackendError> {
        Ok(())
    }
    async fn resolve_image(
        &self,
        image: &str,
        _cancel: &CancellationToken,
    ) -> Result<String, BackendError> {
        Ok(image.to_string())
    }
    async fn fence(&self, _context: &FenceContext) -> Result<(), BackendError> {
        Ok(())
    }
    async fn submit(
        &self,
        _context: &FenceContext,
        _spec: &TaskSpec,
        _cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        unimplemented!()
    }
    async fn stage(
        &self,
        _context: &FenceContext,
        _spec: &TaskSpec,
        _cancel: &CancellationToken,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }
    async fn unsuspend(
        &self,
        _context: &FenceContext,
        _cancel: &CancellationToken,
    ) -> Result<AttemptStatus, BackendError> {
        unimplemented!()
    }
    async fn status(&self, _context: &FenceContext) -> Result<AttemptStatus, BackendError> {
        unimplemented!()
    }
    async fn cancel(&self, _context: &FenceContext) -> Result<CancelEvidence, BackendError> {
        unimplemented!()
    }
    async fn fetch_logs(
        &self,
        _context: &FenceContext,
        _limits: &LogLimits,
    ) -> Result<LogTails, BackendError> {
        unimplemented!()
    }
    async fn fetch_output(
        &self,
        _context: &FenceContext,
        _path: &str,
    ) -> Result<TaskOutput, BackendError> {
        unimplemented!()
    }
    async fn reconcile(&self, _context: &FenceContext) -> ReconcileEvidence {
        ReconcileEvidence::Absent
    }
    async fn tombstone(
        &self,
        _context: &FenceContext,
        _spec: &TombstoneSpec,
    ) -> Result<TombstoneEvidence, BackendError> {
        unimplemented!()
    }
    async fn cleanup(&self, _context: &FenceContext) -> Result<(), BackendError> {
        Ok(())
    }
}

fn subject() -> PlacementSubject {
    PlacementSubject {
        node_id: iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
        generation: 4,
        location: "eu-west".to_string(),
        labels: std::collections::BTreeMap::new(),
        executor_kind: None,
        local_to_controller: false,
    }
}

#[test]
fn names_two_backends() {
    // Two backends of one kind stay apart under their names.
    let registry = ExecutorRegistry::new()
        .with_backend("lab", Arc::new(StubBackend::local(ExecutorKind::Docker)))
        .with_workspace(
            "edge",
            Arc::new(remote(ExecutorKind::Docker, None)),
            WorkspaceEndpoint {
                endpoint: Some("http://edge.test".to_string()),
                ..WorkspaceEndpoint::default()
            },
        );

    assert!(
        registry
            .named("lab")
            .is_some_and(|b| b.capabilities().local_site)
    );
    assert!(
        registry
            .named("edge")
            .is_some_and(|b| !b.capabilities().local_site)
    );
    assert!(registry.named("default").is_none());
    // Unnamed selection takes the first name in order.
    assert!(!registry.select(None).unwrap().capabilities().local_site);
    assert_eq!(
        registry
            .workspace(None, None)
            .and_then(|w| w.endpoint.as_deref()),
        Some("http://edge.test")
    );
    // A stored name pins its backend, and only while the kind still matches.
    let docker = Some(&ExecutorKind::Docker);
    assert_eq!(
        registry.placed(Some("lab"), docker).map(|(name, _)| name),
        Some("lab")
    );
    assert!(
        registry
            .placed(Some("lab"), Some(&ExecutorKind::Slurm))
            .is_none()
    );
    assert!(registry.placed(Some("gone"), None).is_none());
    let advertised = registry.capabilities(&subject(), false).unwrap();
    assert_eq!(advertised.len(), 2);
    assert!(
        advertised
            .iter()
            .all(|capability| capability.kind == "docker")
    );
}

#[test]
fn select_by_kind() {
    let registry = ExecutorRegistry::new().with_backend(
        "default",
        Arc::new(StubBackend::local(ExecutorKind::Docker)),
    );
    assert!(registry.get(&ExecutorKind::Docker).is_some());
    assert!(registry.get(&ExecutorKind::Slurm).is_none());
    // Unconstrained selects the only enabled backend.
    assert!(registry.select(None).is_some());
    // A constraint the node cannot satisfy selects nothing.
    assert!(registry.select(Some(&ExecutorKind::Slurm)).is_none());
    assert_eq!(registry.kinds().len(), 1);
}

fn remote(kind: ExecutorKind, worker_site: Option<WorkerSite>) -> StubBackend {
    StubBackend(
        kind,
        BackendCaps {
            file_staging: true,
            local_site: false,
            worker_site,
            ..BackendCaps::default()
        },
    )
}

#[test]
fn advertises_worker_site() {
    // Workers that run elsewhere must be advertised at their own location
    // and labels, never at the controller's.
    let site = WorkerSite {
        location: "dc-b".to_string(),
        labels: BTreeMap::from([("gpu".to_string(), "a100".to_string())]),
    };
    let registry = ExecutorRegistry::new().with_backend(
        "default",
        Arc::new(remote(ExecutorKind::Kubernetes, Some(site.clone()))),
    );
    let subject = subject();

    let capability = registry
        .capabilities(&subject, false)
        .expect("subject is valid")
        .remove(0);

    assert_eq!(capability.subject.location, "dc-b");
    let mut expected = site.labels.clone();
    expected.insert(LOCATION_LABEL_KEY.to_string(), "dc-b".to_string());
    expected.insert(NODE_LABEL_KEY.to_string(), subject.node_id.to_string());
    assert_eq!(capability.subject.labels, expected);
    assert!(!capability.subject.local_to_controller);
    assert!(capability.validate(subject.node_id).is_ok());
}

#[test]
fn hides_unproven_site() {
    // A backend that cannot prove worker placement advertises no site details,
    // so only a pin to the node itself can match it.
    let mut subject = subject();
    subject.location = "controller-site".to_string();
    subject
        .labels
        .insert("tier".to_string(), "secure".to_string());
    let registry = ExecutorRegistry::new()
        .with_backend("default", Arc::new(remote(ExecutorKind::Kubernetes, None)));

    let capability = registry
        .capabilities(&subject, false)
        .expect("subject is valid")
        .remove(0);

    assert!(capability.subject.location.is_empty());
    let node = BTreeMap::from([(NODE_LABEL_KEY.to_string(), subject.node_id.to_string())]);
    assert_eq!(capability.subject.labels, node);
    assert!(!capability.subject.local_to_controller);
}

#[test]
fn fence_refuses_drift() {
    // Work receipted under one site may not start after the site changed.
    let registry = ExecutorRegistry::new().with_backend(
        "default",
        Arc::new(StubBackend::local(ExecutorKind::Docker)),
    );
    let subject = subject();
    let stored = registry
        .capabilities(&subject, false)
        .expect("subject is valid")
        .remove(0);

    assert!(
        registry
            .fenced(
                "default",
                &subject,
                stored.subject.generation,
                &stored.subject_digest
            )
            .is_ok()
    );

    let mut moved = subject.clone();
    moved.location = "elsewhere".to_string();
    assert_eq!(
        registry
            .fenced(
                "default",
                &moved,
                stored.subject.generation,
                &stored.subject_digest
            )
            .err(),
        Some(BackendError::Fenced)
    );

    let mut aged = subject.clone();
    aged.generation += 1;
    assert_eq!(
        registry
            .fenced(
                "default",
                &aged,
                stored.subject.generation,
                &stored.subject_digest
            )
            .err(),
        Some(BackendError::Fenced)
    );
    assert!(
        registry
            .fenced(
                "missing",
                &subject,
                stored.subject.generation,
                &stored.subject_digest
            )
            .is_err()
    );
}

#[test]
fn advertises_kind_defaults() {
    // Without written suitability a backend advertises its kind's defaults; written values
    // and the walltime maximum are advertised as they are, and both move the config digest.
    use aruna_core::compute::backend::{Suitability, WorkloadSuitability};
    let registry = ExecutorRegistry::new()
        .with_backend("a", Arc::new(StubBackend::local(ExecutorKind::Apptainer)))
        .with_backend("d", Arc::new(StubBackend::local(ExecutorKind::Docker)));
    let advertised = registry.capabilities(&subject(), false).unwrap();
    assert_eq!(advertised[0].suitability.sessions, Suitability::Refused);
    assert_eq!(advertised[1].suitability.sessions, Suitability::Good);
    assert_eq!(advertised[1].max_walltime_ms, None);

    let mut caps = StubBackend::local(ExecutorKind::Docker).1;
    caps.max_walltime_ms = Some(3_600_000);
    let (first, second) = (
        aruna_core::types::GroupId::from(1u128),
        aruna_core::types::GroupId::from(2u128),
    );
    caps.groups = vec![second, first, second];
    caps.suitability = Some(WorkloadSuitability {
        sessions: Suitability::Refused,
        ..WorkloadSuitability::of_kind(&ExecutorKind::Docker)
    });
    let written = ExecutorRegistry::new()
        .with_backend("d", Arc::new(StubBackend(ExecutorKind::Docker, caps)));
    let capability = &written.capabilities(&subject(), false).unwrap()[0];
    assert_eq!(capability.suitability.sessions, Suitability::Refused);
    assert_eq!(capability.max_walltime_ms, Some(3_600_000));
    assert_eq!(capability.groups, [first, second]);
    assert_ne!(capability.config_digest, advertised[1].config_digest);
}

#[test]
fn applies_operator_settings() {
    // A backend's file entry replaces the adapter defaults it is advertised, digested and
    // filtered by; a backend without one keeps them.
    use aruna_core::compute::backend::{Suitability, WorkloadSuitability};
    let plain = ExecutorRegistry::new()
        .with_backend("lab", Arc::new(StubBackend::local(ExecutorKind::Docker)));
    let group = aruna_core::types::GroupId::from(5u128);
    let settings = OperatorSettings {
        max_walltime_ms: Some(60_000),
        suitability: Some(WorkloadSuitability {
            sessions: Suitability::Refused,
            ..WorkloadSuitability::of_kind(&ExecutorKind::Docker)
        }),
        groups: vec![group],
        ..OperatorSettings::default()
    };
    let written = ExecutorRegistry::new()
        .with_backend("lab", Arc::new(StubBackend::local(ExecutorKind::Docker)))
        .with_settings("lab", settings);

    let caps = written.caps("lab").unwrap();
    assert_eq!(
        (caps.max_walltime_ms, caps.groups.clone()),
        (Some(60_000), vec![group])
    );
    assert!(caps.file_staging, "adapter capabilities stay");
    assert_eq!(
        written.offers()[0].suitability().sessions,
        Suitability::Refused
    );
    let advertised = &written.capabilities(&subject(), false).unwrap()[0];
    assert_eq!(advertised.groups, [group]);
    assert_eq!(advertised.max_walltime_ms, Some(60_000));
    assert_ne!(written.config_digest("lab"), plain.config_digest("lab"));
    assert_eq!(plain.caps("lab").unwrap().max_walltime_ms, None);
}

#[test]
fn advertises_backend_site() {
    // Each backend advertises its own kind, site locality, and stored digest.
    let registry = ExecutorRegistry::new().with_backend(
        "default",
        Arc::new(StubBackend::local(ExecutorKind::Docker)),
    );
    let subject = subject();
    let capabilities = registry
        .capabilities(&subject, true)
        .expect("subject is valid");

    assert_eq!(capabilities.len(), 1);
    let capability = &capabilities[0];
    assert_eq!(capability.kind, "docker");
    assert!(capability.file_staging && !capability.direct_s3);
    assert!(capability.policy_draining);
    assert!(capability.subject.local_to_controller);
    assert_eq!(capability.subject.generation, subject.generation);
    assert!(capability.validate(subject.node_id).is_ok());
}
