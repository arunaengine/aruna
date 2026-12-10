//! Holds the enabled executor backends and picks one for each execution job.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use aruna_core::compute::backend::{DeclaredCapabilities, WorkloadSuitability};
use aruna_core::compute::identity::home_digest;
use aruna_core::compute::offer::{
    BackendCaps, BackendLimit, BackendLimits, ExecutorOffer, config_digest,
};
use aruna_core::compute::{BackendError, ExecutorCapability, ExecutorKind};
use aruna_core::structs::placement::policy::{PlacementPolicyError, PlacementSubject};
use aruna_core::workflow::WorkflowHost;

use crate::executor::ExecutorBackend;
use crate::session::SessionRegistry;

/// Wakes one stream may fall behind by before it rereads from its last event.
const RUN_WAKES: usize = 256;

/// Enabled executor backends keyed by their node-local name. The driver selects
/// a backend per execution job; advertisement reads `capabilities()`.
#[derive(Default)]
pub struct ExecutorRegistry {
    backends: BTreeMap<String, Registered>,
    sessions: Arc<SessionRegistry>,
    /// The workflow coordinators of this node, which run on these backends or as a local binary.
    workflow: Option<Arc<dyn WorkflowHost>>,
    run_wakes: RunWakes,
}

impl ExecutorRegistry {
    pub fn new() -> Self {
        Self {
            backends: BTreeMap::new(),
            sessions: Arc::new(SessionRegistry::new()),
            workflow: None,
            run_wakes: RunWakes::default(),
        }
    }

    /// Tells the event streams of run `run_id` that it stored new events.
    pub fn wake_run(&self, run_id: String) {
        let _ = self.run_wakes.0.send(run_id);
    }

    /// The wakes of every run on this node, from now on.
    pub fn run_wakes(&self) -> tokio::sync::broadcast::Receiver<String> {
        self.run_wakes.0.subscribe()
    }

    /// Attaches the workflow runtime that answers `Effect::Workflow` on this node.
    pub fn with_workflow(mut self, workflow: Arc<dyn WorkflowHost>) -> Self {
        self.workflow = Some(workflow);
        self
    }

    /// The workflow runtime of this node, when one is attached.
    pub fn workflow(&self) -> Option<&Arc<dyn WorkflowHost>> {
        self.workflow.as_ref()
    }

    /// Adds `backend` under `name` without a container-facing S3 endpoint.
    pub fn with_backend(self, name: impl Into<String>, backend: Arc<dyn ExecutorBackend>) -> Self {
        self.with_workspace(name, backend, WorkspaceEndpoint::default())
    }

    /// Adds `backend` under `name`, whose containers reach S3 at `workspace`.
    pub fn with_workspace(
        mut self,
        name: impl Into<String>,
        backend: Arc<dyn ExecutorBackend>,
        workspace: WorkspaceEndpoint,
    ) -> Self {
        self.register(name, backend, workspace);
        self
    }

    /// The S3 endpoints of the backend `placed` finds, which sessions and workspace
    /// access hand to its containers.
    pub fn workspace(
        &self,
        name: Option<&str>,
        constraint: Option<&ExecutorKind>,
    ) -> Option<&WorkspaceEndpoint> {
        self.placement(name, constraint)
            .map(|(_, entry)| &entry.workspace)
    }

    /// The interactive sessions this node runs. In memory only: a restart ends
    /// every session and reconcile resolves the jobs behind them.
    pub fn sessions(&self) -> &Arc<SessionRegistry> {
        &self.sessions
    }

    pub fn register(
        &mut self,
        name: impl Into<String>,
        backend: Arc<dyn ExecutorBackend>,
        workspace: WorkspaceEndpoint,
    ) {
        let settings = None;
        self.backends.insert(
            name.into(),
            Registered {
                backend,
                workspace,
                settings,
            },
        );
    }

    /// Gives the backend under `name` the operator's settings from the backends file.
    pub fn with_settings(mut self, name: &str, settings: OperatorSettings) -> Self {
        if let Some(entry) = self.backends.get_mut(name) {
            entry.settings = Some(settings);
        }
        self
    }

    /// The capabilities backend `name` is filtered and advertised by, operator settings included.
    pub fn caps(&self, name: &str) -> Option<BackendCaps> {
        self.backends.get(name).map(Registered::caps)
    }

    /// The backend registered under `name`.
    pub fn named(&self, name: &str) -> Option<&Arc<dyn ExecutorBackend>> {
        self.backends.get(name).map(|entry| &entry.backend)
    }

    /// The first backend of `kind` in name order.
    pub fn get(&self, kind: &ExecutorKind) -> Option<&Arc<dyn ExecutorBackend>> {
        self.selected(Some(kind)).map(|entry| &entry.backend)
    }

    /// Pick a backend satisfying the constraint, or the first enabled one when
    /// unconstrained. `None` means no enabled backend can run the job.
    pub fn select(&self, constraint: Option<&ExecutorKind>) -> Option<&Arc<dyn ExecutorBackend>> {
        self.selected(constraint).map(|entry| &entry.backend)
    }

    /// The backend a run is placed on with its name: the stored name, which must
    /// also match the kind constraint, else the first backend `select` picks.
    pub fn placed(
        &self,
        name: Option<&str>,
        constraint: Option<&ExecutorKind>,
    ) -> Option<(&str, &Arc<dyn ExecutorBackend>)> {
        self.placement(name, constraint)
            .map(|(name, entry)| (name.as_str(), &entry.backend))
    }

    fn placement(
        &self,
        name: Option<&str>,
        constraint: Option<&ExecutorKind>,
    ) -> Option<(&String, &Registered)> {
        let kind_matches =
            |entry: &Registered| constraint.is_none_or(|kind| &entry.backend.kind() == kind);
        match name {
            Some(name) => self
                .backends
                .get_key_value(name)
                .filter(|(_, entry)| kind_matches(entry)),
            None => self.backends.iter().find(|(_, entry)| kind_matches(entry)),
        }
    }

    fn selected(&self, constraint: Option<&ExecutorKind>) -> Option<&Registered> {
        self.backends
            .values()
            .find(|entry| constraint.is_none_or(|kind| &entry.backend.kind() == kind))
    }

    /// Where the attempts of backend `name` live: its kind and runtime destination.
    pub fn home_digest(&self, name: &str) -> Option<[u8; 32]> {
        let backend = self.named(name)?;
        Some(home_digest(
            &backend.kind().as_wire(),
            backend.destination().as_ref(),
        ))
    }

    /// The home digest and everything placement and admission read of backend `name`.
    pub fn config_digest(&self, name: &str) -> Option<[u8; 32]> {
        let home = self.home_digest(name)?;
        let backend = self.named(name)?;
        let caps = self.caps(name)?;
        Some(config_digest(
            &home,
            &caps,
            suitability(backend.as_ref(), &caps),
        ))
    }

    /// Advertised wire kinds for the Node Descriptor.
    pub fn kinds(&self) -> BTreeSet<String> {
        self.backends
            .values()
            .map(|entry| entry.backend.kind().as_wire())
            .collect()
    }

    /// What each registered backend advertises, by its name, with its wire kind and config.
    pub fn limits(&self) -> BackendLimits {
        (self.backends.iter())
            .map(|(name, entry)| {
                let limit = BackendLimit {
                    kind: entry.backend.kind().as_wire(),
                    limits: entry.caps().limits,
                    config_digest: self.config_digest(name).unwrap_or_default(),
                };
                (name.clone(), limit)
            })
            .collect()
    }

    /// Advertisement of every enabled backend at the site it actually runs on.
    /// `subject` is the node's current placement subject; each backend pins its
    /// own executor kind and execution site into its copy.
    pub fn capabilities(
        &self,
        subject: &PlacementSubject,
        policy_draining: bool,
    ) -> Result<Vec<ExecutorCapability>, PlacementPolicyError> {
        (self.offers().iter())
            .map(|offer| offer.capability(subject, policy_draining))
            .collect()
    }

    /// What every enabled backend offers, before a placement subject is known.
    pub fn offers(&self) -> Vec<ExecutorOffer> {
        (self.backends.iter())
            .map(|(name, entry)| {
                let backend = &entry.backend;
                let mut caps = entry.caps();
                caps.suitability = Some(suitability(backend.as_ref(), &caps));
                let kind = backend.kind().as_wire();
                let home = home_digest(&kind, backend.destination().as_ref());
                ExecutorOffer::new((name.clone(), kind), home, caps)
            })
            .collect()
    }

    /// The backend for `kind`, but only while this node still advertises the
    /// exact site the launch was receipted under. Subject drift refuses the
    /// start instead of running accepted work at a site nobody authorized.
    pub fn fenced(
        &self,
        name: &str,
        subject: &PlacementSubject,
        stored_generation: u64,
        stored_digest: &[u8; 32],
    ) -> Result<&Arc<dyn ExecutorBackend>, BackendError> {
        let backend = self
            .named(name)
            .ok_or_else(|| BackendError::Unavailable(format!("no backend named {name}")))?;
        let site = backend.capabilities().site(subject);
        let current = ExecutorCapability::new(name.to_string(), backend.kind().as_wire(), site)
            .map_err(|error| BackendError::InvalidSpec(error.to_string()))?;
        match current.subject.generation == stored_generation
            && &current.subject_digest == stored_digest
        {
            true => Ok(backend),
            false => Err(BackendError::Fenced),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.backends.is_empty()
    }
}

/// Container-facing S3 endpoint the workspace credential targets. Injected into
/// the attempt env so unconfigured tooling reaches the node's S3 plane.
#[derive(Clone, Debug)]
pub struct WorkspaceEndpoint {
    pub endpoint: Option<String>,
    pub region: String,
    /// Endpoint an interactive session reaches instead: the bridge gateway of
    /// the session network, which has no external route.
    pub session_endpoint: Option<String>,
}

impl Default for WorkspaceEndpoint {
    fn default() -> Self {
        Self {
            endpoint: None,
            region: "eu-central-1".to_string(),
            session_endpoint: None,
        }
    }
}

/// What the operator wrote for one backend in the backends file. These values replace the
/// adapter's defaults wherever the registry reads the backend's capabilities.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OperatorSettings {
    pub max_walltime_ms: Option<u64>,
    pub declared: DeclaredCapabilities,
    pub suitability: Option<WorkloadSuitability>,
    pub groups: Vec<aruna_core::types::GroupId>,
}

/// Wakes the event streams of workflow runs on this node when a run stored new events. A wake
/// carries the run id; a missed one only delays a stream until its next read.
pub struct RunWakes(tokio::sync::broadcast::Sender<String>);

impl Default for RunWakes {
    fn default() -> Self {
        Self(tokio::sync::broadcast::channel(RUN_WAKES).0)
    }
}

/// One enabled backend with the S3 endpoints its containers reach.
struct Registered {
    backend: Arc<dyn ExecutorBackend>,
    workspace: WorkspaceEndpoint,
    settings: Option<OperatorSettings>,
}

impl Registered {
    /// The adapter's capabilities with the operator's settings, when written, in place.
    fn caps(&self) -> BackendCaps {
        let caps = self.backend.capabilities();
        match &self.settings {
            Some(settings) => BackendCaps {
                max_walltime_ms: settings.max_walltime_ms,
                declared: settings.declared.clone(),
                suitability: settings.suitability,
                groups: settings.groups.clone(),
                ..caps
            },
            None => caps,
        }
    }
}

/// The written suitability of a backend, else the defaults of its kind.
fn suitability(backend: &dyn ExecutorBackend, caps: &BackendCaps) -> WorkloadSuitability {
    caps.suitability
        .unwrap_or_else(|| WorkloadSuitability::of_kind(&backend.kind()))
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
