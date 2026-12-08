//! Creates, waits for and deletes the helper and task pods of an attempt.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::{BackendError, FenceContext};
use k8s_openapi::api::core::v1::Pod;
use kube::ResourceExt;
use kube::api::{DeleteParams, ListParams, PostParams, Preconditions};
use kube::runtime::wait::{await_condition, conditions};
use tokio_util::sync::CancellationToken;

use super::manifest::{helper_name, helper_pod};
use super::{
    GENERATION_ANNOTATION, KubernetesBackend, ROLE_LABEL, api_code, attempt_selector, kube_error,
};

impl KubernetesBackend {
    pub(super) async fn remove_helpers(&self, context: &FenceContext) -> Result<(), BackendError> {
        let selector = attempt_selector(context);
        let pods = self
            .pods()
            .list(&ListParams::default().labels(&selector))
            .await
            .map_err(kube_error)?;
        for pod in pods {
            let role = pod
                .metadata
                .labels
                .as_ref()
                .and_then(|labels| labels.get(ROLE_LABEL))
                .map(String::as_str);
            if matches!(role, Some("stage" | "fetch")) {
                self.delete_pod(&pod).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn lower_helpers(
        &self,
        context: &FenceContext,
    ) -> Result<Vec<Pod>, BackendError> {
        let selector = attempt_selector(context);
        let pods = self
            .pods()
            .list(&ListParams::default().labels(&selector))
            .await
            .map_err(kube_error)?;
        Ok(pods
            .into_iter()
            .filter(|pod| {
                let role = pod
                    .metadata
                    .labels
                    .as_ref()
                    .and_then(|labels| labels.get(ROLE_LABEL))
                    .map(String::as_str);
                let generation = pod
                    .metadata
                    .annotations
                    .as_ref()
                    .and_then(|annotations| annotations.get(GENERATION_ANNOTATION))
                    .and_then(|generation| generation.parse::<u64>().ok());
                matches!(role, Some("stage" | "fetch"))
                    && generation
                        .is_some_and(|generation| generation < context.controller_generation)
            })
            .collect())
    }

    pub(super) async fn delete_pod(&self, pod: &Pod) -> Result<(), BackendError> {
        let name = pod.name_any();
        let uid = pod
            .metadata
            .uid
            .clone()
            .ok_or_else(|| BackendError::Api(format!("Pod `{name}` has no UID")))?;
        let params = DeleteParams {
            grace_period_seconds: Some(30),
            preconditions: Some(Preconditions {
                uid: Some(uid.clone()),
                resource_version: None,
            }),
            ..DeleteParams::default()
        };
        match self.pods().delete(&name, &params).await {
            Ok(_) => self.wait_pod_gone(&name, &uid).await,
            Err(error) if api_code(&error) == Some(404) => Ok(()),
            Err(error) => Err(kube_error(error)),
        }
    }

    /// Watches the deleted Pod until it is gone or replaced, bounded by the pull deadline.
    async fn wait_pod_gone(&self, name: &str, uid: &str) -> Result<(), BackendError> {
        let gone = await_condition(self.pods(), name, conditions::is_deleted(uid));
        match tokio::time::timeout(self.config.pull_deadline, gone).await {
            Ok(result) => result.map(drop).map_err(|error| watch_error(name, error)),
            Err(_) => Err(BackendError::Timeout(format!(
                "Pod `{name}` did not terminate gracefully"
            ))),
        }
    }

    /// Watches a helper Pod until it runs, ends, disappears, or is replaced by another UID,
    /// bounded by the pull deadline and `cancel`.
    async fn wait_pod(
        &self,
        name: &str,
        uid: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<Pod, BackendError> {
        let expected = uid.map(str::to_owned);
        let settled = move |pod: Option<&Pod>| pod_settled(pod, expected.as_deref());
        let wait = await_condition(self.pods(), name, settled);
        let waited = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(BackendError::Cancelled),
            waited = tokio::time::timeout(self.config.pull_deadline, wait) => waited,
        };
        let pod = match waited {
            Ok(result) => result.map_err(|error| watch_error(name, error))?,
            Err(_) => {
                return Err(BackendError::Timeout(format!(
                    "helper Pod `{name}` did not mount its RWOP workspace"
                )));
            }
        };
        let running = |pod: &Pod| {
            let phase = pod
                .status
                .as_ref()
                .and_then(|status| status.phase.as_deref());
            phase == Some("Running")
        };
        match pod {
            Some(pod) if same_pod_uid(&pod, uid) && running(&pod) => Ok(pod),
            Some(pod) if !same_pod_uid(&pod, uid) => Err(BackendError::Api(format!(
                "helper Pod `{name}` was replaced before use"
            ))),
            None => Err(BackendError::Api(format!(
                "helper Pod `{name}` disappeared before use"
            ))),
            _ => Err(BackendError::Api(format!(
                "helper Pod `{name}` terminated before use"
            ))),
        }
    }

    pub(super) async fn create_helper(
        &self,
        context: &FenceContext,
        role: &str,
        cancel: &CancellationToken,
    ) -> Result<Pod, BackendError> {
        let pod = helper_pod(context, &self.config, role)?;
        let name = pod.name_any();
        let created = match self.pods().create(&PostParams::default(), &pod).await {
            Ok(created) => created,
            Err(error) if api_code(&error) == Some(409) => {
                let existing = self.pods().get(&name).await.map_err(kube_error)?;
                self.delete_pod(&existing).await?;
                self.pods()
                    .create(&PostParams::default(), &pod)
                    .await
                    .map_err(kube_error)?
            }
            Err(error) => return Err(kube_error(error)),
        };
        self.wait_pod(&name, created.metadata.uid.as_deref(), cancel)
            .await
    }

    /// The running fetch helper of this attempt, created once and reused by every
    /// listing and fetch until cleanup removes it.
    pub(super) async fn fetch_helper(&self, context: &FenceContext) -> Result<Pod, BackendError> {
        let name = helper_name(&context.attempt.external_name(), "fetch");
        if let Some(pod) = self.pods().get_opt(&name).await.map_err(kube_error)? {
            let running = pod.metadata.deletion_timestamp.is_none()
                && pod
                    .status
                    .as_ref()
                    .and_then(|status| status.phase.as_deref())
                    == Some("Running");
            let generation = pod
                .metadata
                .annotations
                .as_ref()
                .and_then(|annotations| annotations.get(GENERATION_ANNOTATION));
            if running && generation == Some(&context.controller_generation.to_string()) {
                return Ok(pod);
            }
        }
        self.create_helper(context, "fetch", &CancellationToken::new())
            .await
    }

    pub(super) async fn task_pods(&self, context: &FenceContext) -> Result<Vec<Pod>, BackendError> {
        let selector = format!("{},{}=task", attempt_selector(context), ROLE_LABEL);
        self.pods()
            .list(&ListParams::default().labels(&selector))
            .await
            .map(|pods| pods.items)
            .map_err(kube_error)
    }

    pub(super) async fn delete_tasks(&self, context: &FenceContext) -> Result<(), BackendError> {
        for pod in self.task_pods(context).await? {
            self.delete_pod(&pod).await?;
        }
        Ok(())
    }
}

fn watch_error(name: &str, error: kube::runtime::wait::Error) -> BackendError {
    BackendError::Api(format!("watching Pod `{name}` failed: {error}"))
}

pub(super) fn same_pod_uid(pod: &Pod, uid: Option<&str>) -> bool {
    uid.is_none_or(|expected| pod.metadata.uid.as_deref() == Some(expected))
}

pub(super) fn pod_settled(pod: Option<&Pod>, uid: Option<&str>) -> bool {
    let Some(pod) = pod else {
        return true;
    };
    if !same_pod_uid(pod, uid) {
        return true;
    }
    let phase = pod
        .status
        .as_ref()
        .and_then(|status| status.phase.as_deref());
    matches!(phase, Some("Running" | "Failed" | "Succeeded"))
}
