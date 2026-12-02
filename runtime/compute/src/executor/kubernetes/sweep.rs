//! Reaps the workflow coordinator Jobs a node left behind: those of its own earlier process,
//! and those of another or no owner that ended more than a minute ago.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::compute::{AttemptRef, BackendError, FenceContext};
use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::jiff::Timestamp;
use kube::ResourceExt;
use kube::api::ListParams;

use super::status::time_ms;
use super::{
    COORDINATOR_PREFIX, ExecutorBackend, KubernetesBackend, OWNER_ANNOTATION, ROLE_LABEL,
    job_epoch, job_generation, kube_error,
};

/// How long an ended coordinator Job of another or no owner stays, so its owner may clean it.
const TERMINAL_GRACE: Duration = Duration::from_secs(60);

impl KubernetesBackend {
    /// Removes the stale coordinator Jobs before this node starts new ones, with their finalizer
    /// and accessories, and returns how many it removed. A Job it cannot remove stays logged.
    pub async fn sweep_stale_coordinators(&self) -> Result<usize, BackendError> {
        let selector = format!("{ROLE_LABEL}=task");
        let jobs = (self.jobs().list(&ListParams::default().labels(&selector)))
            .await
            .map_err(kube_error)?;
        let now_ms = u64::try_from(Timestamp::now().as_millisecond()).unwrap_or_default();
        let owner = self.config.owner_node.as_deref();
        let mut reaped = 0;
        for job in jobs.items.iter() {
            if !stale_coordinator(job, owner, now_ms) {
                continue;
            }
            let removed = match coordinator_fence(job) {
                Ok(context) => self.cleanup(&context).await,
                Err(error) => Err(error),
            };
            match removed {
                Ok(()) => reaped += 1,
                Err(BackendError::NotFound(_)) => {}
                Err(error) => {
                    tracing::warn!(job = %job.name_any(), %error, "a stale workflow coordinator Job stays");
                }
            }
        }
        Ok(reaped)
    }
}

/// Whether a sweep of `owner` at `now_ms` reaps `job`: a coordinator of this owner, or one of
/// another or no owner that ended more than the grace ago. Other Jobs are never reaped.
fn stale_coordinator(job: &Job, owner: Option<&str>, now_ms: u64) -> bool {
    let coordinator = (job.labels().get("aruna-engine.org/job-id"))
        .is_some_and(|job_id| job_id.starts_with(COORDINATOR_PREFIX));
    if !coordinator {
        return false;
    }
    let marker = job.annotations().get(OWNER_ANNOTATION).map(String::as_str);
    if owner.is_some() && marker == owner {
        return true;
    }
    let grace = u64::try_from(TERMINAL_GRACE.as_millis()).unwrap_or(u64::MAX);
    ended_at(job).is_some_and(|ended| now_ms.saturating_sub(ended) > grace)
}

/// When the Job completed or failed, from its terminal condition.
fn ended_at(job: &Job) -> Option<u64> {
    let conditions = job.status.as_ref()?.conditions.as_ref()?;
    conditions
        .iter()
        .filter(|condition| condition.status == "True")
        .filter(|condition| matches!(condition.type_.as_str(), "Complete" | "Failed"))
        .find_map(|condition| time_ms(condition.last_transition_time.as_ref()))
}

/// The fence of a coordinator Job, read from its labels and annotations.
fn coordinator_fence(job: &Job) -> Result<FenceContext, BackendError> {
    let label = |key: &str| {
        (job.labels().get(key).cloned())
            .ok_or_else(|| BackendError::Conflict(format!("Job label `{key}` is missing")))
    };
    let attempt = label("aruna-engine.org/attempt")?
        .parse()
        .map_err(|error| BackendError::Conflict(format!("invalid Job attempt label: {error}")))?;
    Ok(FenceContext {
        attempt: AttemptRef::new(label("aruna-engine.org/job-id")?, attempt),
        attempt_epoch: job_epoch(job)?,
        controller_generation: job_generation(job)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW_MS: u64 = 1_800_000_000_000;

    /// A Job of `job_id` with an optional owner marker and an optional terminal condition of a
    /// kind, set the given seconds before `NOW_MS`.
    fn job(job_id: &str, owner: Option<&str>, ended: Option<(&str, u64)>) -> Job {
        let mut annotations = json!({"aruna-engine.org/attempt-epoch": "1",
            "aruna-engine.org/controller-generation": "1"});
        if let Some(owner) = owner {
            annotations[OWNER_ANNOTATION] = json!(owner);
        }
        let conditions: Vec<_> = (ended.into_iter())
            .map(|(kind, ended_ago)| {
                let at = i64::try_from(NOW_MS / 1000 - ended_ago).unwrap();
                let at = Timestamp::from_second(at).unwrap().to_string();
                json!({"type": kind, "status": "True", "lastTransitionTime": at})
            })
            .collect();
        serde_json::from_value(json!({
            "metadata": {
                "name": format!("aruna-{job_id}-a1"),
                "labels": {"aruna-engine.org/job-id": job_id, "aruna-engine.org/attempt": "1",
                    ROLE_LABEL: "task"},
                "annotations": annotations,
            },
            "status": {"conditions": conditions},
        }))
        .unwrap()
    }

    // Own coordinators go whatever their state, ended legacy or foreign ones after a minute;
    // running foreign coordinators, recently ended ones and other Jobs stay.
    #[test]
    fn selects_stale_coordinators() {
        let stale = |job: &Job| stale_coordinator(job, Some("node-a"), NOW_MS);
        assert!(stale(&job("wf-own", Some("node-a"), None)));
        assert!(stale(&job("wf-own", Some("node-a"), Some(("Complete", 5)))));
        assert!(stale(&job("wf-legacy", None, Some(("Complete", 61)))));
        assert!(stale(&job("wf-legacy", None, Some(("Failed", 3600)))));
        assert!(stale(&job("wf-peer", Some("node-b"), Some(("Failed", 61)))));
        assert!(!stale(&job("wf-legacy", None, Some(("Complete", 59)))));
        assert!(!stale(&job("wf-legacy", None, None)));
        assert!(!stale(&job("wf-peer", Some("node-b"), None)));
        assert!(!stale(&job(
            "wf-peer",
            Some("node-b"),
            Some(("Complete", 30))
        )));
        assert!(!stale(&job("01jobid", Some("node-a"), None)));
        assert!(!stale(&job("01jobid", None, Some(("Complete", 3600)))));
        // Without an owner of its own, a node reaps only the coordinators that ended long ago.
        assert!(!stale_coordinator(&job("wf-x", None, None), None, NOW_MS));
        let ended = job("wf-x", None, Some(("Complete", 61)));
        assert!(stale_coordinator(&ended, None, NOW_MS));
    }

    #[test]
    fn reads_coordinator_fence() {
        let fence = coordinator_fence(&job("wf-own", Some("node-a"), None)).unwrap();
        assert_eq!(fence.attempt, AttemptRef::new("wf-own", 1));
        assert_eq!((fence.attempt_epoch, fence.controller_generation), (1, 1));
    }
}
