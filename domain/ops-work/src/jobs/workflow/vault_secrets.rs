//! Releases authorized vault secrets for one workflow task attempt into `TaskSpec.vault_env`,
//! checking workflow consumer rules, `secret.use` policies and writing an audit row before open.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::{Secret, SecretBytes};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::AuthorizationError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{NODE_SECRETS_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::metadata::protocol::{
    METADATA_IO_TIMEOUT, MetadataReadError, MetadataTransportMessage, encode_message, peer_call,
    peer_reply,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::plan_target_placement;
use aruna_core::placement::resolver::PlacementResolutionContext;
use aruna_core::realm_vault::{RealmSealed, RealmSecretRef, RealmVaultError, RealmVaultRecord};
use aruna_core::request_policy::{PolicyRequest, PolicySession};
use aruna_core::secret_registers::{SecretBody, SecretEntry, SecretOwner};
use aruna_core::secrets::{
    Delivery, SecretConsumer, SecretFields, SecretKind, SecretRecord, SecretScope, UseRequest,
    check_use,
};
use aruna_core::structs::execution::job::input::TaskSecretBinding;
use aruna_core::structs::execution::job::local::JobError;
use aruna_core::structs::execution::workflow::workflow_permission_path;
use aruna_core::structs::execution::workflow_run::{
    WorkflowRunAuth, WorkflowRunRecord, WorkflowSecretScope, run_key,
};
use aruna_core::structs::identity::admin_audit::{
    AdminAuditAction, AdminAuditRecord, SecretAudit, SecretUse,
};
use aruna_core::structs::identity::auth::SessionRef;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_ops_identity::auth::enforcement::{compiled_policies, policy_reads, read_policies};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::secrets::node::{record_key, value_entry};
use aruna_ops_identity::secrets::owner::{EntryReader, sealed_value};
use aruna_ops_identity::users::install_account::{read_user_call, read_user_result};
use ulid::Ulid;

use super::credential::RunIdentity;

/// Releases every vault secret bound to a workflow child job attempt, writing an audit row for
/// every release or refusal before any secret value is opened.
#[derive(Debug, PartialEq)]
pub struct ReleaseVaultSecrets {
    run: RunIdentity,
    run_id: Ulid,
    pending: Vec<(String, TaskSecretBinding)>,
    released: BTreeMap<String, Secret>,
    /// The session of the job, which the request policies see.
    session: Option<SessionRef>,
    ids: IdMint,
    now_ms: u64,
    step: Step,
}

type SecretNext = Result<Next<BTreeMap<String, Secret>>, JobError>;

impl Operation for ReleaseVaultSecrets {
    type Output = BTreeMap<String, Secret>;
    type Error = JobError;

    /// The audit row must be stored before the value is opened.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> SecretNext {
        self.step = Step::VerifyRun;
        Ok(Next::Call(IoCall::Read(vec![(
            WORKFLOW_RUN_KEYSPACE,
            run_key(self.run_id),
        )])))
    }

    fn next(&mut self, result: IoResult) -> SecretNext {
        match std::mem::replace(&mut self.step, Step::Idle) {
            Step::Idle => Err(JobError::retryable(IoError::Unfinished.to_string())),
            Step::VerifyRun => self.run_record_read(result),
            Step::RunConfig => self.run_config_read(result),
            Step::Account => self.account_read(result),
            Step::Creator => self.creator_checked(result),
            Step::PeerRun {
                peer,
                rest,
                transient,
            } => self.peer_answered(result, peer, rest, transient),
            Step::OwnerEntry {
                env_name,
                binding,
                reader,
            } => self.owner_entry_read(result, env_name, binding, reader),
            Step::RealmConfig { env_name, binding } => {
                self.realm_config_read(result, env_name, binding)
            }
            Step::NodeRecord { env_name, binding } => {
                self.node_record_read(result, env_name, binding)
            }
            Step::Policies(candidate) => self.policies_read(result, candidate),
            Step::Compile(candidate) => self.policies_compiled(result, candidate),
            Step::Audit(candidate) => self.release_audited(result, candidate),
            Step::RefuseAudit(message) => self.refusal_audited(result, message),
            Step::Open(candidate) => self.secret_opened(result, *candidate),
        }
    }
}

impl ReleaseVaultSecrets {
    pub fn new(
        run: RunIdentity,
        run_id: Ulid,
        bindings: BTreeMap<String, TaskSecretBinding>,
    ) -> Self {
        let mut pending: Vec<_> = bindings.into_iter().collect();
        pending.reverse();
        Self {
            run,
            run_id,
            pending,
            released: BTreeMap::new(),
            session: None,
            ids: IdMint::default(),
            now_ms: 0,
            step: Step::Idle,
        }
    }

    pub fn with_session(mut self, session: Option<SessionRef>) -> Self {
        self.session = session;
        self
    }

    fn scope_of(&self, scope: WorkflowSecretScope) -> SecretScope {
        match scope {
            WorkflowSecretScope::User => SecretScope::User(self.run.user_id),
            WorkflowSecretScope::Group => SecretScope::Group(self.run.group_id),
            WorkflowSecretScope::Realm => SecretScope::Realm,
            WorkflowSecretScope::Node => SecretScope::Node,
        }
    }

    fn verify_record(&self, record: &WorkflowRunRecord, remote: bool) -> Result<(), JobError> {
        let valid = record.realm_id == self.run.realm_id
            && record.group_id == self.run.group_id
            && record.created_by == self.run.user_id
            && (!remote || !record.local_only)
            && self.pending.iter().all(|(_, binding)| {
                binding.workflow_id == record.workflow_id
                    && record.secrets.values().any(|bound| {
                        bound.scope == binding.scope
                            && bound.name == binding.name
                            && bound.field == binding.field
                    })
            });
        if !valid {
            return Err(JobError::permanent(
                "workflow secret binding does not match the run record",
            ));
        }
        Ok(())
    }

    fn verify_auth(&self, auth: &WorkflowRunAuth) -> Result<(), JobError> {
        let valid = auth.realm_id == self.run.realm_id
            && auth.group_id == self.run.group_id
            && auth.created_by == self.run.user_id
            && !auth.local_only
            && auth.bindings_match
            && self
                .pending
                .iter()
                .all(|(_, binding)| binding.workflow_id == auth.workflow_id);
        if !valid {
            return Err(JobError::permanent(
                "workflow secret binding does not match the run record",
            ));
        }
        Ok(())
    }

    fn next_peer(&mut self, mut peers: Vec<NodeId>, transient: bool) -> SecretNext {
        let Some(peer) = peers.pop() else {
            return Err(match transient {
                true => JobError::retryable("workflow run record is temporarily unavailable"),
                false => JobError::permanent("workflow run record not found for secret release"),
            });
        };
        let message = MetadataTransportMessage::ReadWorkflowRun {
            run_id: self.run_id,
            group_id: self.run.group_id,
            bindings: self.pending.iter().map(|(_, b)| b.clone()).collect(),
        };
        let frame = encode_message(&message)
            .map_err(|error| JobError::retryable(format!("run record request encode: {error}")))?;
        self.step = Step::PeerRun {
            peer,
            rest: peers,
            transient,
        };
        Ok(Next::Call(peer_call(peer, frame, METADATA_IO_TIMEOUT)))
    }

    /// The creator of the run may have left the group since, so each job asks for the right again.
    fn check_creator(&mut self) -> SecretNext {
        self.step = Step::Account;
        Ok(Next::Call(read_user_call(self.run.user_id)))
    }

    fn account_read(&mut self, result: IoResult) -> SecretNext {
        let user = read_user_result(result).map_err(|e| JobError::retryable(e.to_string()))?;
        if user.is_some_and(|user| user.stops_work()) {
            return self.refuse_creator("the account of the creator of the run is switched off");
        }
        self.step = Step::Creator;
        let path = workflow_permission_path(self.run.realm_id, self.run.group_id);
        Ok(Next::Call(IoCall::child(self.run.write_check(path))))
    }

    /// A node that does not hold the roles of the group yet decides nothing, so the job retries.
    fn creator_checked(&mut self, result: IoResult) -> SecretNext {
        let allowed = result
            .child::<bool, AuthorizationError>()?
            .map_err(|error| JobError::retryable(error.to_string()))?;
        match allowed {
            true => self.next_secret(),
            false => self
                .refuse_creator("the creator of the run may no longer run workflows in the group"),
        }
    }

    fn refuse_creator(&mut self, reason: &str) -> SecretNext {
        let Some((_, binding)) = self.pending.last().cloned() else {
            return self.next_secret();
        };
        let message = format!("secret `{}` refused: {reason}", binding.name);
        self.refuse(&binding, None, "creator", message)
    }

    fn next_secret(&mut self) -> SecretNext {
        let Some((env_name, binding)) = self.pending.pop() else {
            return Ok(Next::Done(std::mem::take(&mut self.released)));
        };
        match binding.scope {
            WorkflowSecretScope::User | WorkflowSecretScope::Group => {
                let owner = match binding.scope {
                    WorkflowSecretScope::User => SecretOwner::User(self.run.user_id),
                    _ => SecretOwner::Group(self.run.group_id),
                };
                let reader = EntryReader::new(self.run.realm_id, &owner, &binding.name);
                let effect = reader.start(None);
                self.step = Step::OwnerEntry {
                    env_name,
                    binding,
                    reader,
                };
                Ok(Next::Call(IoCall::Effect(Box::new(effect))))
            }
            WorkflowSecretScope::Realm => {
                self.step = Step::RealmConfig { env_name, binding };
                let read = GetConfigOperation::new(self.run.realm_id);
                Ok(Next::Call(IoCall::child(read)))
            }
            WorkflowSecretScope::Node => {
                let key = record_key(&binding.name).into();
                self.step = Step::NodeRecord { env_name, binding };
                Ok(Next::Call(IoCall::Read(vec![(NODE_SECRETS_KEYSPACE, key)])))
            }
        }
    }

    fn audit_write(
        &mut self,
        binding: &TaskSecretBinding,
        candidate: Option<&Candidate>,
        refused: Option<&str>,
    ) -> Result<IoCall, JobError> {
        let audit_id = self.ids.mint(self.now_ms);
        let action = match refused {
            Some(_) => AdminAuditAction::SecretRefused,
            None => AdminAuditAction::SecretReleased,
        };
        let scope = self.scope_of(binding.scope);
        let secret = SecretAudit {
            scope,
            name: binding.name.clone(),
            incarnation: candidate.and_then(|c| c.incarnation),
            write_id: candidate.map(|c| c.value_id),
        };
        let mut record = AdminAuditRecord::for_secret(audit_id, action, self.run.user_id, secret);
        record.secret_use = Some(SecretUse {
            delivery: Delivery::Value,
            run_id: Some(self.run_id),
            refused: refused.map(str::to_owned),
        });
        let rows = record
            .entries()
            .map_err(|error| JobError::retryable(format!("secret audit encode: {error}")))?;
        Ok(IoCall::Write(rows))
    }

    fn refuse(
        &mut self,
        binding: &TaskSecretBinding,
        candidate: Option<&Candidate>,
        reason: &str,
        message: String,
    ) -> SecretNext {
        let call = self.audit_write(binding, candidate, Some(reason))?;
        self.step = Step::RefuseAudit(message);
        Ok(Next::Call(call))
    }

    fn check_rule(
        &mut self,
        candidate: Candidate,
        rules: &[aruna_core::secrets::UseRule],
    ) -> SecretNext {
        if candidate.binding.scope != WorkflowSecretScope::User {
            let consumer = SecretConsumer::Workflow {
                workflow_id: candidate.binding.workflow_id,
            };
            let request = UseRequest {
                consumer: &consumer,
                delivery: Delivery::Value,
                group: Some(self.run.group_id),
                target: None,
            };
            if let Err(error) = check_use(candidate.scope, rules, &request) {
                let binding = candidate.binding.clone();
                let msg = format!("secret `{}` refused: {error}", binding.name);
                return self.refuse(&binding, Some(&candidate), "rule", msg);
            }
        }
        let reads = policy_reads(self.run.realm_id, Some(self.run.group_id));
        self.step = Step::Policies(Box::new(candidate));
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn policy_request(&self, candidate: &Candidate) -> PolicyRequest {
        let realm = self.run.realm_id;
        let name = &candidate.binding.name;
        let path = match candidate.scope {
            SecretScope::Group(group) => format!("/{realm}/g/{group}/secrets/{name}"),
            SecretScope::Realm => format!("/{realm}/secrets/{name}"),
            SecretScope::Node => format!("/{realm}/n/{}/secrets/{name}", self.run.node_id),
            SecretScope::User(user) => format!("/{realm}/u/{}/secrets/{name}", user.user_ulid),
        };
        let params = BTreeMap::from([
            (
                "consumer".to_string(),
                candidate.binding.workflow_id.to_string(),
            ),
            ("delivery".to_string(), "value".to_string()),
            ("origin".to_string(), String::new()),
            ("kind".to_string(), candidate.kind.as_str().to_string()),
        ]);
        PolicyRequest {
            path,
            permission: "read".to_string(),
            user: self.run.user_id.to_string(),
            operation: "secret.use".to_string(),
            params,
            headers: BTreeMap::new(),
            body: None,
            session: (self.session.as_ref()).map(|session| PolicySession {
                sid: session.sid.clone(),
                kind: session.kind.to_string(),
                label: String::new(),
            }),
            session_narrows: false,
        }
    }

    fn open_candidate(&mut self, candidate: Box<Candidate>) -> SecretNext {
        let effect = match &candidate.sealed {
            SealedValue::Owner(entry) => {
                let sealed = sealed_value(self.run.realm_id, entry)
                    .map_err(|error| JobError::retryable(error.to_string()))?;
                StorageEffect::RealmOpen(Box::new(sealed))
            }
            SealedValue::Realm(record) => StorageEffect::RealmOpen(Box::new(RealmSealed::Record {
                realm_id: self.run.realm_id,
                record: record.clone(),
            })),
            SealedValue::Node(value_id) => StorageEffect::VaultRead {
                entry: value_entry(*value_id),
                txn_id: None,
            },
        };
        self.step = Step::Open(candidate);
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(
            effect,
        )))))
    }

    fn decode_opened(&mut self, candidate: Candidate, bytes: SecretBytes) -> SecretNext {
        let fields = SecretFields::decode(&bytes)
            .map_err(|_| JobError::permanent("vault secret value could not be decoded"))?;
        let secret = fields
            .resolve_field(&candidate.kind, candidate.binding.field.as_deref())
            .map_err(|_| {
                JobError::permanent(format!(
                    "secret `{}` does not provide the requested field",
                    candidate.binding.name
                ))
            })?;
        self.released.insert(candidate.env_name, secret);
        self.next_secret()
    }

    fn run_record_read(&mut self, result: IoResult) -> SecretNext {
        if let Some(bytes) = result
            .value()
            .map_err(|error| JobError::retryable(error.to_string()))?
        {
            let record = WorkflowRunRecord::from_bytes(&bytes).map_err(|error| {
                JobError::permanent(format!("workflow run record is corrupt: {error}"))
            })?;
            self.verify_record(&record, false)?;
            return self.check_creator();
        }
        self.step = Step::RunConfig;
        let read = GetConfigOperation::new(self.run.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn run_config_read(&mut self, result: IoResult) -> SecretNext {
        let config = result
            .child::<RealmConfigDocument, GetConfigError>()
            .map_err(|error| JobError::retryable(error.to_string()))?
            .map_err(|error| JobError::retryable(error.to_string()))?;
        let target = DocumentTarget::Group {
            group_id: self.run.group_id,
        };
        let ctx = PlacementResolutionContext {
            group_id: Some(self.run.group_id),
            metadata_path: None,
        };
        let mut peers: Vec<NodeId> = plan_target_placement(&config, &target, ctx)
            .ok()
            .flatten()
            .map(|plan| plan.holders)
            .unwrap_or_default()
            .into_iter()
            .filter(|node| *node != self.run.node_id)
            .collect();
        for node in config.sync_eligible_nodes().unwrap_or_default() {
            if node != self.run.node_id && !peers.contains(&node) {
                peers.push(node);
            }
        }
        peers.reverse();
        self.next_peer(peers, false)
    }

    fn peer_answered(
        &mut self,
        result: IoResult,
        peer: NodeId,
        rest: Vec<NodeId>,
        transient: bool,
    ) -> SecretNext {
        let reply =
            peer_reply(peer, result).map_err(|error| JobError::retryable(error.to_string()))?;
        match reply {
            Ok(MetadataTransportMessage::WorkflowRunRead {
                result: Ok(Some(auth)),
            }) => {
                self.verify_auth(&auth)?;
                self.check_creator()
            }
            Ok(MetadataTransportMessage::WorkflowRunRead {
                result: Ok(None) | Err(MetadataReadError::Forbidden),
            }) => self.next_peer(rest, transient),
            _ => self.next_peer(rest, true),
        }
    }

    fn owner_entry_read(
        &mut self,
        result: IoResult,
        env_name: String,
        binding: TaskSecretBinding,
        mut reader: EntryReader,
    ) -> SecretNext {
        let event = result
            .event()
            .map_err(|error| JobError::retryable(error.to_string()))?;
        if let Some(effect) = reader
            .step(event, None)
            .map_err(|error| JobError::retryable(error.to_string()))?
        {
            self.step = Step::OwnerEntry {
                env_name,
                binding,
                reader,
            };
            return Ok(Next::Call(IoCall::Effect(Box::new(effect))));
        }
        let Some(entry) = reader.entry().filter(SecretEntry::complete) else {
            let msg = format!("secret `{}` is missing or incomplete", binding.name);
            return self.refuse(&binding, None, "entry", msg);
        };
        let (Some(info), Some(value), Some(kind)) =
            (entry.info.as_ref(), entry.value.as_ref(), entry.kind())
        else {
            let msg = format!("secret `{}` is incomplete", binding.name);
            return self.refuse(&binding, None, "entry", msg);
        };
        let SecretBody::Info(info_body) = &info.body else {
            let msg = format!("secret `{}` is malformed", binding.name);
            return self.refuse(&binding, None, "entry", msg);
        };
        let uses = info_body.uses.clone();
        let candidate = Candidate {
            env_name,
            scope: self.scope_of(binding.scope),
            binding,
            kind: kind.clone(),
            incarnation: Some(entry.lifecycle.stamp.write_id),
            value_id: value.stamp.write_id,
            sealed: SealedValue::Owner(Box::new(entry)),
        };
        self.check_rule(candidate, &uses)
    }

    fn realm_config_read(
        &mut self,
        result: IoResult,
        env_name: String,
        binding: TaskSecretBinding,
    ) -> SecretNext {
        let config = result
            .child::<RealmConfigDocument, GetConfigError>()
            .map_err(|error| JobError::retryable(error.to_string()))?
            .map_err(|error| JobError::retryable(error.to_string()))?;
        let found = config
            .secrets
            .iter()
            .find(|record| record.name == binding.name)
            .and_then(|record| {
                let entry = RealmSecretRef::named(record.value_id).entry;
                let vault = config.vault.iter().find(|held| held.entry == entry)?;
                Some((record.clone(), vault.clone()))
            });
        let Some((record, vault)) = found else {
            let msg = format!("realm secret `{}` is missing", binding.name);
            return self.refuse(&binding, None, "entry", msg);
        };
        let candidate = Candidate {
            env_name,
            scope: SecretScope::Realm,
            binding,
            kind: record.kind,
            incarnation: None,
            value_id: record.value_id,
            sealed: SealedValue::Realm(vault),
        };
        self.check_rule(candidate, &record.uses)
    }

    fn node_record_read(
        &mut self,
        result: IoResult,
        env_name: String,
        binding: TaskSecretBinding,
    ) -> SecretNext {
        let row = result
            .value()
            .map_err(|error| JobError::retryable(error.to_string()))?;
        let Some(record) = row.and_then(|bytes| postcard::from_bytes::<SecretRecord>(&bytes).ok())
        else {
            let msg = format!("node secret `{}` is missing", binding.name);
            return self.refuse(&binding, None, "entry", msg);
        };
        let candidate = Candidate {
            env_name,
            scope: SecretScope::Node,
            binding,
            kind: record.kind,
            incarnation: None,
            value_id: record.value_id,
            sealed: SealedValue::Node(record.value_id),
        };
        self.check_rule(candidate, &record.uses)
    }

    fn policies_read(&mut self, result: IoResult, candidate: Box<Candidate>) -> SecretNext {
        let values = result
            .values()
            .map_err(|error| JobError::retryable(error.to_string()))?;
        let sets = read_policies(self.run.realm_id, Some(self.run.group_id), values)
            .map_err(|error| JobError::retryable(error.to_string()))?;
        self.step = Step::Compile(candidate);
        Ok(Next::Call(sets.compile()))
    }

    fn policies_compiled(&mut self, result: IoResult, candidate: Box<Candidate>) -> SecretNext {
        let policies =
            compiled_policies(result).map_err(|error| JobError::retryable(error.to_string()))?;
        let request = self.policy_request(&candidate);
        if policies.evaluate(&request).is_err() {
            let binding = candidate.binding.clone();
            let msg = format!("secret `{}` denied by request policy", binding.name);
            return self.refuse(&binding, Some(&candidate), "policy", msg);
        }
        let binding = candidate.binding.clone();
        let call = self.audit_write(&binding, Some(&candidate), None)?;
        self.step = Step::Audit(candidate);
        Ok(Next::Call(call))
    }

    fn release_audited(&mut self, result: IoResult, candidate: Box<Candidate>) -> SecretNext {
        result
            .done()
            .map_err(|error| JobError::retryable(error.to_string()))?;
        self.open_candidate(candidate)
    }

    fn refusal_audited(&mut self, result: IoResult, message: String) -> SecretNext {
        let _ = result.done();
        Err(JobError::permanent(message))
    }

    fn secret_opened(&mut self, result: IoResult, candidate: Candidate) -> SecretNext {
        let event = result
            .event()
            .map_err(|error| JobError::retryable(error.to_string()))?;
        match (&candidate.sealed, event) {
            (
                SealedValue::Node(_),
                Event::Storage(StorageEvent::VaultResult {
                    secret: Some(bytes),
                    ..
                }),
            ) => self.decode_opened(candidate, bytes),
            (SealedValue::Node(_), Event::Storage(StorageEvent::VaultResult { .. })) => {
                Err(JobError::permanent("node vault secret value is missing"))
            }
            (_, Event::Storage(StorageEvent::RealmOpened { result: Ok(bytes) })) => {
                self.decode_opened(candidate, bytes)
            }
            (
                _,
                Event::Storage(StorageEvent::RealmOpened {
                    result: Err(RealmVaultError::NoKey),
                }),
            ) => Err(JobError::permanent(
                "vault secrets require a management node or a node-scoped secret",
            )),
            (_, Event::Storage(StorageEvent::RealmOpened { result: Err(error) })) => Err(
                JobError::retryable(format!("could not open vault secret: {error}")),
            ),
            (_, other) => Err(JobError::retryable(format!(
                "unexpected secret storage answer: {}",
                other.label()
            ))),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum SealedValue {
    Owner(Box<SecretEntry>),
    Realm(RealmVaultRecord),
    Node(Ulid),
}

#[derive(Clone, Debug, PartialEq)]
struct Candidate {
    env_name: String,
    binding: TaskSecretBinding,
    scope: SecretScope,
    kind: SecretKind,
    incarnation: Option<Ulid>,
    value_id: Ulid,
    sealed: SealedValue,
}

#[derive(Debug, PartialEq)]
enum Step {
    Idle,
    VerifyRun,
    RunConfig,
    Account,
    Creator,
    PeerRun {
        peer: NodeId,
        rest: Vec<NodeId>,
        transient: bool,
    },
    OwnerEntry {
        env_name: String,
        binding: TaskSecretBinding,
        reader: EntryReader,
    },
    RealmConfig {
        env_name: String,
        binding: TaskSecretBinding,
    },
    NodeRecord {
        env_name: String,
        binding: TaskSecretBinding,
    },
    Policies(Box<Candidate>),
    Compile(Box<Candidate>),
    Audit(Box<Candidate>),
    RefuseAudit(String),
    Open(Box<Candidate>),
}

#[cfg(test)]
#[path = "vault_secrets_tests.rs"]
mod tests;
