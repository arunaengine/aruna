//! Runs a metadata document create: id minting, Profile validation, the retried operation and
//! the projection and materialization wakeups.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::metadata::{MetadataEffect, MetadataError, MetadataEvent};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structured_id::{MetaResourceId, StructuredId};
use aruna_core::types::GroupId;

use crate::metadata::create_document::{
    CreateDocumentError, CreateDocumentOperation, CreateDocumentResult, mint_document_for,
    unexpected,
};
use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::profile::rules::not_profiled_status;
use crate::metadata::profile::validation::{
    MetadataProfilePreview, ProfileAssessOperation, submission_verdict,
};
use crate::metadata::repository::{schedule_materialization, schedule_projection};
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};

/// Mints a metadata document id from the realm config: from a local held bucket and a
/// pre-provisioned binding, or with the blind placement a job-produced or forwarded document
/// uses. Missing holdership or bindings fail closed for routed handling.
#[derive(Debug, PartialEq)]
pub struct DocumentMintOperation {
    actor: Actor,
    group_id: GroupId,
    document_path: String,
    forward_blind: bool,
    ids: IdMint,
    now_ms: u64,
}

impl DocumentMintOperation {
    pub fn local(actor: Actor, group_id: GroupId, document_path: String) -> Self {
        Self {
            actor,
            group_id,
            document_path,
            forward_blind: false,
            ids: IdMint::default(),
            now_ms: 0,
        }
    }

    /// A job-produced document id with the blind placement.
    pub fn job(actor: Actor, group_id: GroupId, document_path: String) -> Self {
        Self {
            actor,
            group_id,
            document_path,
            forward_blind: true,
            ids: IdMint::default(),
            now_ms: 0,
        }
    }
}

impl Operation for DocumentMintOperation {
    type Output = MetaResourceId;
    type Error = CreateDocumentError;

    fn first(&mut self) -> Result<Next<MetaResourceId>, CreateDocumentError> {
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.actor.realm_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<MetaResourceId>, CreateDocumentError> {
        let realm_config = result
            .child::<RealmConfigDocument, GetConfigError>()?
            .map_err(config_error)?;
        let minted = mint_document_for(
            &realm_config,
            &self.actor,
            self.group_id,
            &self.document_path,
            self.forward_blind,
            &mut self.ids,
            self.now_ms,
        )?;
        Ok(Next::Done(minted))
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

/// Maps a realm config read failure into the create error; a missing config fails closed.
fn config_error(error: GetConfigError) -> CreateDocumentError {
    match error {
        GetConfigError::StorageError(error) => error.into(),
        GetConfigError::ConversionError(error) => error.into(),
        GetConfigError::DocumentNotFound => CreateDocumentError::PlacementBindingUnavailable(
            "realm config document missing".to_string(),
        ),
        other => CreateDocumentError::PlacementBindingUnavailable(format!(
            "unexpected storage event reading realm config: {other}"
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum EntryStage {
    Mint,
    Wait,
    Validate,
    Create,
    Failed,
}

/// A metadata document create from its entry: only a local create with the nil id mints one
/// here, supplied and forwarded ids persist. It waits on a busy node. The Profile verdict is
/// enforced before the create runs, retried after lost conflicts, and the drains wake after.
#[derive(Debug, PartialEq)]
pub struct CreateEntryOperation {
    template: Option<CreateDocumentOperation>,
    local_node: Option<NodeId>,
    stage: EntryStage,
    failed: Option<CreateDocumentError>,
}

type EntryTurn = Result<Next<CreateDocumentResult>, CreateDocumentError>;

impl CreateEntryOperation {
    /// `local_node` is this node on the network, which a Profile fetch needs.
    pub fn new(template: CreateDocumentOperation, local_node: Option<NodeId>) -> Self {
        Self {
            template: Some(template),
            local_node,
            stage: EntryStage::Mint,
            failed: None,
        }
    }

    fn template(&mut self) -> Result<&mut CreateDocumentOperation, CreateDocumentError> {
        self.template
            .as_mut()
            .ok_or_else(|| MetadataError::Backend("the create was already started".into()).into())
    }

    fn minted(&mut self, result: IoResult) -> EntryTurn {
        let document_id = result.child::<MetaResourceId, CreateDocumentError>()??;
        self.template()?.config.document_id = document_id.as_ulid();
        self.wait()
    }

    fn wait(&mut self) -> EntryTurn {
        let template = self.template()?;
        let wait = MetadataEffect::AwaitCreate {
            forwarded: template.forwarded,
            refusable: template.refusable,
        };
        self.stage = EntryStage::Wait;
        Ok(Next::Call(metadata_call(wait)))
    }

    fn validate(&mut self) -> EntryTurn {
        let local_node = self.local_node;
        let template = self.template()?;
        template.read_content();
        match &template.config.payload {
            CreateDocumentPayload::RoCrate { jsonld } => {
                let assess = ProfileAssessOperation::write(
                    local_node,
                    template.config.document_id,
                    template.config.group_id,
                    jsonld.clone(),
                )
                .with_root(template.root().cloned());
                self.stage = EntryStage::Validate;
                Ok(Next::Call(IoCall::child(assess)))
            }
            CreateDocumentPayload::Scaffold { .. } => {
                template.route_profile_status =
                    Some(not_profiled_status(template.config.document_id));
                self.create()
            }
        }
    }

    fn validated(&mut self, result: IoResult) -> EntryTurn {
        let assessed = result.child::<MetadataProfilePreview, MetadataError>()?;
        let template = self.template()?;
        let jsonld = match &template.config.payload {
            CreateDocumentPayload::RoCrate { jsonld } => jsonld.as_str(),
            CreateDocumentPayload::Scaffold { .. } => "",
        };
        let status = submission_verdict(assessed, template.config.document_id, jsonld)?;
        template.route_profile_status = Some(status);
        self.create()
    }

    fn create(&mut self) -> EntryTurn {
        let template = self
            .template
            .take()
            .ok_or_else(|| MetadataError::Backend("the create was already started".into()))?;
        let seed = template.config.document_id.to_bytes();
        let create = IoCall::retry_with(move || template.fresh_copy(), &seed);
        self.stage = EntryStage::Create;
        Ok(Next::Call(create))
    }
}

impl Operation for CreateEntryOperation {
    type Output = CreateDocumentResult;
    type Error = CreateDocumentError;

    fn first(&mut self) -> EntryTurn {
        let template = self.template()?;
        if template.forwarded || !template.config.document_id.is_nil() {
            return self.wait();
        }
        let mint = DocumentMintOperation::local(
            template.config.actor.clone(),
            template.config.group_id,
            template.config.document_path.clone(),
        );
        Ok(Next::Call(IoCall::child(mint)))
    }

    fn next(&mut self, result: IoResult) -> EntryTurn {
        let turn = match self.stage {
            EntryStage::Mint => return self.minted(result),
            EntryStage::Wait => {
                return match result.event()? {
                    Event::Metadata(MetadataEvent::CreateNoted) => self.validate(),
                    Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error.into()),
                    other => Err(unexpected("the end of the wait", &other)),
                };
            }
            EntryStage::Validate => self.validated(result),
            EntryStage::Create => created(result),
            EntryStage::Failed => return Err(self.failed.take().ok_or(IoError::Unfinished)?),
        };
        // A create that stored nothing gives its place back, also one another node will store.
        turn.or_else(|error| {
            self.failed = Some(error);
            self.stage = EntryStage::Failed;
            Ok(Next::Call(metadata_call(MetadataEffect::CreateFailed)))
        })
    }
}

fn created(result: IoResult) -> EntryTurn {
    let created = result.child::<CreateDocumentResult, CreateDocumentError>()??;
    Ok(Next::Then {
        output: created,
        calls: vec![
            IoCall::Effect(Box::new(schedule_projection(Duration::ZERO))),
            IoCall::Effect(Box::new(schedule_materialization())),
        ],
    })
}

#[cfg(test)]
mod tests {
    //! Drives the create entry through its mint, Profile verdict and create children without I/O.

    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::metadata::{
        ProfileValidationFinding, ProfileValidationSeverity, ProfileValidationState,
    };
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
    use ulid::Ulid;

    use crate::metadata::create_document::CreateDocumentConfig;
    use crate::metadata::profile::rules::CrateRoot;

    fn actor() -> Actor {
        let realm_id = RealmId::from_bytes([3; 32]);
        Actor {
            node_id: iroh::SecretKey::from_bytes(&[4; 32]).public(),
            user_id: aruna_core::user::id::UserId::local(Ulid::from_parts(1, 1), realm_id),
            realm_id,
        }
    }

    fn config(document_id: Ulid, payload: CreateDocumentPayload) -> CreateDocumentConfig {
        CreateDocumentConfig {
            actor: actor(),
            group_id: Ulid::from_parts(2, 2),
            document_id,
            document_path: "datasets/entry".to_string(),
            public: false,
            payload,
        }
    }

    fn scaffold() -> CreateDocumentPayload {
        CreateDocumentPayload::Scaffold {
            name: "Entry".to_string(),
            description: "Created through the entry".to_string(),
            date_published: "2026-01-01".to_string(),
            license: None,
        }
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn created(document_id: Ulid) -> CreateDocumentResult {
        CreateDocumentResult {
            record: MetadataRegistryRecord {
                realm_id: actor().realm_id,
                group_id: Ulid::from_parts(2, 2),
                document_id,
                document_path: "datasets/entry".to_string(),
                graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
                public: false,
                permission_path: String::new(),
                placement: aruna_core::structs::placement::record::PlacementRef::NIL,
                holder_node_ids: Vec::new(),
                created_at_ms: 1,
                updated_at_ms: 1,
                establishing_event_id: Ulid::from_parts(5, 5),
                last_event_id: Ulid::from_parts(5, 5),
            },
            event_id: Ulid::from_parts(5, 5),
        }
    }

    fn noted() -> IoResult {
        IoResult::Event(Box::new(Event::Metadata(MetadataEvent::CreateNoted)))
    }

    /// The first step of `entry` after its wait.
    fn waited(entry: &mut CreateEntryOperation) -> EntryTurn {
        let wait = MetadataEffect::AwaitCreate {
            forwarded: false,
            refusable: false,
        };
        assert_eq!(entry.first(), Ok(Next::Call(metadata_call(wait))));
        entry.next(noted())
    }

    #[test]
    fn busy_node_first() {
        // The wait comes before any check of the crate, and a refused create checks nothing.
        let payload = CreateDocumentPayload::RoCrate {
            jsonld: "no crate at all".to_string(),
        };
        let mut template = CreateDocumentOperation::new(config(Ulid::from_parts(9, 9), payload));
        template.refusable = true;
        let mut entry = CreateEntryOperation::new(template, None);
        let wait = MetadataEffect::AwaitCreate {
            forwarded: false,
            refusable: true,
        };
        assert_eq!(entry.first(), Ok(Next::Call(metadata_call(wait))));
        let busy = MetadataEvent::Error {
            graph_iri: None,
            error: MetadataError::NodeBusy,
        };
        assert_eq!(
            entry.next(IoResult::Event(Box::new(Event::Metadata(busy)))),
            Err(MetadataError::NodeBusy.into())
        );
    }

    #[test]
    fn other_event_refused() {
        let template = CreateDocumentOperation::new(config(Ulid::from_parts(9, 9), scaffold()));
        let mut entry = CreateEntryOperation::new(template, None);
        entry.first().unwrap();
        let other = Event::Metadata(MetadataEvent::IndexesReady);
        assert!(matches!(
            entry.next(IoResult::Event(Box::new(other))),
            Err(CreateDocumentError::Io(IoError::Unexpected { .. }))
        ));
    }

    #[test]
    fn outsider_returns_place() {
        // A node without the bucket stores nothing: another node creates the document.
        let template = CreateDocumentOperation::new(config(Ulid::from_parts(9, 9), scaffold()));
        let mut entry = CreateEntryOperation::new(template, None);
        waited(&mut entry).unwrap();
        let elsewhere = child(Err::<CreateDocumentResult, _>(
            CreateDocumentError::HoldsNoBucket,
        ));
        assert_eq!(
            entry.next(elsewhere),
            Ok(Next::Call(metadata_call(MetadataEffect::CreateFailed)))
        );
        assert_eq!(entry.next(noted()), Err(CreateDocumentError::HoldsNoBucket));
    }

    #[test]
    fn nil_id_mints() {
        let template = CreateDocumentOperation::new(config(Ulid::nil(), scaffold()));
        let mut entry = CreateEntryOperation::new(template, None);
        assert!(matches!(entry.first(), Ok(Next::Call(IoCall::Child(_)))));
        let refused = child(Err::<MetaResourceId, _>(CreateDocumentError::HoldsNoBucket));
        assert_eq!(entry.next(refused), Err(CreateDocumentError::HoldsNoBucket));
    }

    #[test]
    fn scaffold_create_wakes() {
        // A supplied id persists and a scaffold carries no Profile, so the create runs at once.
        let document_id = Ulid::from_parts(9, 9);
        let template = CreateDocumentOperation::new(config(document_id, scaffold()));
        let mut entry = CreateEntryOperation::new(template, None);
        assert!(matches!(
            waited(&mut entry),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert_eq!(entry.stage, EntryStage::Create);
        let done = child(Ok::<_, CreateDocumentError>(created(document_id)));
        assert_eq!(
            entry.next(done),
            Ok(Next::Then {
                output: created(document_id),
                calls: vec![
                    IoCall::Effect(Box::new(schedule_projection(Duration::ZERO))),
                    IoCall::Effect(Box::new(schedule_materialization())),
                ],
            })
        );
    }

    #[test]
    fn encodes_after_wait() {
        // A busy node may still refuse the create, so its crate is read only after the wait.
        let payload = |id: &str| CreateDocumentPayload::RoCrate {
            jsonld: format!(r#"{{"@graph":[{{"@id":"{id}"}}]}}"#),
        };
        let sent = config(Ulid::from_parts(9, 9), payload("./my file.txt"));
        let mut entry = CreateEntryOperation::new(CreateDocumentOperation::new(sent), None);
        entry.first().unwrap();
        assert_eq!(
            entry.template().unwrap().config.payload,
            payload("./my file.txt")
        );
        entry.next(noted()).unwrap();
        assert_eq!(
            entry.template().unwrap().config.payload,
            payload("./my%20file.txt")
        );
    }

    #[test]
    fn profile_verdict_refuses() {
        let document_id = Ulid::from_parts(9, 9);
        let payload = CreateDocumentPayload::RoCrate {
            jsonld: "{}".to_string(),
        };
        let template = CreateDocumentOperation::new(config(document_id, payload));
        let mut entry = CreateEntryOperation::new(template, None);
        assert!(matches!(
            waited(&mut entry),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert_eq!(entry.stage, EntryStage::Validate);
        let mut status = not_profiled_status(document_id);
        status.state = ProfileValidationState::Invalid;
        status.findings = vec![ProfileValidationFinding {
            code: "constraint_violation".to_string(),
            severity: ProfileValidationSeverity::Violation,
            focus_node: None,
            path: None,
            rule: "sh:minCount".to_string(),
            message: "missing".to_string(),
            profile_revision: None,
            completeness: aruna_core::metadata::ProfileValidationCompleteness::Complete,
        }];
        let preview = MetadataProfilePreview {
            status,
            structural_violations: Vec::new(),
        };
        let failed = Ok(Next::Call(metadata_call(MetadataEffect::CreateFailed)));
        assert_eq!(entry.next(child(Ok::<_, MetadataError>(preview))), failed);
        assert!(matches!(
            entry.next(noted()),
            Err(CreateDocumentError::MetadataError(
                MetadataError::ProfileValidation(_)
            ))
        ));
    }

    // The Profile check gets the root as the create read it, so no tag is lost between them.
    #[test]
    fn check_knows_root() {
        let jsonld = r#"{
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {"@id": "ro-crate-metadata.json", "about": {"@id": "./"}},
                {"@id": "./", "conformsTo": [{"@id": "https://example.test/one"}, {"@id": "https://example.test/two"}]}
            ]
        }"#;
        let root = CrateRoot::read(jsonld).unwrap();
        assert_eq!(root.tags.len(), 2);
        let payload = CreateDocumentPayload::RoCrate {
            jsonld: jsonld.to_string(),
        };
        let template = CreateDocumentOperation::new(config(Ulid::from_parts(9, 9), payload));
        let mut entry = CreateEntryOperation::new(template, None);
        let Ok(Next::Call(check)) = waited(&mut entry) else {
            panic!("expected the Profile check");
        };
        let template = entry.template().unwrap();
        assert_eq!(template.route_profile_status, None);
        assert_eq!(template.fresh_copy().root(), Some(&root));
        assert!(format!("{check:?}").contains(&format!("{:?}", Some(root))));
    }

    #[test]
    fn job_mint_blind() {
        let mut mint =
            DocumentMintOperation::job(actor(), Ulid::from_parts(2, 2), "jobs/out".into());
        assert!(mint.forward_blind);
        assert!(matches!(mint.first(), Ok(Next::Call(IoCall::Child(_)))));
        let missing = child(Err::<RealmConfigDocument, _>(
            GetConfigError::DocumentNotFound,
        ));
        assert!(matches!(
            mint.next(missing),
            Err(CreateDocumentError::PlacementBindingUnavailable(_))
        ));
    }
}
