//! Counts a group's documents by their purpose.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::entity_patch::DCTERMS_CONFORMS_IRI;
use std::sync::Arc;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::metadata::api::DocumentCounts;
use aruna_core::metadata::graph_scope::{GraphScope, RecordCheck};
use aruna_core::metadata::record_counts::RecordCounts;
use aruna_core::metadata::{MetadataEffect, MetadataError, MetadataEvent, MetadataQueryResults};
use aruna_core::operation::Operation;
use aruna_core::placement::cover::ShardSet;
use aruna_core::types::GroupId;

use super::api::MetadataApiError;
use crate::metadata::profile::rules::PROFILE_TYPE_IRI;
use crate::metadata::record_counts::RecordCountsOperation;
use crate::metadata::registry_cache::cache_answer;
use crate::metadata::visible_scope::RECHECK_TRIES;
use aruna_core::metadata::CRATE_PROFILE_IRI;

type CountTurn = Result<Next<Option<DocumentCounts>>, MetadataApiError>;

#[derive(Debug, PartialEq)]
enum PurposeStage {
    Documents,
    Profiles,
    Runs,
}

/// Counts of one group's live metadata documents this node holds, those of the given shards only.
/// The root RO-Crate entity of a document tells its purpose, which the graph store finds through
/// its indexes, so only profiles and process runs are looked at. A document whose graph is not
/// there yet counts as a dataset. `None` without a metadata subsystem.
#[derive(Debug, PartialEq)]
pub struct GroupPurposeOperation {
    group_id: GroupId,
    shards: Option<ShardSet>,
    counts: DocumentCounts,
    tries: u32,
    stage: PurposeStage,
}

impl GroupPurposeOperation {
    pub fn new(group_id: GroupId, shards: Option<ShardSet>) -> Self {
        Self {
            group_id,
            shards,
            counts: DocumentCounts::default(),
            tries: 0,
            stage: PurposeStage::Documents,
        }
    }

    fn count_profiles(&mut self) -> CountTurn {
        self.stage = PurposeStage::Profiles;
        self.count(format!("?g a <{PROFILE_TYPE_IRI}>"))
    }

    fn count_runs(&mut self) -> CountTurn {
        self.stage = PurposeStage::Runs;
        // A profile may conform to the process run crate as well, and stays a profile.
        self.count(format!(
            "?g <{DCTERMS_CONFORMS_IRI}> <{CRATE_PROFILE_IRI}> \
             FILTER NOT EXISTS {{ ?g a <{PROFILE_TYPE_IRI}> }}"
        ))
    }

    /// Counts the documents of the group whose root entity matches `pattern`.
    fn count(&self, pattern: String) -> CountTurn {
        let (group_id, shards) = (self.group_id, self.shards.clone());
        let check = RecordCheck::new(move |record| {
            record.group_id == group_id
                && (shards.as_ref()).is_none_or(|shards| shards.contains(&record.placement))
        });
        let count = MetadataEffect::QueryScope {
            scope: GraphScope::Checked(check),
            sparql: format!(
                "SELECT (COUNT(DISTINCT ?g) AS ?documents) WHERE {{ GRAPH ?g {{ {pattern} }} }}"
            ),
        };
        Ok(Next::Call(IoCall::from(Effect::Metadata(count))))
    }

    /// The answer to a count, or `None` when the count runs again since a document changed.
    fn counted(&mut self, result: IoResult) -> Result<Option<u64>, MetadataApiError> {
        let unavailable = |_| MetadataApiError::ServiceUnavailable;
        match cache_answer(result).map_err(unavailable)? {
            MetadataEvent::QueryResult {
                results: MetadataQueryResults::Solutions(rows),
            } => {
                let count = rows.first().and_then(|row| row.get("documents"));
                let digits = count.map(|count| count.trim_start_matches('"'));
                let digits = digits.and_then(|count| count.split('"').next());
                let count = digits.and_then(|digits| digits.parse().ok());
                count.map(Some).ok_or(MetadataApiError::ServiceUnavailable)
            }
            MetadataEvent::ScopeMoved if self.tries < RECHECK_TRIES => {
                self.tries += 1;
                Ok(None)
            }
            _ => Err(MetadataApiError::ServiceUnavailable),
        }
    }
}

impl Operation for GroupPurposeOperation {
    type Output = Option<DocumentCounts>;
    type Error = MetadataApiError;

    fn first(&mut self) -> CountTurn {
        let counts = RecordCountsOperation::new(Some(self.group_id));
        Ok(Next::Call(IoCall::child(counts)))
    }

    fn next(&mut self, result: IoResult) -> CountTurn {
        match self.stage {
            PurposeStage::Documents => {
                let counts = match result.child::<Arc<RecordCounts>, MetadataError>()? {
                    Ok(counts) => counts.of_group(self.group_id, self.shards.as_ref()),
                    Err(MetadataError::HandleMissing) => return Ok(Next::Done(None)),
                    Err(MetadataError::LocalUnavailable(_)) => {
                        return Err(MetadataApiError::ServiceUnavailable);
                    }
                    Err(error) => return Err(MetadataApiError::Internal(error.to_string())),
                };
                self.counts.documents = counts.total();
                match self.counts.documents {
                    0 => Ok(Next::Done(Some(DocumentCounts::default()))),
                    _ => self.count_profiles(),
                }
            }
            PurposeStage::Profiles => match self.counted(result)? {
                Some(profiles) => {
                    self.counts.profiles = profiles;
                    self.count_runs()
                }
                None => self.count_profiles(),
            },
            PurposeStage::Runs => match self.counted(result)? {
                Some(runs) => {
                    self.counts.process_runs = runs;
                    let others = runs + self.counts.profiles;
                    self.counts.datasets = self.counts.documents.saturating_sub(others);
                    Ok(Next::Done(Some(self.counts)))
                }
                None => self.count_runs(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use aruna_runner::testing::write_entries;
    use std::sync::Arc;

    use aruna_core::events::Event;
    use aruna_core::keyspaces::GROUP_KEYSPACE;
    use aruna_core::metadata::{
        ApplyRoCrateRequest, MetadataEffect, MetadataEvent, MetadataGraphPolicy,
        MetadataRequestDurability,
    };
    use aruna_core::storage_entries::registry_write_entries;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::Group;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
    use aruna_core::types::GroupId;
    use aruna_storage::storage::handle::StorageHandle;
    use aruna_storage::storage::memory::MemoryStorage;
    use byteview::ByteView;
    use tempfile::{TempDir, tempdir};
    use ulid::Ulid;

    use super::*;
    use serde_json::Value;

    use crate::metadata::realm_counts::{RealmDocumentsOperation, RealmGroupsOperation};
    use aruna_runner::driver::{DriverContext, drive};

    const REALM_SEED: [u8; 32] = [7u8; 32];

    async fn count_group_purpose(
        context: &DriverContext,
        group_id: GroupId,
    ) -> Result<Option<DocumentCounts>, MetadataApiError> {
        drive(GroupPurposeOperation::new(group_id, None), context).await
    }

    struct Fixture {
        _storage_dir: TempDir,
        _metadata_dir: TempDir,
        storage: StorageHandle,
        context: Arc<DriverContext>,
        realm_id: RealmId,
    }

    fn setup_fixture() -> Fixture {
        let storage_dir = tempdir().expect("temp dir");
        let metadata_dir = tempdir().expect("metadata dir");
        let storage = MemoryStorage::open();
        let node_id = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
        let graph_handle = aruna_rdf_graph::GraphHandle::open(
            metadata_dir.path(),
            node_id,
            None,
            storage.clone(),
            aruna_rdf_graph::GraphOptions::default(),
        )
        .expect("metadata handle opens");
        storage.install_metadata_indexes(metadata_dir.path());
        let context = Arc::new(DriverContext {
            storage_handle: storage.clone(),
            net_handle: None,
            blob_handle: None,
            graph_handle: Some(graph_handle),
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        Fixture {
            _storage_dir: storage_dir,
            _metadata_dir: metadata_dir,
            storage,
            context,
            realm_id: RealmId::from_bytes(REALM_SEED),
        }
    }

    fn registry_record(
        realm_id: RealmId,
        group_id: GroupId,
        public: bool,
    ) -> MetadataRegistryRecord {
        registry_record_at(realm_id, group_id, public, None)
    }

    fn registry_record_at(
        realm_id: RealmId,
        group_id: GroupId,
        public: bool,
        path: Option<&str>,
    ) -> MetadataRegistryRecord {
        let document_id = Ulid::generate();
        let path = path
            .map(str::to_string)
            .unwrap_or_else(|| format!("datasets/{document_id}"));
        MetadataRegistryRecord {
            realm_id,
            group_id,
            document_id,
            document_path: path.clone(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public,
            permission_path: MetadataRegistryRecord::permission_path_for(
                &realm_id,
                group_id,
                &path,
                document_id,
            ),
            placement: PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: Ulid::nil(),
            last_event_id: Ulid::nil(),
        }
    }

    async fn write_record(fixture: &Fixture, record: &MetadataRegistryRecord) {
        write_entries(
            &fixture.storage,
            registry_write_entries(record).expect("registry entries"),
        )
        .await;
    }

    async fn write_rocrate(
        fixture: &Fixture,
        record: &MetadataRegistryRecord,
        root_type: Value,
        conforms_to: Option<&str>,
    ) {
        let mut root = serde_json::json!({
            "@id": record.graph_iri,
            "@type": root_type,
            "name": "Purpose fixture",
            "description": "Classification comes from this root",
            "datePublished": "2026-08-19",
            "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
        });
        if let Some(profile) = conforms_to {
            root.as_object_mut().unwrap().insert(
                "purposeProfile".to_string(),
                serde_json::json!({"@id": profile}),
            );
        }
        let jsonld = serde_json::json!({
            "@context": [
                "https://w3id.org/ro/crate/1.2/context",
                {"purposeProfile": {"@id": DCTERMS_CONFORMS_IRI, "@type": "@id"}}
            ],
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                    "about": {"@id": record.graph_iri}
                },
                root
            ]
        });
        match aruna_runner::testing::send_metadata_effect(
            &fixture.context,
            MetadataEffect::ApplyRoCrate {
                request: ApplyRoCrateRequest {
                    graph_iri: record.graph_iri.clone(),
                    jsonld: jsonld.to_string(),
                    policy: MetadataGraphPolicy {
                        public: true,
                        permission_paths: Vec::new(),
                    },
                    durability: MetadataRequestDurability::Durable,
                    deterministic_actor: None,
                },
            },
        )
        .await
        {
            Event::Metadata(MetadataEvent::ApplyRoCrateResult { .. }) => {}
            other => panic!("unexpected metadata event: {other:?}"),
        }
        write_record(fixture, record).await;
    }

    #[tokio::test]
    async fn counts_realm_total() {
        // Private documents and groups the caller holds no role in still count.
        let fixture = setup_fixture();
        let first_group = Ulid::generate();
        let second_group = Ulid::generate();
        for record in [
            registry_record(fixture.realm_id, first_group, false),
            registry_record(fixture.realm_id, first_group, true),
            registry_record(fixture.realm_id, second_group, false),
        ] {
            write_record(&fixture, &record).await;
        }

        assert_eq!(
            drive(RealmDocumentsOperation::new(None), &fixture.context)
                .await
                .expect("count succeeds"),
            Some(3)
        );
    }

    #[tokio::test]
    async fn counts_realm_groups() {
        let fixture = setup_fixture();
        let owner = aruna_core::user::id::UserId::nil(fixture.realm_id);
        let actor = Actor {
            node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
            user_id: owner,
            realm_id: fixture.realm_id,
        };
        let local = Group {
            display_name: "local".to_string(),
            group_id: Ulid::generate(),
            realm_id: fixture.realm_id,
            roles: Default::default(),
            owner,
        };
        let foreign_realm = RealmId::from_bytes([9u8; 32]);
        let foreign = Group {
            display_name: "foreign".to_string(),
            group_id: Ulid::generate(),
            realm_id: foreign_realm,
            roles: Default::default(),
            owner: aruna_core::user::id::UserId::nil(foreign_realm),
        };
        write_entries(
            &fixture.storage,
            vec![
                (
                    GROUP_KEYSPACE,
                    ByteView::from(local.group_id.to_bytes().to_vec()),
                    ByteView::from(local.to_bytes(&actor).unwrap()),
                ),
                (
                    GROUP_KEYSPACE,
                    ByteView::from(foreign.group_id.to_bytes().to_vec()),
                    ByteView::from(foreign.to_bytes(&actor).unwrap()),
                ),
            ],
        )
        .await;

        assert_eq!(
            drive(
                RealmGroupsOperation::new(fixture.realm_id),
                &fixture.context
            )
            .await
            .expect("group count succeeds"),
            1
        );
    }

    #[tokio::test]
    async fn group_purpose_counts() {
        let fixture = setup_fixture();
        let group_id = Ulid::generate();
        // Deliberately misleading paths prove that classification does not use
        // the storage path. Profile also conforms to Process Run and must win.
        let profile = registry_record_at(
            fixture.realm_id,
            group_id,
            true,
            Some("runs/looks-like-process"),
        );
        let process_run = registry_record_at(
            fixture.realm_id,
            group_id,
            true,
            Some("profiles/looks-like-profile"),
        );
        let dataset =
            registry_record_at(fixture.realm_id, group_id, true, Some("runs/plain-dataset"));
        write_rocrate(
            &fixture,
            &profile,
            serde_json::json!(["Dataset", PROFILE_TYPE_IRI]),
            Some(CRATE_PROFILE_IRI),
        )
        .await;
        write_rocrate(
            &fixture,
            &process_run,
            serde_json::json!("Dataset"),
            Some(CRATE_PROFILE_IRI),
        )
        .await;
        write_rocrate(&fixture, &dataset, serde_json::json!("Dataset"), None).await;

        assert_eq!(
            count_group_purpose(&fixture.context, group_id)
                .await
                .expect("purpose count succeeds"),
            Some(DocumentCounts {
                documents: 3,
                datasets: 1,
                profiles: 1,
                process_runs: 1,
            })
        );
    }

    #[tokio::test]
    async fn unconfigured_reports_none() {
        // An absent count must stay distinguishable from zero documents.
        let context = DriverContext {
            storage_handle: MemoryStorage::open(),
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        };

        assert_eq!(
            drive(RealmDocumentsOperation::new(None), &context)
                .await
                .expect("count succeeds"),
            None
        );
        assert_eq!(
            count_group_purpose(&context, Ulid::generate())
                .await
                .expect("unconfigured purpose count succeeds"),
            None
        );
    }
}
