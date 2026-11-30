//! Defines the metadata transport messages and their framed read and write helpers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::{Duration, SystemTime};

use crate::admin_documents::{AdminDocumentClock, AdminDocumentEvent};
use crate::audit::{AuditPageRequest, AuditPageResponse, MAX_PAGE_BYTES};
use crate::calls::{IoCall, IoError, IoResult};
use crate::document::DocumentTarget;
use crate::effects::{Effect, NetEffect};
use crate::effects::{FetchCursor, JobRecordFrame, LaunchFrame, PageLimit, ReceiptFrame};
use crate::effects::{FrameShape, MetadataRequestEffect};
use crate::events::{Event, NetEvent, PeerRequestError};
use crate::events::{JobRecordPage, JobRecordRejection, LaunchDecline};
use crate::id::NodeId;
use crate::metadata::{
    MetadataBatch, MetadataBatchSource, MetadataError, MetadataQueryResults, MetadataSearchHit,
    ProfileValidationFinding, ProfileValidationStatus,
};
use crate::structs::execution::job::family::SubmissionId;
use crate::structs::identity::group::{Group, GroupAuthorizationDocument};
use crate::structs::path_claim::PathClaimRecord;
use crate::structs::persistent_id::{PersistentIdFailure, PersistentIdMapping};
use crate::structs::placement::policy::document::PlacementPolicyDocument;
use crate::structs::placement::policy::{PlacementPolicy, PlacementPolicyRef};
use crate::structs::placement::record::PlacementRef;
use crate::structs::storage::distribution::DistributionRevision;
use crate::structs::storage::distribution::capacity::RangeSize;
use crate::structs::storage::distribution::request::{DistributionRequest, PublishRefusal};
use crate::structs::storage::distribution::snapshot::SignedSnapshot;
use crate::structs::storage::distribution::source_root::HandedImport;
use crate::structs::storage::distribution::statement::SignedStatement;
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::structs::storage::node_info::NodeInfoDocument;
use crate::structs::sync_relationship::SyncRelationship;
use crate::structs::synced_folder::{
    SyncListCursor, SyncPageLimit, SyncPull, SyncPullStatus, SyncRefusal, SyncVersionPage,
};
use crate::types::GroupId;
use crate::user::id::UserId;
use craqle::GraphReplicaSnapshot;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::job_request::SubmissionRequest;
use crate::jobs::{SubmissionAck, SubmissionRefusal};
use crate::metadata::api::{
    CreateDocumentPayload, ReferenceNodeExecution, ReferenceNodeRequest, RoCrateExportView,
    UpdateDocumentMutation,
};
use crate::request_policy::PolicyRequestExtras;
use crate::search::{BucketPage, ObjectKeyMatch, SearchNodePage};
use crate::structs::storage::release::{HolderAnswer, HolderAsk};

use crate::metadata::AuthToken;

pub const MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;
const AUDIT_FRAME_OVERHEAD: usize = 256;
pub const INBOUND_FRAME_BYTES: usize = 64 * 1024 * 1024;
pub const STANDARD_FRAME: u8 = 0;
pub const AUDIT_FRAME: u8 = 1;
pub const POSTCARD_VARIANT_BYTES: usize = 5;
pub const AUDIT_REQUEST_VARIANT: u32 = 31;
const AUDIT_RESPONSE_VARIANT: u32 = 32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataPathCandidate {
    pub claim: PathClaimRecord,
    pub record: Option<MetadataRegistryRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataPathWinner {
    pub realm_id: crate::structs::identity::realm::RealmId,
    pub group_id: GroupId,
    pub document_id: Ulid,
    pub document_path: String,
    pub graph_iri: String,
    pub public: bool,
    pub replicas: usize,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataPathResolution {
    pub winner: MetadataPathWinner,
    pub conflicts: Vec<Ulid>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MetadataTransportMessage {
    QueryGraphs {
        auth_token: Option<AuthToken>,
        graph_iris: Option<Vec<String>>,
        sparql: String,
    },
    QueryResults {
        result: Result<MetadataQueryResults, MetadataReadError>,
    },
    SearchGraphs {
        auth_token: Option<AuthToken>,
        graph_iris: Option<Vec<String>>,
        query: String,
        limit: usize,
        group_id: Option<GroupId>,
        watermark: Option<super::rank::SearchWatermark>,
    },
    SearchResults {
        result: Result<Vec<MetadataSearchHit>, MetadataReadError>,
    },
    /// A metadata write that arrived at a node holding none of the document's
    /// bucket, forwarded to a holder. The payload mirrors the HTTP request
    /// and `auth_token` lets the holder re-run the origin's permission checks.
    ForwardCreateDocument {
        auth_token: Option<AuthToken>,
        config_digest: [u8; 32],
        group_id: GroupId,
        document_id: Ulid,
        document_path: String,
        public: bool,
        payload: CreateDocumentPayload,
        /// The author's commit message for the document's ARC snapshot.
        commit_message: Option<String>,
    },
    ForwardUpdateDocument {
        auth_token: Option<AuthToken>,
        config_digest: [u8; 32],
        document_id: Ulid,
        /// `None` leaves the holder's current visibility untouched: the origin's
        /// record copy may be stale, so only an explicit request value travels.
        public: Option<bool>,
        mutation: UpdateDocumentMutation,
        /// The holder refuses the update when the document moved past this event.
        expected_revision: Option<Ulid>,
        commit_message: Option<String>,
    },
    ForwardDeleteDocument {
        auth_token: Option<AuthToken>,
        config_digest: [u8; 32],
        document_id: Ulid,
    },
    ForwardedRecord {
        record: Box<MetadataRegistryRecord>,
    },
    ForwardedDelete,
    Reject(String),
    /// A permanent update validation failure. Appended after `Reject` so the
    /// postcard discriminants of existing control messages remain stable.
    #[serde(rename = "ForwardedUpdateInvalidInput")]
    UpdateInvalidInput {
        message: String,
    },
    FilteredSearchGraphs {
        auth_token: Option<AuthToken>,
        graph_iris: Option<Vec<String>>,
        query: String,
        limit: usize,
        predicate_iri: String,
        object_iri: String,
        group_id: Option<GroupId>,
        watermark: Option<super::rank::SearchWatermark>,
    },
    SearchBuckets {
        auth_token: Option<AuthToken>,
        query: String,
        /// Admits a bucket by READ on this key or key prefix inside it instead of on its root.
        key: Option<String>,
        /// An MCP tool's policy context whose policies must also allow each hit.
        extras: Option<crate::request_policy::PolicyRequestExtras>,
        limit: usize,
        group_id: Option<GroupId>,
        /// Continues after this bucket name or this node's sealed scan position.
        start_after: Option<Vec<u8>>,
        /// Only buckets whose metadata marks them as a database.
        database: bool,
    },
    BucketSearchResults {
        result: Result<BucketPage, MetadataReadError>,
    },
    CreateSyncMirror {
        auth_token: Option<AuthToken>,
        source_group_id: GroupId,
        relationship: Box<SyncRelationship>,
        extras: PolicyRequestExtras,
    },
    DeleteSyncMirror {
        auth_token: Option<AuthToken>,
        relationship: Box<SyncRelationship>,
        extras: PolicyRequestExtras,
        /// The source rolls back the mirror of a create that never activated.
        rollback: bool,
    },
    SyncMirrorCreated,
    SyncMirrorDeleted,
    ForwardReadDocument {
        auth_token: Option<AuthToken>,
        config_digest: [u8; 32],
        document_id: Ulid,
    },
    ForwardedRead {
        result: Result<Box<MetadataRegistryRecord>, MetadataReadError>,
    },
    ForwardPathLookup {
        auth_token: Option<AuthToken>,
        group_id: GroupId,
        document_path: String,
        config_digest: [u8; 32],
    },
    ForwardedPathLookup {
        result: Result<Vec<MetadataPathCandidate>, MetadataReadError>,
    },
    ForwardedWriteDenied {
        error: WriteAuthError,
    },
    ForwardPathResolution {
        auth_token: Option<AuthToken>,
        group_id: GroupId,
        document_path: String,
        config_digest: [u8; 32],
    },
    ForwardedPathResolution {
        result: Result<Box<MetadataPathResolution>, MetadataReadError>,
    },
    #[serde(rename = "ForwardedWriteNotFound")]
    WriteNotFound,
    ForwardedWriteUnavailable,
    /// An RO-Crate export forwarded to a holder with the caller's bearer or
    /// peer-attested internal principal for another READ check.
    ForwardExportDocument {
        auth_token: Option<AuthToken>,
        config_digest: [u8; 32],
        document_id: Ulid,
        view: RoCrateExportView,
        metadata_bytes: u64,
        limit: Option<usize>,
        offset: Option<usize>,
        after: Option<String>,
    },
    ForwardedExport {
        result: Result<u64, MetadataReadError>,
    },
    QueryDocument {
        auth_token: Option<AuthToken>,
        config_digest: [u8; 32],
        document_id: Ulid,
        sparql: String,
    },
    DocumentQueryResults {
        result: Result<MetadataQueryResults, MetadataReadError>,
    },
    /// A request for one node's local page of a group's audit trail. Appended
    /// last so existing control-message discriminants stay stable.
    ForwardAuditPage {
        request: AuditPageRequest,
    },
    ForwardedAuditPage {
        result: Result<AuditPageResponse, MetadataReadError>,
    },
    /// A User-kind node forwards a bearer-token revocation to a node that may
    /// publish realm administration events.
    ForwardTokenRevocation {
        auth_token: AuthToken,
        token: crate::compute::Secret,
    },
    ForwardedTokenRevoked,
    #[serde(rename = "ForwardedTokenRevocationCapacity")]
    TokenRevocationCapacity,
    #[serde(rename = "ForwardedMetadataHistoryCapacity")]
    MetadataHistoryCapacity,
    /// A PID mapping transition or landing resolution routed to a document
    /// holder, which is the mapping's authority. Appended last so the postcard
    /// variant indices the frame classifier depends on stay stable.
    ForwardPersistentId {
        auth_token: Option<AuthToken>,
        config_digest: [u8; 32],
        document_id: Ulid,
        request: PersistentIdRequest,
    },
    ForwardedPersistentId {
        result: Result<PersistentIdOutcome, MetadataReadError>,
    },
    /// One immutable policy document asked of a holder the requester resolved
    /// from the policy id. Appended last so existing variant indices stay stable.
    ForwardPlacementPolicy {
        policy_ref: PlacementPolicyRef,
    },
    /// `Ok(None)` means this holder has no such document; it never means the
    /// policy does not exist.
    ForwardedPlacementPolicy {
        result: Result<Option<Box<PlacementPolicyDocument>>, MetadataReadError>,
    },
    /// A realm-admin publication routed to a holder of the policy's bucket,
    /// because only a holder may commit the immutable document. Appended last so
    /// existing variant indices stay stable.
    #[serde(rename = "ForwardCreatePlacementPolicy")]
    ForwardCreatePolicy {
        auth_token: Option<AuthToken>,
        policy: Box<PlacementPolicy>,
        created_at_ms: u64,
    },
    /// The document the holder committed, or the identical one it already had.
    #[serde(rename = "ForwardedPlacementPolicyCreated")]
    PlacementPolicyCreated {
        document: Box<PlacementPolicyDocument>,
    },
    /// One immutable job-family record offered to a holder of the family
    /// placement. The peer is only a relay: the frame is bounded at decode and
    /// keeps its own publisher. Appended last to keep variant indices stable.
    ForwardJobRecord {
        placement: PlacementRef,
        record: Box<JobRecordFrame>,
        /// Records sent along, such as the spec the record binds.
        attached: Vec<JobRecordFrame>,
    },
    /// `Ok` means the holder durably accepted or already had the record.
    ForwardedJobRecord {
        result: Result<(), JobRecordRejection>,
    },
    /// A bounded page of one submission's immutable records read from a holder.
    #[serde(rename = "ForwardJobRecordPage")]
    ForwardRecordPage {
        placement: PlacementRef,
        submission_id: SubmissionId,
        /// `None` reads every request family of the submission.
        request_digest: Option<[u8; 32]>,
        cursor: Option<FetchCursor>,
        limit: PageLimit,
    },
    #[serde(rename = "ForwardedJobRecordPage")]
    ForwardedRecordPage {
        result: Result<JobPageReply, JobRecordRejection>,
    },
    /// One scheduler's launch offer to an execution target. It carries no
    /// caller token: the target verifies the signed launch itself.
    ForwardLaunchOffer {
        launch: Box<LaunchFrame>,
    },
    ForwardedLaunchOffer {
        result: Result<Box<ReceiptFrame>, LaunchDecline>,
    },
    /// One complete external submission forwarded a single hop to an observed
    /// family holder with the ingress-preassigned identity; the holder
    /// revalidates the caller and recomputes it. Appended to keep indices stable.
    ForwardJobSubmission {
        auth_token: AuthToken,
        submission_id: SubmissionId,
        request: Box<SubmissionRequest>,
    },
    ForwardedJobSubmission {
        result: Result<SubmissionAck, SubmissionRefusal>,
    },
    /// Authenticated live-head object inventory search. These variants are
    /// appended so every pre-existing transport discriminant remains stable.
    SearchObjects {
        auth_token: Option<AuthToken>,
        query: String,
        key_match: ObjectKeyMatch,
        bucket: Option<String>,
        limit: usize,
        start_after: Option<Vec<u8>>,
        as_of: SystemTime,
    },
    ObjectSearchResults {
        result: Result<SearchNodePage, MetadataReadError>,
    },
    /// A structured Profile gate rejection returned by a holder.
    /// Appended after the object-search variants so every existing postcard
    /// discriminant, including theirs, remains stable.
    ForwardedProfileValidation {
        findings: Vec<ProfileValidationFinding>,
    },
    /// Read or deterministically recompute a document's revision-bound Profile
    /// status on a holder, under the caller's READ authority.
    #[serde(rename = "ForwardProfileValidationStatus")]
    ForwardValidationStatus {
        auth_token: Option<AuthToken>,
        config_digest: [u8; 32],
        document_id: Ulid,
        revalidate: bool,
    },
    #[serde(rename = "ForwardedProfileValidationStatus")]
    ForwardedValidationStatus {
        result: Result<Box<ProfileValidationStatus>, MetadataReadError>,
    },
    /// One node's exact-IRI backlink and location-impact partition. Appended after
    /// the existing tail variants so all prior postcard discriminants remain stable.
    ReferencePreflight {
        auth_token: Option<AuthToken>,
        request: Box<ReferenceNodeRequest>,
    },
    ReferencePreflightResults {
        result: Result<Box<ReferenceNodeExecution>, MetadataReadError>,
    },
    /// An administrative event whose origin holds none of the target's shard,
    /// relayed to a holder by origin-signed envelope; no caller token, as every
    /// receiver re-authorizes against the origin. Appended to keep indices stable.
    ForwardAdminEvent {
        target: DocumentTarget,
        event: Box<AdminDocumentEvent>,
        placement: PlacementRef,
        origin_signature: iroh::Signature,
    },
    #[serde(rename = "ForwardedAdminEventQueued")]
    AdminEventQueued,
    /// A User node cannot originate a realm administrative event, so its local
    /// group create travels to a sync-eligible ingress under the caller's own
    /// token. That ingress authorizes the caller and originates the event.
    ForwardGroupCreate {
        auth_token: Option<AuthToken>,
        display_name: String,
    },
    ForwardedGroupCreated {
        group: Box<Group>,
        authorization: Box<GroupAuthorizationDocument>,
    },
    #[serde(rename = "ForwardedGroupCreateConflict")]
    GroupCreateConflict {
        reason: String,
    },
    /// One device version a synced folder asks its realm node to pull and commit
    /// as the owner; the realm node reads it back from the device and writes its
    /// own copy, so the device never pushes. Appended to keep indices stable.
    ForwardSyncPull {
        auth_token: AuthToken,
        pull: Box<SyncPull>,
    },
    /// Answers a pull request and each poll of it.
    ForwardedSyncPull {
        status: SyncPullStatus,
    },
    /// Bounded listing of the current heads under one bucket prefix, served as
    /// a routed read with the requesting owner's authority.
    ForwardListVersions {
        auth_token: AuthToken,
        bucket: String,
        prefix: String,
        cursor: Option<SyncListCursor>,
        limit: SyncPageLimit,
    },
    ForwardedVersions {
        result: Result<SyncVersionPage, SyncRefusal>,
    },
    /// The realm-wide documents a device asks a realm node for. A device takes
    /// no part in document sync, so this routed read is how the configuration
    /// it is judged by - revocations included - reaches it.
    FetchRealmDocuments {
        auth_token: AuthToken,
    },
    FetchedRealmDocuments {
        result: Result<RealmDocuments, SyncRefusal>,
    },
    /// The state a device seeds or refreshes one metadata replica from. A
    /// device holds no bucket, so this routed read is how the OR-Set graph, the
    /// registry record and the displayed render reach it.
    FetchGraphState {
        auth_token: AuthToken,
        document_id: Ulid,
    },
    FetchedGraphState {
        result: Result<Box<GraphState>, SyncRefusal>,
    },
    /// An edit a device already applied to its replica. The holder appends it
    /// as an `ApplyBatch` event unchanged, so both sides converge on the same
    /// OR-Set state whatever else happened meanwhile.
    ForwardApplyBatch {
        auth_token: AuthToken,
        config_digest: [u8; 32],
        document_id: Ulid,
        batch: Box<MetadataBatch>,
        authored: MetadataBatchSource,
    },
    ForwardedApplyBatch {
        result: Result<Box<MetadataRegistryRecord>, SyncRefusal>,
    },
    ForwardCreateBucket {
        auth_token: AuthToken,
        bucket: String,
        group_id: GroupId,
    },
    ForwardedBucketCreated {
        result: Result<(), SyncRefusal>,
    },
    /// One registered Profile document a holder serves for validation. No caller
    /// token: the responder admits infrastructure peers only and serves nothing
    /// outside `profiles/`. Appended last to keep postcard discriminants stable.
    ForwardExportProfile {
        config_digest: [u8; 32],
        profile_id: Ulid,
        expected_revision: Ulid,
    },
    GroupDeletion {
        auth_token: Option<AuthToken>,
        action: crate::structs::identity::group_delete::GroupDeleteAction,
    },
    GroupDeletionResult {
        result: Result<
            Option<crate::structs::identity::group_delete::GroupDeleteProof>,
            crate::structs::identity::group_delete::GroupDeletionError,
        >,
    },
    /// Readable documents in the node's reverse index that hold one external identifier.
    LookupIdentifier {
        auth_token: Option<AuthToken>,
        kind: crate::structs::secondary_id::SecondaryIdKind,
        value: String,
        endpoint: Option<String>,
    },
    IdentifierMatches {
        result: Result<Vec<crate::metadata::api::IdentifierMatch>, MetadataReadError>,
    },
    /// A forwarded update refused because the document moved past the expected revision.
    ForwardedRevisionConflict {
        expected: Ulid,
        current: Ulid,
    },
    /// One vault change a non-holder forwards to a holder of the user's vault. The holder
    /// checks the bearer token again and appends for the user the token names.
    ForwardVaultChange {
        auth_token: Option<AuthToken>,
        record_id: Ulid,
        change: Box<crate::structs::identity::user::vault::VaultChange>,
        created_at_ms: u64,
    },
    ForwardedVaultChange {
        result: Result<
            crate::structs::identity::user::vault::VaultAppended,
            crate::structs::identity::user::vault::VaultRefusal,
        >,
    },
    /// One user's vault heads or key records asked of a holder.
    FetchVaultRecords {
        user_id: crate::user::id::UserId,
        query: crate::effects::VaultQuery,
    },
    /// An empty answer means this holder has no records, never that the vault is absent.
    FetchedVaultRecords {
        result: Result<crate::structs::identity::user::vault::VaultRecords, MetadataReadError>,
    },
    /// Whether the device owner may write under `prefix` of one bucket the realm node holds,
    /// asked before a publish copies anything. Appended last to keep discriminants stable.
    ForwardCheckBucket {
        auth_token: AuthToken,
        bucket: String,
        prefix: String,
    },
    ForwardedBucketChecked {
        result: Result<(), SyncRefusal>,
    },
    /// Asks how far an accepted sync pull has come; answered by `ForwardedSyncPull`.
    ForwardPullStatus {
        auth_token: AuthToken,
        pull: Box<SyncPull>,
    },
    /// Creates a bucket only if the node holds none of that name, in any group. Appended last
    /// to keep discriminants stable; answered by `ForwardedNewBucket`.
    ForwardNewBucket {
        auth_token: AuthToken,
        bucket: String,
        group_id: GroupId,
    },
    /// `Ok(false)`: the node already held a bucket of that name and created nothing.
    ForwardedNewBucket {
        result: Result<bool, SyncRefusal>,
    },
    /// A member's node creates and admits its local bucket for the forwarded caller (D12).
    ForwardAdmitMember {
        auth_token: AuthToken,
        snapshot: Box<SignedSnapshot>,
        member_id: Ulid,
        /// Expected sizes of the ranges the member accepts, for its capacity admission.
        sizes: Vec<RangeSize>,
    },
    AdmittedMember {
        result: Result<Box<SignedStatement>, SyncRefusal>,
    },
    /// A group admin request for the set's publisher with the caller's bearer token (D33).
    ForwardDistributionRequest {
        auth_token: AuthToken,
        set_id: Ulid,
        request_id: Ulid,
        request: Box<DistributionRequest>,
    },
    /// A member-signed statement for the set's publisher to embed.
    SubmitDistributionStatement {
        statement: Box<SignedStatement>,
    },
    DistributionAccepted {
        result: Result<DistributionRevision, PublishRefusal>,
    },
    /// One node's data link postings for the caller's lookup, read under the caller's token.
    DataLinks {
        auth_token: Option<AuthToken>,
        request: Box<crate::metadata::api::LinkNodeRequest>,
    },
    DataLinkResults {
        result: Result<Box<crate::metadata::api::LinkNodePage>, MetadataReadError>,
    },
    /// The group that owns a local bucket, asked by a management node for a database mark.
    BucketOwner {
        auth_token: Option<AuthToken>,
        bucket: String,
    },
    BucketOwnerResult {
        result: Result<crate::types::GroupId, MetadataReadError>,
    },
    /// One node's first page of the documents that link a set, for its deletion preview.
    SetPreview {
        auth_token: Option<AuthToken>,
        set_id: Ulid,
        limit: usize,
    },
    SetPreviewResults {
        result: Result<Box<crate::metadata::api::SetPreviewPage>, MetadataReadError>,
    },
    /// A staging job the former coordinator of a range hands over in transfer `transfer_id`.
    StagingSpec {
        transfer_id: Ulid,
        job_id: crate::structs::execution::job::identity::JobId,
    },
    StagingSpecResult {
        result: Result<Box<HandedImport>, MetadataReadError>,
    },
    /// Reference records of one range from its coordinator, applied in one transaction.
    ReferencePage {
        page: Box<crate::replication_protocol::ReferencePage>,
    },
    ReferencePageAnswer {
        answer: crate::replication_protocol::PageAnswer,
    },
    /// The realm signing key a management node hands a server node it promotes.
    HandRealmKey {
        key: RealmKeyPem,
    },
    RealmKeyStored {
        result: Result<(), MetadataReadError>,
    },
    /// Asks a node being promoted whether its next start applies the handed realm key.
    PromotionCheck,
    PromotionReady {
        result: Result<bool, MetadataReadError>,
    },
    /// One input page of a job family by its digest; only realm infrastructure nodes ask.
    JobInputPage {
        submission: crate::structs::execution::job::family::SubmissionId,
        digest: [u8; 32],
    },
    InputPageResult {
        page: Option<Box<crate::structs::execution::job::pages::InputPage>>,
    },
    /// Inputs an ingress asks their source node to resolve and grant, under the caller's bearer.
    ResolveJobInputs {
        auth_token: AuthToken,
        request: Box<crate::jobs::InputResolveRequest>,
    },
    ResolvedJobInputs {
        result: Result<
            Vec<(
                crate::structs::execution::job::input::InputSelection,
                crate::structs::execution::job::input::CapturedInput,
            )>,
            crate::jobs::SubmissionRefusal,
        >,
    },
    /// Release membership or release files of some ranges, asked of their coordinator with the
    /// caller's bearer, which the holder validates itself.
    ReleaseHolder {
        auth_token: Option<AuthToken>,
        bucket: String,
        ask: HolderAsk,
    },
    ReleaseHolderResults {
        result: Result<HolderAnswer, MetadataReadError>,
    },
    /// One revision of a realm vault entry, asked of a management node; Debug hides the secret.
    RealmSecret {
        entry: crate::realm_vault::RealmVaultEntry,
        revision: ulid::Ulid,
    },
    RealmSecretResult {
        result: Result<crate::compute::SecretBytes, MetadataReadError>,
    },
    /// The sealed secret of a setting document, asked of a management node; Debug hides it.
    OpenSetting {
        target: DocumentTarget,
        bytes: crate::compute::SecretBytes,
    },
    OpenSettingResult {
        result: Result<crate::compute::SecretBytes, MetadataReadError>,
    },
    /// One chunk of a plugin artifact a management node hands another to keep before publishing.
    StoreArtifact {
        chunk: crate::plugins::Chunk,
    },
    /// `true` once the receiver holds the whole artifact and it checked out.
    ArtifactStored {
        result: Result<bool, MetadataReadError>,
    },
    /// One chunk of a published plugin artifact by digest, asked of a management node.
    FetchArtifact {
        digest: String,
        index: u32,
    },
    FetchedArtifact {
        result: Result<crate::plugins::Chunk, MetadataReadError>,
    },
    /// The clock of an infrastructure node, asked to map an install's activation time.
    ProbeClock,
    ClockProbed {
        result: Result<u64, MetadataReadError>,
    },
    /// Matched plugin events and gap counts for the install's receiver to decide.
    ForwardEvents {
        batch: crate::plugin_runs::EventBatch,
    },
    EventsDecided {
        result: Result<crate::plugin_runs::Decisions, MetadataReadError>,
    },
    /// A plugin install's receiver asks for the secret bound to one of its slots.
    ReleaseSecret {
        request: crate::plugins::ReleaseRequest,
    },
    SecretReleased {
        result: Result<crate::plugins::Released, crate::plugins::ReleaseError>,
    },
    /// A server node asks an install's receiver whether it holds a node secret of a kind, and
    /// which header the secret checks; never its value.
    CheckNodeSecret {
        name: crate::secrets::SecretName,
        kind: crate::secrets::SecretKind,
    },
    NodeSecretChecked {
        result: Result<Option<String>, crate::plugins::NodeCheckError>,
    },
    /// A forwarded update refused, without an effect, because the holder's graph has not applied
    /// its expected revision yet; the caller retries.
    ForwardedGraphPending {
        expected: Ulid,
    },
    /// An export answer with its body already read; the transport hands it to the operation
    /// that asked, and it never crosses the wire.
    ExportAnswer {
        result: Result<Box<crate::metadata::api::ExportMetadataResult>, MetadataReadError>,
    },
    /// Asks a node a plugin task's submission was sent to whether it admitted it; past
    /// `admit_by` it closes the submission when it holds no claim. Appended to keep indices.
    QuerySubmissionClaim {
        submission_id: SubmissionId,
        admit_by: u64,
    },
    SubmissionClaimAnswered {
        answer: crate::jobs::ClosureAnswer,
    },
    /// A holder asks a launch's target whether it ever accepted the signed launch it carries.
    QueryLaunchClosure {
        launch: Box<LaunchFrame>,
    },
    LaunchClosureAnswered {
        answer: crate::jobs::LaunchClosureAnswer,
    },
    /// The run node hands a holder of the run group's records the run and its log pages from
    /// `first_page` on, each encoded as one stored page row, so another node can resume it.
    StoreRunLog {
        run: Box<crate::structs::execution::workflow_run::WorkflowRunRecord>,
        first_page: u32,
        pages: Vec<Vec<u8>>,
        #[serde(default)]
        workflow: Option<crate::structs::execution::workflow_run::ReplicatedWorkflow>,
    },
    /// The pages the holder now keeps of the run.
    RunLogStored {
        result: Result<u32, MetadataReadError>,
    },
    /// An applet's host node hands a holder of the group's records a copy of the applet.
    StoreApplet {
        applet: Box<crate::applet::record::Applet>,
    },
    /// The revision of the copy the holder now keeps.
    AppletStored {
        result: Result<u64, MetadataReadError>,
    },
    /// An executor asks an authoritative realm server to verify a run's vault secret bindings.
    ReadWorkflowRun {
        run_id: Ulid,
        group_id: GroupId,
        #[serde(default)]
        bindings: Vec<crate::structs::execution::job::input::TaskSecretBinding>,
    },
    /// Constant-size authoritative run verdict, or `None` when the server holds no matching run.
    WorkflowRunRead {
        result: Result<
            Option<crate::structs::execution::workflow_run::WorkflowRunAuth>,
            MetadataReadError,
        >,
    },
}

/// PKCS8 PEM of the realm signing key; Debug never prints it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RealmKeyPem(pub String);

impl std::fmt::Debug for RealmKeyPem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RealmKeyPem(<redacted>)")
    }
}

/// One document as a holder serves it to a device.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphState {
    pub record: MetadataRegistryRecord,
    /// The graph's live quads with their dots, joined into the device's replica.
    pub snapshot: GraphReplicaSnapshot,
    /// The last valid render, which is what the device displays and exports.
    pub displayed_jsonld: String,
    pub dataset_digest: Option<[u8; 32]>,
    /// Profile findings against the merged state while it is invalid. Zero
    /// means the displayed render is the merged one.
    pub findings: u32,
}

/// The most groups a serving node hands one device. A device caches its
/// owner's groups; it never mirrors a realm-scale group list, and the bound is
/// what keeps this answer small.
pub const MAX_DEVICE_GROUPS: usize = 256;

/// One group as a realm node stores it. The device writes both documents into
/// the keyspaces every local read already uses, so the group answers there
/// exactly as it does on a realm node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceGroupDocuments {
    pub group: Group,
    pub authorization: GroupAuthorizationDocument,
}

/// The realm-wide documents as the serving node stores them. The copies a
/// device installs from them are never published again: they are a read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RealmDocuments {
    pub realm_config: Vec<u8>,
    /// Absent while the realm has no authorization document yet.
    pub realm_authorization: Option<Vec<u8>>,
    /// The device owner's own user document, so the owner's profile answers on
    /// the device as it does on a realm node. Absent while the serving node
    /// holds none.
    pub owner: Option<Vec<u8>>,
    /// The owner's own groups as the serving node stores them, in group-id
    /// order and capped at [`MAX_DEVICE_GROUPS`]. The device caches them, so
    /// its local checks are the realm's rules; it still publishes nothing.
    pub groups: Vec<DeviceGroupDocuments>,
    /// Stored advertisements for the configuration's sync-eligible nodes, in
    /// node-id order. Devices are excluded.
    pub node_infos: Vec<NodeInfoDocument>,
    /// The api urls the realm's management nodes published, in node-id order. A
    /// device holds no peer node-info document, so a management-only route has
    /// no target there without this list.
    pub management_urls: Vec<String>,
    /// What the serving node had applied when it made this copy. A device
    /// refuses a copy that has seen less than the one it already holds.
    pub clock: AdminDocumentClock,
    /// Display names of realm nodes from the serving node's realm config state.
    pub node_names: std::collections::BTreeMap<crate::id::NodeId, String>,
    /// Map places of realm nodes from the serving node's realm config state.
    pub node_places:
        std::collections::BTreeMap<crate::id::NodeId, crate::structs::identity::realm::NodePlace>,
}

/// One page of immutable records plus the cursor of the next one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobPageReply {
    pub page: JobRecordPage,
    pub next: Option<FetchCursor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PersistentIdRequest {
    Mint {
        minted_by: UserId,
        minted_at_ms: u64,
    },
    Withdraw {
        withdrawn_by: UserId,
        reason: String,
        withdrawn_at_ms: u64,
    },
    Fail {
        failure: PersistentIdFailure,
    },
    /// Unauthenticated landing resolution: the authority applies the same
    /// per-record anonymous readability check a single-record OAI read applies.
    Resolve {
        pid: String,
    },
    /// Trusted realm-peer read used by the authenticated typed status route.
    Status,
    /// Union external identifiers into the mapping; needs WRITE on the document.
    AddIdentifiers {
        identifiers: Vec<crate::structs::secondary_id::SecondaryIdentifier>,
        occurred_at_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PersistentIdOutcome {
    Mapping {
        mapping: Box<PersistentIdMapping>,
        /// Whether this call performed the transition rather than observing one.
        changed: bool,
    },
    Resolution(PersistentIdResolution),
    Status(Option<Box<PersistentIdMapping>>),
}

/// What a landing request resolves to. `Gone` outranks `Missing`: a withdrawn PID
/// is a permanent tombstone even for a document that is not anonymously visible,
/// which discloses only that a once-public PID is gone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PersistentIdResolution {
    Redirect,
    Gone {
        pid: String,
    },
    Missing,
    /// This node knows no binding for the id's handle and no granted range covers it.
    Unplaced,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataReadError {
    Unauthorized,
    Forbidden,
    NotFound,
    Unavailable,
    /// Even the smallest page of the answer is larger than the asked byte bound.
    TooLarge,
}

/// A runner failure is no verdict about the request, so the peer may ask again.
impl From<crate::calls::IoError> for MetadataReadError {
    fn from(_: crate::calls::IoError) -> Self {
        Self::Unavailable
    }
}

/// The read verdict of a failed graph effect: a missing graph is not found, all else unavailable.
pub fn metadata_read_error(error: MetadataError) -> MetadataReadError {
    match error {
        MetadataError::GraphNotFound => MetadataReadError::NotFound,
        MetadataError::InvalidInput(_)
        | MetadataError::ChannelClosed
        | MetadataError::InvalidEffect
        | MetadataError::HandleMissing
        | MetadataError::TaskJoin(_)
        | MetadataError::Validation(_)
        | MetadataError::ProfileValidation(_)
        | MetadataError::Persist(_)
        | MetadataError::Storage(_)
        | MetadataError::LocalUnavailable(_)
        | MetadataError::Backend(_)
        | MetadataError::MissingDependencies(_) => MetadataReadError::Unavailable,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteAuthError {
    Unauthorized,
    Forbidden,
}

/// Encoded byte length of `message` without applying frame limits or allocating a buffer.
pub fn message_size(message: &MetadataTransportMessage) -> Result<usize, String> {
    postcard::experimental::serialized_size(message).map_err(|err| err.to_string())
}

pub fn encode_message(message: &MetadataTransportMessage) -> Result<Vec<u8>, String> {
    if frame_class(message) == AUDIT_FRAME {
        let size =
            postcard::experimental::serialized_size(message).map_err(|err| err.to_string())?;
        if size > audit_frame_cap() {
            return Err("metadata message exceeds maximum size".to_string());
        }
    }
    let bytes = postcard::to_allocvec(message).map_err(|err| err.to_string())?;
    if bytes.len() > MAX_MESSAGE_SIZE {
        return Err("metadata message exceeds maximum size".to_string());
    }

    Ok(bytes)
}

/// How long one stream step of a metadata request may take.
pub const METADATA_IO_TIMEOUT: Duration = Duration::from_secs(15);
/// How long a sender waits for a member's answer to a reference page.
pub const PAGE_ANSWER_TIMEOUT: Duration = Duration::from_secs(120);
/// The bytes an export body may carry beyond its metadata.
pub const METADATA_ENVELOPE_BYTES: u64 = 16 * 1024 * 1024;

/// The largest export body for `metadata_bytes` of metadata.
pub fn metadata_body_limit(metadata_bytes: u64) -> u64 {
    metadata_bytes.saturating_add(METADATA_ENVELOPE_BYTES)
}

/// How a request travels and the bounds its answer is read within; an export is followed by a
/// body of at most its metadata plus the envelope.
pub fn request_shape(message: &MetadataTransportMessage) -> FrameShape {
    let body_cap = match message {
        MetadataTransportMessage::ForwardExportDocument { metadata_bytes, .. } => {
            Some(metadata_body_limit(*metadata_bytes))
        }
        // The channel carries one Profile document; the holder caps the body.
        MetadataTransportMessage::ForwardExportProfile { .. } => {
            Some(metadata_body_limit(u64::MAX))
        }
        _ => None,
    };
    // A member answers a reference page only after its one commit, which takes longer.
    let answer_wait = match message {
        MetadataTransportMessage::ReferencePage { .. } => PAGE_ANSWER_TIMEOUT,
        _ => METADATA_IO_TIMEOUT,
    };
    FrameShape {
        class: frame_class(message),
        io_wait: METADATA_IO_TIMEOUT,
        answer_wait,
        answer_cap: response_cap(message),
        body_cap,
    }
}

/// The effect that sends one encoded request to `peer`, with the bounds its answer is read
/// within; a frame that does not decode carries no shape and is never sent.
pub fn metadata_request(peer: NodeId, frame: Vec<u8>, timeout: Duration) -> MetadataRequestEffect {
    let shape = decode_message(&frame)
        .ok()
        .map(|message| request_shape(&message));
    MetadataRequestEffect {
        peer,
        frame,
        timeout,
        shape,
    }
}

/// Decodes the answer a peer request read. An export header is followed by its body, which is
/// read back into one export answer.
pub fn decode_answer(bytes: &[u8]) -> Result<MetadataTransportMessage, String> {
    let answer = decode_message(bytes).map_err(|error| error.to_string())?;
    let MetadataTransportMessage::ForwardedExport { result } = answer else {
        return Ok(answer);
    };
    let (_, body) = postcard::take_from_bytes::<MetadataTransportMessage>(bytes)
        .map_err(|error| error.to_string())?;
    let result = match result {
        Err(error) => Err(error),
        Ok(length) => {
            let length = usize::try_from(length).map_err(|error| error.to_string())?;
            let body = body
                .get(..length)
                .ok_or_else(|| "metadata export body ends early".to_string())?;
            let export = postcard::from_bytes(body).map_err(|error| error.to_string())?;
            Ok(Box::new(export))
        }
    };
    Ok(MetadataTransportMessage::ExportAnswer { result })
}

/// Test hook: the answer a target sends once it stored a sync mirror, for the net handle to drop.
#[cfg(feature = "test-hooks")]
pub fn mirror_created_answer() -> Vec<u8> {
    encode_message(&MetadataTransportMessage::SyncMirrorCreated).unwrap_or_default()
}

/// Decodes one frame. A realm node that predates `node_places` or `node_names` ends its realm
/// documents before them, and an empty map is one zero byte; only that exact reply is padded.
pub fn decode_message(bytes: &[u8]) -> Result<MetadataTransportMessage, postcard::Error> {
    postcard::from_bytes(bytes).or_else(|error| {
        // One zero byte supplies `node_places`, two supply `node_names` as well.
        for missing in 1..=2 {
            let padded = [bytes, &vec![0; missing]].concat();
            if let Ok(message) = postcard::from_bytes::<MetadataTransportMessage>(&padded)
                && let MetadataTransportMessage::FetchedRealmDocuments {
                    result: Ok(documents),
                } = &message
                && documents.node_places.is_empty()
                && (missing == 1 || documents.node_names.is_empty())
            {
                return Ok(message);
            }
        }
        Err(error)
    })
}

pub fn audit_frame_cap() -> usize {
    MAX_PAGE_BYTES.saturating_add(AUDIT_FRAME_OVERHEAD)
}

fn parse_variant(prefix: &[u8]) -> Result<Option<u32>, ()> {
    let Some(&last) = prefix.last() else {
        return Ok(None);
    };
    if last & 0x80 != 0 || (prefix.len() == POSTCARD_VARIANT_BYTES && last > 0x0f) {
        return Err(());
    }
    postcard::from_bytes::<u32>(prefix)
        .map(Some)
        .map_err(|_| ())
}

pub fn is_audit_variant(variant: u32) -> bool {
    variant == AUDIT_REQUEST_VARIANT || variant == AUDIT_RESPONSE_VARIANT
}

pub fn response_cap(message: &MetadataTransportMessage) -> usize {
    match message {
        MetadataTransportMessage::ForwardAuditPage { .. } => audit_frame_cap(),
        _ => MAX_MESSAGE_SIZE,
    }
}

pub fn frame_class(message: &MetadataTransportMessage) -> u8 {
    match message {
        MetadataTransportMessage::ForwardAuditPage { .. }
        | MetadataTransportMessage::ForwardedAuditPage { .. } => AUDIT_FRAME,
        _ => STANDARD_FRAME,
    }
}

/// Refuses a frame header before its payload is read: an unknown class, or a length past
/// `max_size` or the class's cap.
pub fn check_header(class: u8, length: usize, max_size: usize) -> Result<(), String> {
    if class != STANDARD_FRAME && class != AUDIT_FRAME {
        return Err("invalid metadata frame class".to_string());
    }
    if length > max_size.min(MAX_MESSAGE_SIZE) {
        return Err("metadata frame exceeds maximum size".to_string());
    }
    if class == AUDIT_FRAME && length > audit_frame_cap() {
        return Err("metadata audit frame exceeds maximum size".to_string());
    }
    Ok(())
}

/// Whether `prefix` holds the whole variant number, which postcard writes as a varint.
pub fn variant_read(prefix: &[u8]) -> bool {
    prefix.last().is_none_or(|last| last & 0x80 == 0) || prefix.len() == POSTCARD_VARIANT_BYTES
}

/// Refuses an audit variant past the audit cap from the payload's variant bytes alone.
pub fn check_variant(prefix: &[u8], length: usize) -> Result<(), String> {
    let variant =
        parse_variant(prefix).map_err(|_| "metadata frame variant is invalid".to_string())?;
    if length > audit_frame_cap() && variant.is_some_and(is_audit_variant) {
        return Err("metadata audit frame exceeds maximum size".to_string());
    }
    Ok(())
}

/// Decodes a payload read under `class`; a message of the other class is refused.
pub fn decode_frame(class: u8, bytes: &[u8]) -> Result<MetadataTransportMessage, String> {
    let message = decode_message(bytes).map_err(|error| error.to_string())?;
    let decoded = frame_class(&message);
    if decoded != class {
        return Err("metadata frame class does not match message".to_string());
    }
    if decoded == AUDIT_FRAME && bytes.len() > audit_frame_cap() {
        return Err("metadata audit frame exceeds maximum size".to_string());
    }
    Ok(message)
}

/// `message` as one frame: its class, its length and its payload.
pub fn encode_frame(message: &MetadataTransportMessage) -> Result<Vec<u8>, String> {
    let payload = encode_message(message)?;
    let length = u32::try_from(payload.len()).map_err(|_| "metadata frame is too large")?;
    let mut frame = Vec::with_capacity(payload.len() + 5);
    frame.push(frame_class(message));
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

/// A stable label of `message` for logs and traces.
pub fn transport_message_kind(message: &MetadataTransportMessage) -> &'static str {
    match message {
        MetadataTransportMessage::QueryGraphs { .. } => "query_graphs",
        MetadataTransportMessage::QueryResults { .. } => "query_results",
        MetadataTransportMessage::SearchGraphs { .. } => "search_graphs",
        MetadataTransportMessage::FilteredSearchGraphs { .. } => "filtered_search_graphs",
        MetadataTransportMessage::SearchResults { .. } => "search_results",
        MetadataTransportMessage::SearchBuckets { .. } => "search_buckets",
        MetadataTransportMessage::BucketSearchResults { .. } => "bucket_search_results",
        MetadataTransportMessage::ReleaseHolder { .. } => "release_holder",
        MetadataTransportMessage::ReleaseHolderResults { .. } => "release_holder_results",
        MetadataTransportMessage::SearchObjects { .. } => "search_objects",
        MetadataTransportMessage::ObjectSearchResults { .. } => "object_search_results",
        MetadataTransportMessage::CreateSyncMirror { .. } => "create_sync_mirror",
        MetadataTransportMessage::DeleteSyncMirror { .. } => "delete_sync_mirror",
        MetadataTransportMessage::SyncMirrorCreated => "sync_mirror_created",
        MetadataTransportMessage::SyncMirrorDeleted => "sync_mirror_deleted",
        MetadataTransportMessage::ForwardCreateDocument { .. } => "forward_create_document",
        MetadataTransportMessage::ForwardUpdateDocument { .. } => "forward_update_document",
        MetadataTransportMessage::ForwardDeleteDocument { .. } => "forward_delete_document",
        MetadataTransportMessage::ForwardReadDocument { .. } => "forward_read_document",
        MetadataTransportMessage::ForwardedRecord { .. } => "forwarded_record",
        MetadataTransportMessage::ForwardedRead { .. } => "forwarded_read",
        MetadataTransportMessage::ForwardPathLookup { .. } => "forward_path_lookup",
        MetadataTransportMessage::ForwardedPathLookup { .. } => "forwarded_path_lookup",
        MetadataTransportMessage::ForwardPathResolution { .. } => "forward_path_resolution",
        MetadataTransportMessage::ForwardedPathResolution { .. } => "forwarded_path_resolution",
        MetadataTransportMessage::ForwardedWriteDenied { .. } => "forwarded_write_denied",
        MetadataTransportMessage::WriteNotFound => "forwarded_write_not_found",
        MetadataTransportMessage::ForwardedWriteUnavailable => "forwarded_write_unavailable",
        MetadataTransportMessage::ForwardedDelete => "forwarded_delete",
        MetadataTransportMessage::ForwardExportDocument { .. } => "forward_export_document",
        MetadataTransportMessage::ForwardExportProfile { .. } => "forward_export_profile",
        MetadataTransportMessage::ForwardedExport { .. } => "forwarded_export",
        MetadataTransportMessage::QueryDocument { .. } => "query_document",
        MetadataTransportMessage::DocumentQueryResults { .. } => "document_query_results",
        MetadataTransportMessage::Reject(_) => "reject",
        MetadataTransportMessage::UpdateInvalidInput { .. } => "forwarded_update_invalid_input",
        MetadataTransportMessage::ForwardAuditPage { .. } => "forward_audit_page",
        MetadataTransportMessage::ForwardedAuditPage { .. } => "forwarded_audit_page",
        MetadataTransportMessage::ForwardTokenRevocation { .. } => "forward_token_revocation",
        MetadataTransportMessage::ForwardedTokenRevoked => "forwarded_token_revoked",
        MetadataTransportMessage::TokenRevocationCapacity => "forwarded_token_revocation_capacity",
        MetadataTransportMessage::MetadataHistoryCapacity => "forwarded_metadata_history_capacity",
        MetadataTransportMessage::ForwardPersistentId { .. } => "forward_persistent_id",
        MetadataTransportMessage::ForwardedPersistentId { .. } => "forwarded_persistent_id",
        MetadataTransportMessage::ForwardPlacementPolicy { .. } => "forward_placement_policy",
        MetadataTransportMessage::ForwardedPlacementPolicy { .. } => "forwarded_placement_policy",
        MetadataTransportMessage::ForwardCreatePolicy { .. } => "forward_create_placement_policy",
        MetadataTransportMessage::PlacementPolicyCreated { .. } => {
            "forwarded_placement_policy_created"
        }
        MetadataTransportMessage::ForwardJobRecord { .. } => "forward_job_record",
        MetadataTransportMessage::ForwardedJobRecord { .. } => "forwarded_job_record",
        MetadataTransportMessage::ForwardRecordPage { .. } => "forward_job_record_page",
        MetadataTransportMessage::ForwardedRecordPage { .. } => "forwarded_job_record_page",
        MetadataTransportMessage::ForwardLaunchOffer { .. } => "forward_launch_offer",
        MetadataTransportMessage::ForwardedLaunchOffer { .. } => "forwarded_launch_offer",
        MetadataTransportMessage::ForwardJobSubmission { .. } => "forward_job_submission",
        MetadataTransportMessage::ForwardedJobSubmission { .. } => "forwarded_job_submission",
        MetadataTransportMessage::ForwardedProfileValidation { .. } => {
            "forwarded_profile_validation"
        }
        MetadataTransportMessage::ForwardValidationStatus { .. } => {
            "forward_profile_validation_status"
        }
        MetadataTransportMessage::ForwardedValidationStatus { .. } => {
            "forwarded_profile_validation_status"
        }
        MetadataTransportMessage::ReferencePreflight { .. } => "reference_preflight",
        MetadataTransportMessage::ReferencePreflightResults { .. } => "reference_preflight_results",
        MetadataTransportMessage::ForwardAdminEvent { .. } => "forward_admin_event",
        MetadataTransportMessage::AdminEventQueued => "forwarded_admin_event_queued",
        MetadataTransportMessage::ForwardGroupCreate { .. } => "forward_group_create",
        MetadataTransportMessage::ForwardedGroupCreated { .. } => "forwarded_group_created",
        MetadataTransportMessage::GroupDeletion { .. } => "group_deletion",
        MetadataTransportMessage::GroupDeletionResult { .. } => "group_deletion_result",
        MetadataTransportMessage::LookupIdentifier { .. } => "lookup_identifier",
        MetadataTransportMessage::IdentifierMatches { .. } => "identifier_matches",
        MetadataTransportMessage::ForwardedRevisionConflict { .. } => "forwarded_revision_conflict",
        MetadataTransportMessage::ForwardVaultChange { .. } => "forward_vault_change",
        MetadataTransportMessage::ForwardedVaultChange { .. } => "forwarded_vault_change",
        MetadataTransportMessage::FetchVaultRecords { .. } => "fetch_vault_records",
        MetadataTransportMessage::FetchedVaultRecords { .. } => "fetched_vault_records",
        MetadataTransportMessage::ForwardAdmitMember { .. } => "forward_admit_member",
        MetadataTransportMessage::AdmittedMember { .. } => "admitted_member",
        MetadataTransportMessage::ForwardDistributionRequest { .. } => {
            "forward_distribution_request"
        }
        MetadataTransportMessage::SubmitDistributionStatement { .. } => {
            "submit_distribution_statement"
        }
        MetadataTransportMessage::DistributionAccepted { .. } => "distribution_accepted",
        MetadataTransportMessage::ForwardSyncPull { .. } => "forward_sync_pull",
        MetadataTransportMessage::ForwardedSyncPull { .. } => "forwarded_sync_pull",
        MetadataTransportMessage::ForwardPullStatus { .. } => "forward_pull_status",
        MetadataTransportMessage::ForwardListVersions { .. } => "forward_list_versions",
        MetadataTransportMessage::ForwardedVersions { .. } => "forwarded_versions",
        MetadataTransportMessage::ForwardCreateBucket { .. } => "forward_create_bucket",
        MetadataTransportMessage::ForwardedBucketCreated { .. } => "forwarded_bucket_created",
        MetadataTransportMessage::ForwardCheckBucket { .. } => "forward_check_bucket",
        MetadataTransportMessage::ForwardedBucketChecked { .. } => "forwarded_bucket_checked",
        MetadataTransportMessage::ForwardNewBucket { .. } => "forward_new_bucket",
        MetadataTransportMessage::ForwardedNewBucket { .. } => "forwarded_new_bucket",
        MetadataTransportMessage::FetchRealmDocuments { .. } => "fetch_realm_documents",
        MetadataTransportMessage::FetchedRealmDocuments { .. } => "fetched_realm_documents",
        MetadataTransportMessage::FetchGraphState { .. } => "fetch_graph_state",
        MetadataTransportMessage::FetchedGraphState { .. } => "fetched_graph_state",
        MetadataTransportMessage::ForwardApplyBatch { .. } => "forward_apply_batch",
        MetadataTransportMessage::ForwardedApplyBatch { .. } => "forwarded_apply_batch",
        MetadataTransportMessage::GroupCreateConflict { .. } => "forwarded_group_create_conflict",
        MetadataTransportMessage::DataLinks { .. } => "data_links",
        MetadataTransportMessage::DataLinkResults { .. } => "data_link_results",
        MetadataTransportMessage::BucketOwner { .. } => "bucket_owner",
        MetadataTransportMessage::BucketOwnerResult { .. } => "bucket_owner_result",
        MetadataTransportMessage::SetPreview { .. } => "set_preview",
        MetadataTransportMessage::SetPreviewResults { .. } => "set_preview_results",
        MetadataTransportMessage::StagingSpec { .. } => "staging_spec",
        MetadataTransportMessage::StagingSpecResult { .. } => "staging_spec_result",
        MetadataTransportMessage::ReferencePage { .. } => "reference_page",
        MetadataTransportMessage::ReferencePageAnswer { .. } => "reference_page_answer",
        MetadataTransportMessage::HandRealmKey { .. } => "hand_realm_key",
        MetadataTransportMessage::RealmKeyStored { .. } => "realm_key_stored",
        MetadataTransportMessage::PromotionCheck => "promotion_check",
        MetadataTransportMessage::PromotionReady { .. } => "promotion_ready",
        MetadataTransportMessage::JobInputPage { .. } => "job_input_page",
        MetadataTransportMessage::InputPageResult { .. } => "job_input_page_result",
        MetadataTransportMessage::ResolveJobInputs { .. } => "resolve_job_inputs",
        MetadataTransportMessage::ResolvedJobInputs { .. } => "resolved_job_inputs",
        MetadataTransportMessage::RealmSecret { .. } => "realm_secret",
        MetadataTransportMessage::RealmSecretResult { .. } => "realm_secret_result",
        MetadataTransportMessage::OpenSetting { .. } => "open_setting",
        MetadataTransportMessage::OpenSettingResult { .. } => "open_setting_result",
        MetadataTransportMessage::StoreArtifact { .. } => "store_artifact",
        MetadataTransportMessage::ArtifactStored { .. } => "artifact_stored",
        MetadataTransportMessage::FetchArtifact { .. } => "fetch_artifact",
        MetadataTransportMessage::FetchedArtifact { .. } => "fetched_artifact",
        MetadataTransportMessage::ProbeClock => "probe_clock",
        MetadataTransportMessage::ClockProbed { .. } => "clock_probed",
        MetadataTransportMessage::ForwardEvents { .. } => "forward_events",
        MetadataTransportMessage::EventsDecided { .. } => "events_decided",
        MetadataTransportMessage::ReleaseSecret { .. } => "release_secret",
        MetadataTransportMessage::SecretReleased { .. } => "secret_released",
        MetadataTransportMessage::CheckNodeSecret { .. } => "check_node_secret",
        MetadataTransportMessage::NodeSecretChecked { .. } => "node_secret_checked",
        MetadataTransportMessage::ForwardedGraphPending { .. } => "forwarded_graph_pending",
        MetadataTransportMessage::QueryLaunchClosure { .. } => "query_launch_closure",
        MetadataTransportMessage::LaunchClosureAnswered { .. } => "launch_closure_answered",
        MetadataTransportMessage::ExportAnswer { .. } => "export_answer",
        MetadataTransportMessage::QuerySubmissionClaim { .. } => "query_submission_claim",
        MetadataTransportMessage::SubmissionClaimAnswered { .. } => "submission_claim_answered",
        MetadataTransportMessage::StoreRunLog { .. } => "store_run_log",
        MetadataTransportMessage::RunLogStored { .. } => "run_log_stored",
        MetadataTransportMessage::StoreApplet { .. } => "store_applet",
        MetadataTransportMessage::AppletStored { .. } => "applet_stored",
        MetadataTransportMessage::ReadWorkflowRun { .. } => "read_workflow_run",
        MetadataTransportMessage::WorkflowRunRead { .. } => "workflow_run_read",
    }
}

/// The call that sends one encoded request to `peer`; [`peer_reply`] reads its answer.
pub fn peer_call(peer: NodeId, frame: Vec<u8>, timeout: Duration) -> IoCall {
    let request = metadata_request(peer, frame, timeout);
    IoCall::Effect(Box::new(Effect::Net(NetEffect::MetadataRequest(Box::new(
        request,
    )))))
}

/// The decoded answer of `peer` to a [`peer_call`], or why there is none.
pub fn peer_reply(
    peer: NodeId,
    result: IoResult,
) -> Result<Result<MetadataTransportMessage, PeerRequestError>, IoError> {
    let Event::Net(NetEvent::MetadataAnswer(answer)) = result.event()? else {
        return Err(IoError::Unexpected {
            expected: "a peer answer",
            got: "another event",
        });
    };
    if answer.peer != peer {
        return Ok(Err(PeerRequestError::Failed(MetadataError::Backend(
            "the answer came from another peer".to_string(),
        ))));
    }
    Ok(answer.result.and_then(|bytes| {
        decode_answer(&bytes)
            .map_err(|error| PeerRequestError::Failed(MetadataError::Backend(error)))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::{AuditPageEntry, AuditPageRequest};
    use crate::metadata::MAX_TOKEN_LEN;
    use crate::structs::identity::auth::{AuthContext, PathRestriction, Permission};
    use crate::structs::identity::realm::RealmId;
    use crate::structs::storage::metadata_registry::{MetadataAuditOperation, MetadataAuditRecord};
    use crate::user::id::UserId;

    #[test]
    fn transport_auth_fields() {
        assert_auth_token(MetadataTransportMessage::QueryGraphs {
            auth_token: Some(AuthToken::bearer("query-token").unwrap()),
            graph_iris: None,
            sparql: "ASK {}".to_string(),
        });
        assert_auth_token(MetadataTransportMessage::SearchGraphs {
            auth_token: Some(AuthToken::bearer("search-token").unwrap()),
            watermark: None,
            graph_iris: None,
            query: "dataset".to_string(),
            limit: 10,
            group_id: None,
        });
        assert_auth_token(MetadataTransportMessage::FilteredSearchGraphs {
            auth_token: Some(AuthToken::bearer("filtered-search-token").unwrap()),
            watermark: None,
            graph_iris: None,
            query: String::new(),
            limit: 10,
            predicate_iri: "http://schema.org/conformsTo".to_string(),
            object_iri: "https://example.com/profile".to_string(),
            group_id: None,
        });
        assert_auth_token(MetadataTransportMessage::SearchBuckets {
            auth_token: Some(AuthToken::bearer("bucket-token").unwrap()),
            query: "dataset".to_string(),
            key: None,
            extras: None,
            limit: 10,
            group_id: None,
            start_after: None,
            database: false,
        });
        assert_auth_token(MetadataTransportMessage::SearchObjects {
            auth_token: Some(AuthToken::bearer("object-token").unwrap()),
            query: "reads".to_string(),
            key_match: ObjectKeyMatch::Substring,
            bucket: Some("data".to_string()),
            limit: 10,
            start_after: None,
            as_of: SystemTime::UNIX_EPOCH,
        });
    }

    #[test]
    fn writes_carry_authority() {
        // Every forwarded write carries the caller token to prevent an internal auth bypass.
        assert_auth_token(MetadataTransportMessage::ForwardCreateDocument {
            auth_token: Some(AuthToken::bearer("create-token").unwrap()),
            config_digest: [0; 32],
            group_id: Ulid::nil(),
            document_id: Ulid::nil(),
            document_path: "datasets/forwarded".to_string(),
            public: true,
            payload: CreateDocumentPayload::RoCrate {
                jsonld: "{}".to_string(),
            },
            commit_message: None,
        });
        assert_auth_token(MetadataTransportMessage::ForwardUpdateDocument {
            auth_token: Some(AuthToken::bearer("update-token").unwrap()),
            config_digest: [0; 32],
            document_id: Ulid::nil(),
            public: None,
            mutation: UpdateDocumentMutation::UpsertDataEntity {
                jsonld: "{}".to_string(),
            },
            expected_revision: None,
            commit_message: None,
        });
        assert_auth_token(MetadataTransportMessage::ForwardDeleteDocument {
            auth_token: Some(AuthToken::bearer("delete-token").unwrap()),
            config_digest: [0; 32],
            document_id: Ulid::nil(),
        });
        assert_auth_token(MetadataTransportMessage::ForwardExportDocument {
            auth_token: Some(AuthToken::bearer("export-token").unwrap()),
            config_digest: [0; 32],
            document_id: Ulid::nil(),
            view: RoCrateExportView::Raw,
            metadata_bytes: 16 * 1024 * 1024,
            limit: None,
            offset: None,
            after: None,
        });
        assert_auth_token(MetadataTransportMessage::ForwardTokenRevocation {
            auth_token: AuthToken::bearer("revoke-token").unwrap(),
            token: crate::compute::Secret::new("target-token"),
        });
    }

    #[test]
    fn revocation_debug_hidden() {
        let message = MetadataTransportMessage::ForwardTokenRevocation {
            auth_token: AuthToken::bearer("caller-token").unwrap(),
            token: crate::compute::Secret::new("target-token"),
        };
        let shown = format!("{message:?}");
        assert!(!shown.contains("caller-token"));
        assert!(!shown.contains("target-token"));
    }

    #[test]
    fn revocation_wire_same() {
        let token = crate::compute::Secret::new("target-token");
        assert_eq!(
            postcard::to_allocvec(&token).unwrap(),
            postcard::to_allocvec("target-token").unwrap()
        );
    }

    #[test]
    fn setting_debug_hidden() {
        let message = MetadataTransportMessage::OpenSetting {
            target: DocumentTarget::RealmConfig {
                realm_id: RealmId::from_bytes([1; 32]),
            },
            bytes: crate::compute::SecretBytes::new(vec![201; 32]),
        };
        assert!(!format!("{message:?}").contains("201, 201"));
    }

    #[test]
    fn setting_wire_same() {
        let bytes = crate::compute::SecretBytes::new(vec![201; 32]);
        assert_eq!(
            postcard::to_allocvec(&bytes).unwrap(),
            postcard::to_allocvec(&vec![201u8; 32]).unwrap()
        );
    }

    #[test]
    fn tokenless_profile_export() {
        // The validation channel asserts no user at all; a token field here
        // would be a peer-asserted identity the responder cannot verify.
        let value = serde_json::to_value(MetadataTransportMessage::ForwardExportProfile {
            config_digest: [0; 32],
            profile_id: Ulid::nil(),
            expected_revision: Ulid::nil(),
        })
        .unwrap();
        let fields = value
            .as_object()
            .and_then(|variants| variants.values().next())
            .and_then(|variant| variant.as_object())
            .unwrap();

        assert!(!fields.contains_key("auth_token"));
        assert!(!fields.contains_key("auth_context"));
    }

    #[test]
    fn create_round_trips() {
        let message = MetadataTransportMessage::ForwardCreateDocument {
            auth_token: Some(AuthToken::bearer("create-token").unwrap()),
            config_digest: [0; 32],
            group_id: Ulid::from_bytes([3u8; 16]),
            document_id: Ulid::from_bytes([4u8; 16]),
            document_path: "datasets/forwarded".to_string(),
            public: false,
            payload: CreateDocumentPayload::Scaffold {
                name: "Forwarded".to_string(),
                description: "Placed by a holder".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            },
            commit_message: Some("Add run 42".to_string()),
        };
        let bytes = postcard::to_allocvec(&message).unwrap();

        assert_eq!(
            postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
            message
        );
    }

    #[test]
    fn token_revoke_roundtrip() {
        for response in [
            MetadataTransportMessage::ForwardedTokenRevoked,
            MetadataTransportMessage::TokenRevocationCapacity,
        ] {
            let bytes = postcard::to_allocvec(&response).unwrap();

            assert_eq!(
                postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
                response
            );
        }
    }

    #[test]
    fn history_capacity_roundtrip() {
        let message = MetadataTransportMessage::MetadataHistoryCapacity;
        let bytes = postcard::to_allocvec(&message).unwrap();

        assert_eq!(
            postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
            message
        );
    }

    #[test]
    fn path_lookup_roundtrip() {
        let message = MetadataTransportMessage::ForwardPathLookup {
            auth_token: Some(AuthToken::bearer("path-token").unwrap()),
            group_id: Ulid::from_bytes([3u8; 16]),
            document_path: "datasets/private".to_string(),
            config_digest: [4u8; 32],
        };
        let bytes = postcard::to_allocvec(&message).unwrap();

        assert_eq!(
            postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
            message
        );
    }

    #[test]
    fn path_resolution_roundtrip() {
        let message = MetadataTransportMessage::ForwardPathResolution {
            auth_token: Some(AuthToken::bearer("path-token").unwrap()),
            group_id: Ulid::from_bytes([3u8; 16]),
            document_path: "datasets/private".to_string(),
            config_digest: [4u8; 32],
        };
        let bytes = postcard::to_allocvec(&message).unwrap();

        assert_eq!(
            postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
            message
        );
    }

    #[test]
    fn read_errors_roundtrip() {
        for error in [
            MetadataReadError::Unauthorized,
            MetadataReadError::Forbidden,
            MetadataReadError::NotFound,
            MetadataReadError::Unavailable,
        ] {
            let query = MetadataTransportMessage::QueryResults { result: Err(error) };
            let search = MetadataTransportMessage::SearchResults { result: Err(error) };
            let buckets = MetadataTransportMessage::BucketSearchResults { result: Err(error) };
            let objects = MetadataTransportMessage::ObjectSearchResults { result: Err(error) };

            for message in [query, search, buckets, objects] {
                let bytes = postcard::to_allocvec(&message).unwrap();
                assert_eq!(
                    postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
                    message
                );
            }
        }
    }

    #[test]
    fn legacy_reject_stable() {
        assert_eq!(
            postcard::to_allocvec(&MetadataTransportMessage::Reject(String::new())).unwrap(),
            vec![9, 0]
        );
        assert_eq!(
            postcard::to_allocvec(&MetadataTransportMessage::UpdateInvalidInput {
                message: String::new(),
            })
            .unwrap(),
            vec![10, 0]
        );
        assert_eq!(
            postcard::to_allocvec(&MetadataTransportMessage::SearchBuckets {
                auth_token: None,
                query: String::new(),
                key: None,
                extras: None,
                limit: 0,
                group_id: None,
                start_after: None,
                database: false,
            })
            .unwrap(),
            vec![12, 0, 0, 0, 0, 0, 0, 0, 0]
        );
    }

    #[test]
    fn oversized_tokens_rejected() {
        let oversized = "x".repeat(MAX_TOKEN_LEN + 1);

        assert!(AuthToken::bearer(oversized).is_err());
    }

    #[test]
    fn audit_variants_match() {
        let messages = [
            (
                MetadataTransportMessage::ForwardAuditPage {
                    request: AuditPageRequest {
                        auth_token: None,
                        config_digest: [0; 32],
                        realm_id: RealmId([0; 32]),
                        group_id: Ulid::nil(),
                        document_id: None,
                        start_after: None,
                        limit: 1,
                    },
                },
                AUDIT_REQUEST_VARIANT,
            ),
            (
                MetadataTransportMessage::ForwardedAuditPage {
                    result: Ok(AuditPageResponse {
                        records: Vec::new(),
                        next_start_after: None,
                    }),
                },
                AUDIT_RESPONSE_VARIANT,
            ),
        ];

        for (message, expected) in messages {
            let bytes = postcard::to_allocvec(&message).unwrap();
            assert_eq!(postcard::from_bytes::<u32>(&bytes).unwrap(), expected);
            assert_eq!(frame_class(&message), AUDIT_FRAME);
        }
    }

    #[test]
    fn bearer_round_trips() {
        let token = AuthToken::bearer("bearer-token").unwrap();
        let bytes = postcard::to_allocvec(&token).unwrap();

        let decoded = postcard::from_bytes::<AuthToken>(&bytes).unwrap();

        assert_eq!(decoded, token);
        let AuthToken::Bearer(bearer) = decoded else {
            panic!("expected bearer token");
        };
        assert_eq!(bearer.as_str(), "bearer-token");
    }

    #[test]
    fn internal_auth_roundtrip() {
        let realm_id = RealmId([7; 32]);
        let auth = AuthContext {
            user_id: UserId::new(Ulid::from_bytes([8; 16]), realm_id),
            realm_id,
            path_restrictions: Some(vec![PathRestriction {
                pattern: format!("/{realm_id}/g/**"),
                permission: Permission::READ,
            }]),
            session: None,
        };
        let token = AuthToken::internal(auth);
        let bytes = postcard::to_allocvec(&token).unwrap();

        assert_eq!(postcard::from_bytes::<AuthToken>(&bytes).unwrap(), token);
    }

    #[test]
    fn oversized_decode_rejected() {
        #[derive(Serialize)]
        enum RawAuthToken {
            Bearer(String),
        }

        #[derive(Serialize)]
        enum RawTransportMessage {
            QueryGraphs {
                auth_token: Option<RawAuthToken>,
                graph_iris: Option<Vec<String>>,
                sparql: String,
            },
        }

        let bytes = postcard::to_allocvec(&RawTransportMessage::QueryGraphs {
            auth_token: Some(RawAuthToken::Bearer("x".repeat(MAX_TOKEN_LEN + 1))),
            graph_iris: None,
            sparql: "ASK {}".to_string(),
        })
        .unwrap();

        assert!(postcard::from_bytes::<MetadataTransportMessage>(&bytes).is_err());
    }

    /// The realm documents as realm nodes sent them before the node display names.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct EarlierDocuments {
        realm_config: Vec<u8>,
        realm_authorization: Option<Vec<u8>>,
        owner: Option<Vec<u8>>,
        groups: Vec<DeviceGroupDocuments>,
        node_infos: Vec<NodeInfoDocument>,
        management_urls: Vec<String>,
        clock: AdminDocumentClock,
    }

    fn documents(names: &[(u8, &str)]) -> RealmDocuments {
        RealmDocuments {
            realm_config: vec![1, 2, 3],
            realm_authorization: None,
            owner: Some(vec![4]),
            groups: Vec::new(),
            node_infos: Vec::new(),
            management_urls: vec!["https://m.example".to_string()],
            clock: AdminDocumentClock::default(),
            node_names: names
                .iter()
                .map(|(seed, name)| {
                    let node = iroh::SecretKey::from_bytes(&[*seed; 32]).public();
                    (node, name.to_string())
                })
                .collect(),
            node_places: Default::default(),
        }
    }

    fn placed(documents: &mut RealmDocuments) {
        let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
        let place = crate::structs::identity::realm::NodePlace {
            name: Some("Giessen".to_string()),
            coordinates: None,
        };
        documents.node_places.insert(node, place);
    }

    fn earlier(documents: &RealmDocuments) -> EarlierDocuments {
        EarlierDocuments {
            realm_config: documents.realm_config.clone(),
            realm_authorization: documents.realm_authorization.clone(),
            owner: documents.owner.clone(),
            groups: documents.groups.clone(),
            node_infos: documents.node_infos.clone(),
            management_urls: documents.management_urls.clone(),
            clock: documents.clock.clone(),
        }
    }

    fn fetched(documents: RealmDocuments) -> Vec<u8> {
        postcard::to_allocvec(&MetadataTransportMessage::FetchedRealmDocuments {
            result: Ok(documents),
        })
        .unwrap()
    }

    #[test]
    fn realm_documents_compatible() {
        // Nodes and devices upgrade one by one, so each must read the other's reply.
        let named = documents(&[(2, "Lab laptop")]);
        let bytes = fetched(named.clone());
        let (variant, rest) = postcard::take_from_bytes::<u32>(&bytes).unwrap();
        let read_by_older: Result<EarlierDocuments, SyncRefusal> =
            postcard::from_bytes(rest).unwrap();
        assert_eq!(read_by_older, Ok(earlier(&named)));

        let plain = documents(&[]);
        let older_reply = [
            postcard::to_allocvec(&variant).unwrap(),
            postcard::to_allocvec(&Ok::<_, SyncRefusal>(earlier(&plain))).unwrap(),
        ]
        .concat();
        assert_eq!(
            decode_message(&older_reply).unwrap(),
            MetadataTransportMessage::FetchedRealmDocuments { result: Ok(plain) }
        );

        // A realm node of the build before the places sends the names but no places.
        let mut with_place = named.clone();
        placed(&mut with_place);
        let bytes = fetched(with_place);
        let (_, rest) = postcard::take_from_bytes::<u32>(&bytes).unwrap();
        let read_by_older: Result<EarlierDocuments, SyncRefusal> =
            postcard::from_bytes(rest).unwrap();
        assert_eq!(read_by_older, Ok(earlier(&named)));
        let names_only = fetched(named.clone());
        let names_only = &names_only[..names_only.len() - 1];
        assert_eq!(
            decode_message(names_only).unwrap(),
            MetadataTransportMessage::FetchedRealmDocuments { result: Ok(named) }
        );
    }

    #[test]
    fn refuses_truncated_names() {
        // Padding a reply cut inside its names would install a name nobody set.
        let bytes = fetched(documents(&[(2, "Lab laptop")]));
        let without_places = &bytes[..bytes.len() - 1];
        assert!(decode_message(&without_places[..without_places.len() - 1]).is_err());
        // Padding a reply cut inside its places would install a place nobody set.
        let mut with_place = documents(&[]);
        placed(&mut with_place);
        let bytes = fetched(with_place);
        assert!(decode_message(&bytes[..bytes.len() - 1]).is_err());
        // Other messages never get the padding.
        let request = postcard::to_allocvec(&MetadataTransportMessage::FetchRealmDocuments {
            auth_token: AuthToken::bearer("token").unwrap(),
        })
        .unwrap();
        assert!(decode_message(&request[..request.len() - 1]).is_err());
    }

    #[test]
    fn rejects_large_audit() {
        let message = MetadataTransportMessage::ForwardedAuditPage {
            result: Ok(AuditPageResponse {
                records: vec![AuditPageEntry {
                    key: vec![0u8; crate::audit::AUDIT_KEY_BYTES],
                    record: MetadataAuditRecord {
                        realm_id: RealmId([1u8; 32]),
                        group_id: Ulid::from_bytes([2u8; 16]),
                        document_id: Ulid::from_bytes([3u8; 16]),
                        graph_iri: "x".repeat(MAX_PAGE_BYTES + AUDIT_FRAME_OVERHEAD),
                        user_id: UserId::local(Ulid::from_bytes([4u8; 16]), RealmId([1u8; 32])),
                        node_id: iroh::SecretKey::from_bytes(&[5u8; 32]).public(),
                        operation: MetadataAuditOperation::Create,
                        occurred_at_ms: 0,
                        details: None,
                    },
                }],
                next_start_after: None,
            }),
        };

        assert!(encode_message(&message).is_err());
    }

    fn assert_auth_token(message: MetadataTransportMessage) {
        let value = serde_json::to_value(message).unwrap();
        let fields = value
            .as_object()
            .and_then(|variants| variants.values().next())
            .and_then(|variant| variant.as_object())
            .unwrap();

        assert!(fields.contains_key("auth_token"));
        assert!(!fields.contains_key("auth_context"));
    }
}
