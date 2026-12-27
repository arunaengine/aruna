//! Defines the metadata transport messages and their framed read and write helpers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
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
use crate::structs::storage::place::{PlaceAsk, PlaceFound};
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
use crate::placement::cover::ShardSet;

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
        /// The cutover the asked node left the bucket in. It answers only once its own config
        /// shows that cutover, so a record its page lacks can never appear there later.
        left_in: Option<Ulid>,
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
        /// The request operation the caller used, which the holder judges the run's writes as.
        operation: String,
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
        metadata_bytes: u64,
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
    /// The holder accepted a receipt or an update as with `ForwardedJobRecord`, and its family is
    /// cancelled: the executor checks this cancel record and stops its runs.
    CancelledJobRecord {
        cancel: Box<JobRecordFrame>,
    },
    /// Like `ForwardJobRecord`, sent by a holder of the bucket or one a cutover replaced: the
    /// sender accepted these records as a holder and vouches for their authors.
    HandoverJobRecord {
        placement: PlacementRef,
        record: Box<JobRecordFrame>,
        attached: Vec<JobRecordFrame>,
    },
    /// A read of the documents in `shards` only. The node answers for the shards it serves by its
    /// own config and names the others, so the sender asks another holder for them.
    ReadShards {
        shards: ShardSet,
        /// One encoded read; kept as bytes so that a frame cannot nest reads without end.
        request: Vec<u8>,
    },
    ShardsRead {
        refused: ShardSet,
        /// The encoded answer of the read.
        answer: Vec<u8>,
    },
    /// A page of the documents the caller may read, sent inside `ReadShards`.
    ListDocuments {
        auth_token: Option<AuthToken>,
        request: Box<crate::metadata::api::DocumentPageRequest>,
    },
    ListedDocuments {
        result: Result<Box<crate::metadata::api::DocumentNodePage>, MetadataReadError>,
    },
    /// The summaries of documents the asked node just listed for the caller.
    SummarizeDocuments {
        auth_token: Option<AuthToken>,
        documents: Vec<Ulid>,
    },
    /// One summary per document in order; none for one the caller may not read or that is not
    /// ready on the node.
    DocumentSummaries {
        result: Result<Vec<Option<String>>, MetadataReadError>,
    },
    /// A page of the documents anyone may read, sent inside `ReadShards`.
    ListPublic {
        request: crate::metadata::api::PublicPageRequest,
    },
    ListedPublic {
        result: Result<Box<crate::metadata::api::PublicNodePage>, MetadataReadError>,
    },
    /// The number of live documents, with `group_id` those of one group by purpose. Only realm
    /// infrastructure nodes ask, since the count ignores the rights of a caller.
    CountDocuments {
        group_id: Option<GroupId>,
    },
    CountedDocuments {
        result: Result<crate::metadata::api::DocumentCounts, MetadataReadError>,
    },
    /// A page of the documents that name an IRI, sent inside `ReadShards`.
    ListReferences {
        auth_token: Option<AuthToken>,
        request: Box<crate::metadata::api::ReferencePageRequest>,
    },
    ListedReferences {
        result: Result<Box<crate::metadata::api::MetadataReferencesExecution>, MetadataReadError>,
    },
    /// The registry record of one document, sent inside `ReadShards`. Only realm infrastructure
    /// nodes ask, and they check the rights of their caller themselves.
    ReadRecord {
        document_id: Ulid,
    },
    RecordRead {
        result: Result<Option<Box<MetadataRegistryRecord>>, MetadataReadError>,
    },
    /// The faults for which a holder refused the crate of a forwarded create or update.
    ForwardedValidation {
        violations: Vec<super::MetadataValidationViolation>,
    },
    /// The holder cannot keep up with new documents and stored nothing of the forwarded create.
    ForwardedCreateBusy,
    /// A server asks whether this one holds a connection to the same places at a provider.
    AskPlaces {
        asks: Vec<PlaceAsk>,
        /// All servers the asking one knows.
        servers: BTreeSet<NodeId>,
    },
    /// One answer per asked place, in the same order.
    PlacesAnswered {
        result: Result<Vec<PlaceFound>, MetadataReadError>,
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
    /// Status read judged by the caller's rights; used by the typed status route.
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
    /// The store refuses the query itself, such as one over a limit, so no node answers it.
    Refused,
}

/// A runner failure is no verdict about the request, so the peer may ask again.
impl From<crate::calls::IoError> for MetadataReadError {
    fn from(_: crate::calls::IoError) -> Self {
        Self::Unavailable
    }
}

/// The read verdict of a failed graph effect: a missing graph is not found, invalid input is
/// refused, all else is unavailable.
pub fn metadata_read_error(error: MetadataError) -> MetadataReadError {
    match error {
        MetadataError::GraphNotFound => MetadataReadError::NotFound,
        MetadataError::InvalidInput(_) => MetadataReadError::Refused,
        MetadataError::TimedOut(_)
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
        | MetadataError::MissingDependencies(_)
        | MetadataError::NodeBusy => MetadataReadError::Unavailable,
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

/// `request` as one frame, limited to `shards` when given.
pub fn shard_frame(
    request: &MetadataTransportMessage,
    shards: Option<&ShardSet>,
) -> Result<Vec<u8>, String> {
    let request_frame = encode_message(request)?;
    let Some(shards) = shards else {
        return Ok(request_frame);
    };
    encode_message(&MetadataTransportMessage::ReadShards {
        shards: shards.clone(),
        request: request_frame,
    })
}

/// The answer in a reply to a [`shard_frame`] and the shards the node did not answer for.
pub fn shard_answer(
    reply: MetadataTransportMessage,
) -> Result<(MetadataTransportMessage, ShardSet), MetadataReadError> {
    match reply {
        MetadataTransportMessage::ShardsRead { refused, answer } => {
            let answer = decode_message(&answer).map_err(|_| MetadataReadError::Unavailable)?;
            Ok((answer, refused))
        }
        answer => Ok((answer, ShardSet::default())),
    }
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
        MetadataTransportMessage::ForwardExportDocument { metadata_bytes, .. }
        | MetadataTransportMessage::ForwardExportProfile { metadata_bytes, .. } => {
            Some(metadata_body_limit(*metadata_bytes))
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
/// read back into one export answer; an export answer the peer sent itself is refused.
pub fn decode_answer(bytes: &[u8]) -> Result<MetadataTransportMessage, String> {
    let answer = decode_message(bytes).map_err(|error| error.to_string())?;
    if matches!(answer, MetadataTransportMessage::ExportAnswer { .. }) {
        return Err("metadata export answer is not a wire message".to_string());
    }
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

/// Decodes one frame.
pub fn decode_message(bytes: &[u8]) -> Result<MetadataTransportMessage, postcard::Error> {
    postcard::from_bytes(bytes)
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
        MetadataTransportMessage::CancelledJobRecord { .. } => "cancelled_job_record",
        MetadataTransportMessage::HandoverJobRecord { .. } => "handover_job_record",
        MetadataTransportMessage::ForwardRecordPage { .. } => "forward_job_record_page",
        MetadataTransportMessage::ForwardedRecordPage { .. } => "forwarded_job_record_page",
        MetadataTransportMessage::ForwardLaunchOffer { .. } => "forward_launch_offer",
        MetadataTransportMessage::ForwardedLaunchOffer { .. } => "forwarded_launch_offer",
        MetadataTransportMessage::ForwardJobSubmission { .. } => "forward_job_submission",
        MetadataTransportMessage::ForwardedJobSubmission { .. } => "forwarded_job_submission",
        MetadataTransportMessage::ForwardedProfileValidation { .. } => {
            "forwarded_profile_validation"
        }
        MetadataTransportMessage::ForwardedValidation { .. } => "forwarded_validation",
        MetadataTransportMessage::ForwardedCreateBusy => "forwarded_create_busy",
        MetadataTransportMessage::AskPlaces { .. } => "ask_places",
        MetadataTransportMessage::PlacesAnswered { .. } => "places_answered",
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
        MetadataTransportMessage::ReadShards { .. } => "read_shards",
        MetadataTransportMessage::ShardsRead { .. } => "shards_read",
        MetadataTransportMessage::ListDocuments { .. } => "list_documents",
        MetadataTransportMessage::ListedDocuments { .. } => "listed_documents",
        MetadataTransportMessage::SummarizeDocuments { .. } => "summarize_documents",
        MetadataTransportMessage::DocumentSummaries { .. } => "document_summaries",
        MetadataTransportMessage::ListPublic { .. } => "list_public",
        MetadataTransportMessage::ListedPublic { .. } => "listed_public",
        MetadataTransportMessage::ListReferences { .. } => "list_references",
        MetadataTransportMessage::ListedReferences { .. } => "listed_references",
        MetadataTransportMessage::ReadRecord { .. } => "read_record",
        MetadataTransportMessage::RecordRead { .. } => "record_read",
        MetadataTransportMessage::CountDocuments { .. } => "count_documents",
        MetadataTransportMessage::CountedDocuments { .. } => "counted_documents",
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
#[path = "protocol_tests.rs"]
mod tests;
