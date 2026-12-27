//! Records where a file version came from, set once when the version is minted and never
//! changed, and the hop record a sync adds to its destination.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Both are server-authored and bounded; they never live in the user metadata map.

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::id::NodeId;
use crate::structs::execution::staging::PortableSourceDescriptor;
use crate::structs::identity::s3_session::S3Session;
use crate::structs::storage::global_id::GlobalId;
use crate::structs::storage::replication::VersionedObjectArn;
use crate::user::id::UserId;

/// A device name in an upload origin is at most this long.
pub const MAX_DEVICE_BYTES: usize = 255;
/// A storage key in an import origin is at most one S3 key long.
pub const MAX_KEY_BYTES: usize = 1024;

/// One exact object version elsewhere: the global id of a distributed bucket's version, or
/// the versioned node ARN of an ordinary bucket's version.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OriginVersion {
    Global(GlobalId),
    Node(VersionedObjectArn),
}

impl OriginVersion {
    /// The identifier a dataset names the version by.
    pub fn to_id(&self) -> String {
        match self {
            Self::Global(global) => global.to_url(),
            Self::Node(arn) => arn.to_w3id(),
        }
    }

    /// Whether a dataset may name the version: a global id is opaque, while a node ARN spells
    /// out the bucket and key of a bucket whose readers are unknown.
    pub fn publishable(&self) -> bool {
        matches!(self, Self::Global(_))
    }
}

/// The kind of client an upload came through.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum UploadClient {
    /// S3 signed with a temporary session credential, which only the portal requests.
    Portal,
    /// S3 signed with a stored access key.
    S3,
    /// A desktop device published the file and this node pulled it.
    Device,
}

impl UploadClient {
    /// The client of an S3 upload, by the kind of credential that signed it.
    pub fn from_access_key(access_key: &str) -> Self {
        match S3Session::is_session_key(access_key) {
            true => Self::Portal,
            false => Self::S3,
        }
    }
}

/// How a version's content got into its bucket. `job_id` names the system job that wrote it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum VersionOrigin {
    /// A client wrote the bytes; the uploader and time are the version's creator and time.
    Upload {
        node_id: NodeId,
        /// The authenticated device the file came from, when known.
        device: Option<String>,
        client: Option<UploadClient>,
    },
    /// An external source, registered without copying or copied in. The source root, path and
    /// observation are the version's own source binding, never copied here.
    Source { job_id: Option<Ulid> },
    /// CopyObject or a snapshot copy minted this version from another one.
    Copy {
        from: OriginVersion,
        job_id: Option<Ulid>,
    },
    /// Registered in place from a storage backend folder of the group.
    Storage {
        backend_id: Ulid,
        key: String,
        job_id: Option<Ulid>,
    },
    /// A compute job wrote the version as a result.
    Job {
        run_id: Ulid,
        /// The person who submitted the job; `None` when the system started it.
        started_by: Option<UserId>,
    },
}

impl VersionOrigin {
    /// The origin of an S3 write: a run's workspace credential writes as its job.
    pub fn s3_write(node_id: NodeId, access_key: &str, user_id: UserId) -> Self {
        use crate::structs::execution::job::local::credential_job_id;
        match credential_job_id(access_key) {
            Some(job_id) => Self::Job {
                run_id: Ulid::from_bytes(job_id.to_bytes()),
                started_by: Some(user_id).filter(|user| !user.is_nil()),
            },
            None => Self::Upload {
                node_id,
                device: None,
                client: Some(UploadClient::from_access_key(access_key)),
            },
        }
    }

    /// The job a copy signed with `access_key` runs as: a run's workspace credential copies as
    /// its run, any other credential as no job.
    pub fn copy_job(access_key: &str) -> Option<Ulid> {
        use crate::structs::execution::job::local::credential_job_id;
        credential_job_id(access_key).map(|job_id| Ulid::from_bytes(job_id.to_bytes()))
    }

    /// Whether the record stays within its size budget.
    pub fn bounded(&self) -> bool {
        match self {
            Self::Upload { device, .. } => device
                .as_ref()
                .is_none_or(|device| device.len() <= MAX_DEVICE_BYTES),
            Self::Storage { key, .. } => key.len() <= MAX_KEY_BYTES,
            Self::Copy {
                from: OriginVersion::Node(arn),
                ..
            } => arn.key.len() <= MAX_KEY_BYTES,
            Self::Source { .. } | Self::Copy { .. } | Self::Job { .. } => true,
        }
    }
}

/// The last sync that carried a version into this bucket: separate from its origin, which the
/// destination keeps unchanged.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncHop {
    pub relationship_id: Ulid,
    /// The exact source version the sync delivered.
    pub from: OriginVersion,
}

/// The external source a reference version reads: its public URL when it has one, the path
/// within the source and the source's own version id, when the source names one.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourcePin {
    pub url: Option<String>,
    pub path: String,
    pub source_version: Option<String>,
}

impl SourcePin {
    /// The pin of one source: its URL only when anyone may read it, as run records are shared.
    pub fn of(descriptor: &PortableSourceDescriptor) -> Self {
        Self {
            url: publishable(descriptor)
                .then(|| public_source_url(descriptor))
                .flatten(),
            path: descriptor.source_path.clone(),
            source_version: descriptor.version_selector.clone(),
        }
    }

    /// The pin of a source that served a read: an HTTP source without a public URL is named
    /// by its server only, never by its path, credentials or query.
    pub fn served(descriptor: &PortableSourceDescriptor) -> Self {
        use crate::structs::execution::source_connector::SourceConnectorKind;
        let mut pin = Self::of(descriptor);
        if pin.url.is_none() && descriptor.kind == SourceConnectorKind::Http {
            pin.url = (bare_endpoint(descriptor).map(|url| url.origin()))
                .filter(url::Origin::is_tuple)
                .map(|origin| origin.ascii_serialization());
        }
        pin
    }
}

/// What a dataset may say about a file's origin, read from the same pinned version. Uploads
/// and imports in place give nothing: users, devices and storage paths stay private.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OriginProjection {
    /// `isBasedOn` an identifier or URL.
    BasedOn { id: String },
    /// The run crate convention: a `CreateAction` of the run with this file as `result`.
    CreatedBy { run_id: Ulid },
    /// An `identifier` the database's parser found; computed per read, never stored.
    Identifier {
        name: String,
        value: String,
        url: String,
    },
}

/// The publication-safe projection of an origin and hop. `source_url` is the public URL of
/// the version's external source, when it has one.
pub fn project(
    origin: Option<&VersionOrigin>,
    hop: Option<&SyncHop>,
    source_url: Option<String>,
) -> Vec<OriginProjection> {
    let mut projection = Vec::new();
    match origin {
        Some(VersionOrigin::Source { .. }) => {
            projection.extend(source_url.map(|id| OriginProjection::BasedOn { id }));
        }
        Some(VersionOrigin::Copy { from, .. }) if from.publishable() => {
            projection.push(OriginProjection::BasedOn { id: from.to_id() })
        }
        Some(VersionOrigin::Job { run_id, .. }) => {
            projection.push(OriginProjection::CreatedBy { run_id: *run_id })
        }
        Some(
            VersionOrigin::Upload { .. }
            | VersionOrigin::Storage { .. }
            | VersionOrigin::Copy { .. },
        )
        | None => {}
    }
    if let Some(hop) = hop.filter(|hop| hop.from.publishable()) {
        let id = hop.from.to_id();
        if !projection.contains(&OriginProjection::BasedOn { id: id.clone() }) {
            projection.push(OriginProjection::BasedOn { id });
        }
    }
    projection
}

/// Whether a dataset may name the source: only a source anyone can read without credentials,
/// an S3 bucket read unsigned. Other kinds may hold credentials the descriptor does not show.
pub fn publishable(descriptor: &PortableSourceDescriptor) -> bool {
    use crate::structs::execution::source_connector::SourceConnectorKind;
    descriptor.kind == SourceConnectorKind::S3
        && descriptor.namespace.is_none()
        && descriptor
            .public_config
            .get("skip_signature")
            .map(String::as_str)
            == Some("true")
}

/// The public URL of an external source object, from the descriptor's public settings:
/// endpoint, bucket and root, then the path. Device folders and Aruna sources have none.
pub fn public_source_url(descriptor: &PortableSourceDescriptor) -> Option<String> {
    use crate::structs::execution::source_connector::SourceConnectorKind;
    if !matches!(
        descriptor.kind,
        SourceConnectorKind::Http
            | SourceConnectorKind::S3
            | SourceConnectorKind::Webdav
            | SourceConnectorKind::Ftp
    ) {
        return None;
    }
    let config = &descriptor.public_config;
    let mut url = bare_endpoint(descriptor)?;
    {
        let mut segments = url.path_segments_mut().ok()?;
        segments.pop_if_empty();
        for part in ["bucket", "root"]
            .iter()
            .filter_map(|name| config.get(*name))
            .map(|part| part.trim_matches('/'))
            .chain(std::iter::once(
                descriptor.source_path.trim_start_matches('/'),
            ))
            .filter(|part| !part.is_empty())
        {
            segments.extend(part.split('/'));
        }
    }
    Some(url.into())
}

/// The source endpoint without user info, query or fragment, which may carry credentials.
fn bare_endpoint(descriptor: &PortableSourceDescriptor) -> Option<url::Url> {
    let mut url = url::Url::parse(descriptor.public_config.get("endpoint")?).ok()?;
    url.set_username("").ok()?;
    url.set_password(None).ok()?;
    url.set_query(None);
    url.set_fragment(None);
    Some(url)
}

#[cfg(test)]
#[path = "origin_tests.rs"]
mod tests;
