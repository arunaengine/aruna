//! Opens S3 sessions and moves files: multipart uploads that resume, downloads checked by BLAKE3.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::client::Api;
use crate::error::{CliError, s3_error};
use aruna_wire::info::InfoResponse;
use aruna_wire::session::{CLIENT_REFRESH_WINDOW, SessionTokenResponse};
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::{ByteStream, Length};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use reqwest::Method;
use serde::Serialize;
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;
use tokio::task::JoinSet;

/// Any well-formed region is accepted; tools expect the AWS default.
pub const S3_REGION: &str = "us-east-1";
const MAX_PARTS: u64 = 10_000;
const PART_UPLOADS: usize = 4;
const PARTIAL_SUFFIX: &str = ".aruna-part";
/// Random characters in a scratch file name, fixed so that `is_scratch` can recognize it.
const SCRATCH_RANDOM: usize = 6;
/// The message of the node's refusal to refresh an expired session.
const SESSION_EXPIRED: &str = "session has expired";
const REFRESH_BEFORE: chrono::TimeDelta =
    chrono::TimeDelta::seconds(CLIENT_REFRESH_WINDOW.as_secs() as i64);

/// The folder of upload records below the config folder.
pub(crate) const UPLOAD_RECORDS: &str = "uploads";

/// A short-lived S3 session of one group on one node, and the endpoint it is used at.
/// Restrictions are set only for a path-restricted token, which can neither refresh nor revoke.
#[derive(Clone, Debug)]
pub struct S3Session {
    pub token: SessionTokenResponse,
    pub endpoint: String,
}

/// Asks `api`'s node for an S3 session of `group_id`; it is valid on that node only.
/// `fallback` is the endpoint used when the node publishes none.
pub async fn open_session(
    api: &Api,
    group_id: &str,
    fallback: Option<&str>,
) -> Result<S3Session, CliError> {
    match request_session(api, group_id, fallback).await {
        Err(CliError::Api(error)) if error.status == 403 => Err(refused(group_id)),
        other => other,
    }
}

/// The S3 endpoint `api`'s node publishes, else `fallback`.
pub(crate) async fn node_endpoint(
    api: &Api,
    fallback: Option<&str>,
    node_id: &str,
) -> Result<String, CliError> {
    let info: InfoResponse = api.get("system/info", &[]).await?;
    info.services
        .interfaces
        .s3
        .url
        .or_else(|| fallback.map(str::to_string))
        .ok_or_else(|| {
            CliError::routing(format!(
                "node {node_id} publishes no S3 endpoint; pass --s3-endpoint"
            ))
        })
}

/// Revokes a session; a failure only warns, as the session ends at its expiry anyway.
/// A path-restricted token may not revoke, so its session is left to expire.
pub async fn revoke_session(api: &Api, session: &S3Session) {
    let token = &session.token;
    if !token.restrictions.is_empty() {
        return;
    }
    let path = format!("access/s3/sessions/{}", token.access_key_id);
    if let Err(error) = api.delete(&path).await {
        eprintln!(
            "warning: the S3 session {} was not revoked: {error}",
            token.access_key_id
        );
    }
}

pub fn s3_client(session: &S3Session) -> aws_sdk_s3::Client {
    let token = &session.token;
    let credentials = Credentials::new(
        &token.access_key_id,
        &token.secret_access_key,
        Some(token.session_token.clone()),
        None,
        "aruna-cli",
    );
    let config = client_config(&session.endpoint)
        .credentials_provider(credentials)
        .build();
    aws_sdk_s3::Client::from_conf(config)
}

/// One group's S3 client on one node: a session that is refreshed before it expires and revoked
/// at the end, or unsigned reads of public objects for a caller the node gives no session.
pub struct S3Access {
    api: Api,
    session: Option<S3Session>,
    client: aws_sdk_s3::Client,
    endpoint: String,
    /// The group and endpoint fallback a lapsed session is taken again for.
    group_id: String,
    fallback: Option<String>,
}

impl S3Access {
    /// Opens a session; with `read_only`, a refused session falls back to unsigned reads.
    pub async fn open(
        api: &Api,
        group_id: &str,
        fallback: Option<&str>,
        read_only: bool,
    ) -> Result<Self, CliError> {
        let session = match request_session(api, group_id, fallback).await {
            Err(CliError::Api(error)) if error.status == 403 && read_only => None,
            Err(CliError::Api(error)) if error.status == 403 => return Err(refused(group_id)),
            other => Some(other?),
        };
        let (client, endpoint) = match &session {
            Some(session) => (s3_client(session), session.endpoint.clone()),
            None => {
                let node_id = api.node_id.clone().unwrap_or_default();
                let endpoint = node_endpoint(api, fallback, &node_id).await?;
                let config = client_config(&endpoint).allow_no_auth().build();
                (aws_sdk_s3::Client::from_conf(config), endpoint)
            }
        };
        Ok(Self {
            api: api.clone(),
            session,
            client,
            endpoint,
            group_id: group_id.to_string(),
            fallback: fallback.map(str::to_string),
        })
    }

    /// The resolved S3 endpoint URL this access targets.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The client, after refreshing a session that is about to expire, or taking a new one for
    /// the same group from the same node once it expired, as after a long wait for a record.
    pub async fn client(&mut self) -> Result<aws_sdk_s3::Client, CliError> {
        let Some(session) = &self.session else {
            return Ok(self.client.clone());
        };
        let token = session.token.clone();
        let zero = chrono::TimeDelta::zero();
        let now = chrono::Utc::now();
        if expires_within(&token.expires_at, now, zero) {
            return self.reacquire().await;
        }
        if !expires_within(&token.expires_at, now, REFRESH_BEFORE) {
            return Ok(self.client.clone());
        }
        if !token.restrictions.is_empty() {
            return Err(cannot_refresh(&token.expires_at));
        }
        let path = format!("access/s3/sessions/{}/refresh", token.access_key_id);
        let body = serde_json::json!({});
        match self.api.send(Method::POST, &path, &body).await {
            Ok(token) => {
                let fresh = resolve_session(&self.api, self.fallback.as_deref(), token).await?;
                return self.adopt(fresh).await;
            }
            Err(error) => {
                // A lapsed, expired, swept or evicted session is taken again. Any other failure
                // keeps the old pair, as a new session can evict another transfer's at the limit.
                let lapsed = expires_within(&token.expires_at, chrono::Utc::now(), zero);
                if lapsed || session_gone(&error) {
                    return self.reacquire().await;
                }
            }
        }
        Ok(self.client.clone())
    }

    /// Takes a new session for the same group from the same node; the node refuses to refresh
    /// an expired one.
    async fn reacquire(&mut self) -> Result<aws_sdk_s3::Client, CliError> {
        let fresh = request_session(&self.api, &self.group_id, self.fallback.as_deref()).await?;
        self.adopt(fresh).await
    }

    /// Holds a refreshed or new session of the held issuer and endpoint. One of another is
    /// revoked, as uploads lock records of the held destination.
    async fn adopt(&mut self, fresh: S3Session) -> Result<aws_sdk_s3::Client, CliError> {
        let issuer = (self.session.as_ref()).map(|held| &held.token.issuer_node.node_id);
        if fresh.endpoint != self.endpoint || issuer != Some(&fresh.token.issuer_node.node_id) {
            revoke_session(&self.api, &fresh).await;
            return Err(CliError::routing(format!(
                "the S3 destination of group {} changed during the transfer; rerun to continue",
                self.group_id
            )));
        }
        self.client = s3_client(&fresh);
        self.session = Some(fresh);
        Ok(self.client.clone())
    }

    /// Revokes the session, so it does not hold one of the few places a group has per node.
    pub async fn revoke(self) {
        if let Some(session) = &self.session {
            revoke_session(&self.api, session).await;
        }
    }
}

/// One byte range of a multipart upload; numbers start at 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Part {
    pub number: i32,
    pub offset: u64,
    pub length: u64,
}

/// A part the node already holds for an unfinished upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredPart {
    pub number: i32,
    pub size: u64,
    pub etag: String,
}

/// Splits `size` bytes into parts of `part_size`, grown so at most 10 000 parts are needed.
pub fn split_parts(size: u64, part_size: u64) -> Vec<Part> {
    let part_size = part_size.max(size.div_ceil(MAX_PARTS)).max(1);
    (0..size.div_ceil(part_size))
        .map(|index| {
            let offset = index * part_size;
            Part {
                number: index as i32 + 1,
                offset,
                length: part_size.min(size - offset),
            }
        })
        .collect()
}

/// For each part, the stored ETag it can reuse: same number, size and MD5.
pub fn reusable_parts(
    parts: &[Part],
    md5s: &[String],
    stored: &[StoredPart],
) -> Vec<Option<String>> {
    let by_number: std::collections::HashMap<i32, &StoredPart> =
        stored.iter().map(|held| (held.number, held)).collect();
    parts
        .iter()
        .zip(md5s)
        .map(|(part, md5)| {
            (by_number.get(&part.number))
                .filter(|held| held.size == part.length)
                .filter(|held| held.etag.trim_matches('"').eq_ignore_ascii_case(md5))
                .map(|held| held.etag.clone())
        })
        .collect()
}

/// What an upload sent and how much of it an earlier attempt had already stored.
#[derive(Clone, Debug, Serialize)]
pub struct Uploaded {
    pub size: u64,
    pub blake3: String,
    pub reused_parts: usize,
}

/// Uploads a file; above `part_size` as a multipart upload. The upload id is kept in `records`,
/// so only a rerun of the same transfer continues it, and never two runs at once.
pub async fn upload(
    access: &mut S3Access,
    (bucket, key): (&str, &str),
    path: &Path,
    part_size: u64,
    records: &Path,
) -> Result<Uploaded, CliError> {
    let size = tokio::fs::metadata(path).await?.len();
    if size <= part_size {
        // One read is hashed and sent, so the reported digest and size are of the sent bytes.
        let bytes = tokio::fs::read(path).await?;
        let (bytes, blake3) = tokio::task::spawn_blocking(move || {
            let blake3 = blake3::hash(&bytes).to_hex().to_string();
            (bytes, blake3)
        })
        .await
        .map_err(|error| CliError::Io(std::io::Error::other(error)))?;
        let size = bytes.len() as u64;
        let body = ByteStream::from(bytes);
        access
            .client()
            .await?
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(body)
            .send()
            .await
            .map_err(s3_error)?;
        return Ok(Uploaded {
            size,
            blake3,
            reused_parts: 0,
        });
    }
    let parts = split_parts(size, part_size);
    let (blake3, md5s) = {
        let (path, parts) = (path.to_path_buf(), parts.clone());
        tokio::task::spawn_blocking(move || digest_file(&path, &parts))
            .await
            .map_err(|error| CliError::Io(std::io::Error::other(error)))??
    };
    let named = (access.endpoint.as_str(), bucket, key, blake3.as_str());
    let (mut record, kept) = claim_record(upload_record(records, named, &parts)).await?;
    // Hashing and the wait for the record can outlast the session, so it refreshes only now.
    let client = access.client().await?;
    let resumed = match kept {
        Some(upload_id) => (stored_parts(&client, bucket, key, &upload_id).await?)
            .map(|stored| (upload_id, stored)),
        None => None,
    };
    let (upload_id, stored) = match resumed {
        Some(resumed) => resumed,
        None => {
            let created = client
                .create_multipart_upload()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .map_err(s3_error)?;
            let upload_id = created
                .upload_id
                .ok_or_else(|| CliError::S3("the node returned no upload id".into()))?;
            if let Err(error) = keep_id(&mut record, &upload_id) {
                // Without its record no run could resume or find the new upload, so it goes.
                let abort = client.abort_multipart_upload().bucket(bucket).key(key);
                if let Err(failed) = abort.upload_id(&upload_id).send().await {
                    eprintln!(
                        "warning: upload {upload_id} was not aborted: {}",
                        s3_error(failed)
                    );
                }
                return Err(error.into());
            }
            (upload_id, Vec::new())
        }
    };
    let reuse = reusable_parts(&parts, &md5s, &stored);
    let reused_parts = reuse.iter().filter(|etag| etag.is_some()).count();
    let mut etags: Vec<Option<String>> = reuse;
    let mut tasks = JoinSet::new();
    let pending: Vec<Part> = parts
        .iter()
        .filter(|part| etags[part.number as usize - 1].is_none())
        .copied()
        .collect();
    for part in pending {
        if tasks.len() >= PART_UPLOADS
            && let Some(done) = tasks.join_next().await
        {
            let (number, etag) = joined(done)?;
            check_part(&md5s, (number, &etag), path)?;
            etags[number as usize - 1] = Some(etag);
        }
        let client = access.client().await?;
        let (bucket, key) = (bucket.to_string(), key.to_string());
        let (upload_id, path) = (upload_id.clone(), path.to_path_buf());
        tasks
            .spawn(async move { send_part(&client, &bucket, &key, &upload_id, &path, part).await });
    }
    while let Some(done) = tasks.join_next().await {
        let (number, etag) = joined(done)?;
        check_part(&md5s, (number, &etag), path)?;
        etags[number as usize - 1] = Some(etag);
    }
    let completed: Vec<CompletedPart> = parts
        .iter()
        .zip(etags)
        .map(|(part, etag)| {
            CompletedPart::builder()
                .part_number(part.number)
                .set_e_tag(etag)
                .build()
        })
        .collect();
    access
        .client()
        .await?
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(&upload_id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(completed))
                .build(),
        )
        .send()
        .await
        .map_err(s3_error)?;
    clear_record(&mut record, key);
    Ok(Uploaded {
        size,
        blake3,
        reused_parts,
    })
}

/// Records `upload_id` as the provider upload of copying `path` to `bucket` and `key` at
/// `endpoint` in parts of `part_size` bytes, as an interrupted run leaves it.
#[cfg(feature = "test-hooks")]
pub(crate) async fn keep_upload(
    config_dir: &Path,
    (endpoint, bucket, key): (&str, &str, &str),
    (path, part_size): (&Path, u64),
    upload_id: &str,
) -> Result<(), CliError> {
    let parts = split_parts(std::fs::metadata(path)?.len(), part_size);
    let (blake3, _) = digest_file(path, &parts)?;
    let records = config_dir.join(UPLOAD_RECORDS);
    let record = upload_record(&records, (endpoint, bucket, key, &blake3), &parts);
    let (mut record, _) = claim_record(record).await?;
    keep_id(&mut record, upload_id)?;
    Ok(())
}

/// What a download wrote.
#[derive(Clone, Debug, Serialize)]
pub struct Downloaded {
    pub size: u64,
    pub blake3: String,
}

/// Downloads into a scratch file of its own, checks size and BLAKE3, then moves it to `dest`.
pub async fn download(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    dest: &Path,
    size: Option<u64>,
    blake3: Option<&str>,
) -> Result<Downloaded, CliError> {
    if let Some(parent) = dest
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    let answer = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .map_err(s3_error)?;
    let scratch = scratch_file(dest)?;
    let mut file = tokio::fs::File::from_std(scratch.as_file().try_clone()?);
    let mut hasher = blake3::Hasher::new();
    let mut body = answer.body;
    let mut written = 0u64;
    while let Some(chunk) = body
        .try_next()
        .await
        .map_err(|error| CliError::S3(format!("download of {key} broke off: {error}")))?
    {
        hasher.update(&chunk);
        file.write_all(&chunk).await?;
        written += chunk.len() as u64;
    }
    file.flush().await?;
    drop(file);
    let actual = hasher.finalize().to_hex().to_string();
    let wrong_size = size.is_some_and(|size| size != written);
    let wrong_digest = blake3.is_some_and(|expected| !expected.eq_ignore_ascii_case(&actual));
    if wrong_size || wrong_digest {
        return Err(CliError::Checksum {
            path: format!("{bucket}/{key}"),
            expected: blake3.unwrap_or("(size only)").to_string(),
            actual: format!("{actual} ({written} bytes)"),
        });
    }
    scratch.persist(dest).map_err(|error| error.error)?;
    Ok(Downloaded {
        size: written,
        blake3: actual,
    })
}

fn refused(group_id: &str) -> CliError {
    CliError::routing(format!(
        "the node refused an S3 session for group {group_id}: your roles grant no \
         access to the group's data on this node, or the node does not know the group yet"
    ))
}

async fn request_session(
    api: &Api,
    group_id: &str,
    fallback: Option<&str>,
) -> Result<S3Session, CliError> {
    let body = serde_json::json!({ "group_id": group_id });
    let token: SessionTokenResponse = api.send(Method::POST, "access/s3/sessions", &body).await?;
    resolve_session(api, fallback, token).await
}

/// The session of `token` at the endpoint its issuer names, else the one `api`'s node
/// publishes or `fallback`; without an endpoint the session is revoked.
async fn resolve_session(
    api: &Api,
    fallback: Option<&str>,
    token: SessionTokenResponse,
) -> Result<S3Session, CliError> {
    let mut session = S3Session {
        token,
        endpoint: String::new(),
    };
    let issuer = &session.token.issuer_node;
    session.endpoint = match issuer.s3_endpoint.clone() {
        Some(endpoint) => endpoint,
        None => match node_endpoint(api, fallback, &issuer.node_id).await {
            Ok(endpoint) => endpoint,
            Err(error) => {
                revoke_session(api, &session).await;
                return Err(error);
            }
        },
    };
    Ok(session)
}

fn client_config(endpoint: &str) -> aws_sdk_s3::config::Builder {
    aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(S3_REGION))
        .endpoint_url(endpoint)
        .force_path_style(true)
}

/// Whether the node refused a refresh because it no longer holds the session or it expired.
fn session_gone(error: &CliError) -> bool {
    let CliError::Api(error) = error else {
        return false;
    };
    error.status == 404 || (error.status == 409 && error.body.error == SESSION_EXPIRED)
}

fn cannot_refresh(expires_at: &str) -> CliError {
    CliError::usage(format!(
        "the S3 session expires at {expires_at} and a path-restricted token cannot refresh it; \
         rerun to continue, or sign in with an unrestricted token for longer transfers"
    ))
}

/// Whether an RFC 3339 expiry is less than `margin` away; an unreadable one never expires.
fn expires_within(
    expires_at: &str,
    now: chrono::DateTime<chrono::Utc>,
    margin: chrono::TimeDelta,
) -> bool {
    chrono::DateTime::parse_from_rfc3339(expires_at)
        .is_ok_and(|expiry| expiry.with_timezone(&chrono::Utc) - now < margin)
}

/// The BLAKE3 of the whole file and the MD5 of each part, in one pass.
fn digest_file(path: &Path, parts: &[Part]) -> std::io::Result<(String, Vec<String>)> {
    let mut file = std::fs::File::open(path)?;
    let mut whole = blake3::Hasher::new();
    let mut md5s = Vec::with_capacity(parts.len());
    let mut buffer = vec![0u8; 1 << 20];
    for part in parts {
        let mut context = md5::Context::new();
        let mut left = part.length;
        while left > 0 {
            let want = left.min(buffer.len() as u64) as usize;
            file.read_exact(&mut buffer[..want])?;
            whole.update(&buffer[..want]);
            context.consume(&buffer[..want]);
            left -= want as u64;
        }
        md5s.push(format!("{:x}", context.finalize()));
    }
    Ok((whole.finalize().to_hex().to_string(), md5s))
}

/// The record file of one transfer: its endpoint, bucket, key, content and part layout name it.
fn upload_record(records: &Path, named: (&str, &str, &str, &str), parts: &[Part]) -> PathBuf {
    let (endpoint, bucket, key, blake3) = named;
    let mut hasher = blake3::Hasher::new();
    for field in [endpoint, bucket, key, blake3] {
        hasher.update(&(field.len() as u64).to_le_bytes());
        hasher.update(field.as_bytes());
    }
    for part in parts {
        hasher.update(&part.offset.to_le_bytes());
        hasher.update(&part.length.to_le_bytes());
    }
    records.join(format!("{}.upload", hasher.finalize().to_hex()))
}

/// Opens and locks the record at `path`, waiting while another run holds it, and answers the
/// upload id an earlier run of the same transfer kept there. The lock ends with the file.
async fn claim_record(path: PathBuf) -> Result<(std::fs::File, Option<String>), CliError> {
    let claimed = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
        if let Some(folder) = path.parent() {
            std::fs::create_dir_all(folder)?;
        }
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        file.lock()?;
        let mut kept = String::new();
        file.read_to_string(&mut kept)?;
        let kept = kept.trim().to_string();
        Ok((file, (!kept.is_empty()).then_some(kept)))
    });
    Ok(claimed
        .await
        .map_err(|error| CliError::Io(std::io::Error::other(error)))??)
}

/// Marks a claimed record finished. The emptied file stays, so a run waiting on its lock and
/// every later run lock this same file.
fn finish_record(record: &mut std::fs::File) -> std::io::Result<()> {
    keep_id(record, "")
}

/// Finishes the record of a completed upload, best effort: the object exists, and a kept id
/// only makes a later run of the same file meet `NoSuchUpload` and start afresh.
fn clear_record(record: &mut std::fs::File, key: &str) {
    if let Err(error) = finish_record(record) {
        eprintln!("warning: the upload record of {key} was not cleared: {error}");
    }
}

/// Replaces the upload id in a claimed record; an empty id marks the transfer as finished.
fn keep_id(record: &mut std::fs::File, upload_id: &str) -> std::io::Result<()> {
    record.set_len(0)?;
    record.rewind()?;
    record.write_all(upload_id.as_bytes())?;
    record.sync_all()
}

/// A part's ETag is the MD5 of the bytes the node stored; another MD5 than the hashed one means
/// the file changed while it was sent, so the hashed digest would not describe the upload.
fn check_part(md5s: &[String], (number, etag): (i32, &str), path: &Path) -> Result<(), CliError> {
    let expected = (number as usize)
        .checked_sub(1)
        .and_then(|index| md5s.get(index));
    let etag = etag.trim_matches('"');
    match expected {
        Some(expected) if expected.eq_ignore_ascii_case(etag) => Ok(()),
        expected => Err(CliError::Checksum {
            path: path.display().to_string(),
            expected: format!(
                "part {number} with MD5 {}",
                expected.map_or("", String::as_str)
            ),
            actual: etag.to_string(),
        }),
    }
}

fn joined(
    done: Result<Result<(i32, String), CliError>, tokio::task::JoinError>,
) -> Result<(i32, String), CliError> {
    done.map_err(|error| CliError::Io(std::io::Error::other(error)))?
}

async fn send_part(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    path: &Path,
    part: Part,
) -> Result<(i32, String), CliError> {
    let body = ByteStream::read_from()
        .path(path)
        .offset(part.offset)
        .length(Length::Exact(part.length))
        .build()
        .await
        .map_err(|error| CliError::S3(error.to_string()))?;
    let answer = client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .part_number(part.number)
        .body(body)
        .send()
        .await
        .map_err(s3_error)?;
    let etag = answer
        .e_tag
        .ok_or_else(|| CliError::S3(format!("part {} returned no ETag", part.number)))?;
    Ok((part.number, etag))
}

/// The parts the node holds for `upload_id`, or `None` once the node no longer knows the upload.
async fn stored_parts(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<Option<Vec<StoredPart>>, CliError> {
    let mut stored = Vec::new();
    let mut marker = None;
    loop {
        let listed = client
            .list_parts()
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .set_part_number_marker(marker)
            .send()
            .await;
        let page = match listed {
            Ok(page) => page,
            Err(error)
                if error.as_service_error().and_then(|error| error.code())
                    == Some("NoSuchUpload") =>
            {
                return Ok(None);
            }
            Err(error) => return Err(s3_error(error)),
        };
        for part in page.parts.unwrap_or_default() {
            if let (Some(number), Some(size), Some(etag)) =
                (part.part_number, part.size, part.e_tag)
            {
                stored.push(StoredPart {
                    number,
                    size: size.max(0) as u64,
                    etag,
                });
            }
        }
        match (page.is_truncated, page.next_part_number_marker) {
            (Some(true), Some(next)) => marker = Some(next),
            _ => return Ok(Some(stored)),
        }
    }
}

/// A new file `.<name>.<random>.aruna-part` beside `dest`, removed on drop unless persisted. It
/// has the rights of the file it replaces, else those of any new file.
fn scratch_file(dest: &Path) -> std::io::Result<tempfile::NamedTempFile> {
    let folder = match dest.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let mut prefix = std::ffi::OsString::from(".");
    prefix.push(dest.file_name().unwrap_or_default());
    prefix.push(".");
    let mut builder = tempfile::Builder::new();
    builder
        .prefix(&prefix)
        .rand_bytes(SCRATCH_RANDOM)
        .suffix(PARTIAL_SUFFIX);
    #[cfg(unix)]
    {
        use std::fs::Permissions;
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        // A link is replaced itself, so only a file passes its rights on.
        let replaced = std::fs::symlink_metadata(dest)
            .ok()
            .filter(|old| old.is_file());
        let created = if replaced.is_some() { 0o600 } else { 0o666 };
        builder.permissions(Permissions::from_mode(created));
        let scratch = builder.tempfile_in(folder)?;
        if let Some(old) = replaced {
            let same_group = scratch.as_file().metadata()?.gid() == old.gid();
            if has_list(dest) || has_list(scratch.path()) {
                return Ok(scratch);
            }
            let rights = Permissions::from_mode(kept_rights(old.mode(), same_group));
            // A mount that refuses the change keeps the file private.
            let _ = scratch.as_file().set_permissions(rights);
        }
        Ok(scratch)
    }
    #[cfg(not(unix))]
    builder.tempfile_in(folder)
}

/// The rights a file with the mode `old` passes on. The members of its group count as others in
/// a file of another group, so there both get only what both had.
#[cfg(unix)]
fn kept_rights(old: u32, same_group: bool) -> u32 {
    if same_group {
        return old & 0o777;
    }
    let shared = (old >> 3) & old & 0o7;
    (old & 0o700) | (shared << 3) | shared
}

/// Whether the file at `path` has an access list, so its group bits are not the rights of its
/// group. A list that cannot be read counts too.
#[cfg(target_os = "linux")]
fn has_list(path: &Path) -> bool {
    use rustix::io::Errno;
    let list = rustix::fs::lgetxattr_query(path, "system.posix_acl_access");
    !matches!(list, Err(Errno::NODATA | Errno::OPNOTSUPP))
}

/// Other systems keep such lists too, but nothing here reads them, so the file stays private.
#[cfg(all(unix, not(target_os = "linux")))]
fn has_list(_: &Path) -> bool {
    true
}

/// Whether a file name has the `.<name>.<random>.aruna-part` form of `scratch_file`.
pub(crate) fn is_scratch(name: &str) -> bool {
    let Some(stem) = name
        .strip_prefix('.')
        .and_then(|rest| rest.strip_suffix(PARTIAL_SUFFIX))
    else {
        return false;
    };
    stem.rsplit_once('.').is_some_and(|(original, random)| {
        !original.is_empty()
            && random.len() == SCRATCH_RANDOM
            && random.bytes().all(|byte| byte.is_ascii_alphanumeric())
    })
}

#[cfg(test)]
#[path = "transfer_tests.rs"]
mod tests;
