//! Rewrites a stored copy into another format inside the adapter. The plaintext of a converted
//! copy goes from the old copy straight into the new writer, never to an operation or reader.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{Opening, StoredArchive, read_within, working_set};
use crate::blob::BlobHandler;
use crate::blob::backend::build_backend_path;
use crate::blob::frames::read_range;
use crate::blob::io::compose_chunk;
use crate::blob::unlock::LeaseGuard;
use aruna_core::errors::BlobError;
use aruna_core::events::BlobEvent;
use aruna_core::stream::BackendStream;
use aruna_core::structs::storage::blob::{ArchiveKey, BackendLocation, ResolvedBackend};
use aruna_core::structs::storage::encryption::{BucketKeyError, BucketKeyRef, ReadLease};
use aruna_core::structs::storage::format::{PithosLayout, StoredFormat, StoredLayout};
use bytes::Bytes;
use futures::Stream;
use opendal::{Operator, Writer};
use pithos_lib::archive::{AccessKeys, AsyncArchive, GrantReplacement, OpenOptions};
use pithos_lib::crypto::{PrivateKey, PublicKey};
use pithos_lib::error::PithosError;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime};
use tokio::time::timeout;
use ulid::Ulid;
use zeroize::Zeroizing;

/// Bytes of the old archive copied per backend read during a grant replacement.
const COPY_CHUNK: u64 = 8 << 20;

/// Makes a sendable stream shareable: it is only polled through `&mut self`.
struct Exclusive<S>(Mutex<Pin<Box<S>>>);

impl<S: Stream> Stream for Exclusive<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<S::Item>> {
        match self.get_mut().0.get_mut() {
            Ok(stream) => stream.as_mut().poll_next(context),
            Err(_) => Poll::Ready(None),
        }
    }
}

impl BlobHandler {
    /// Writes `source` again in the format of `target` and answers the new copy, whose
    /// reservation stays held. `grants_only` keeps the sealed blocks and grants them to the
    /// target key; otherwise the copy is decoded and encoded again. `object` also gets grants.
    pub(in crate::blob) async fn rewrite_copy(
        &self,
        bucket: &str,
        key: &str,
        source: BackendLocation,
        lease: Option<ReadLease>,
        target: ResolvedBackend,
        (grants_only, object): (bool, Option<[u8; 32]>),
    ) -> BlobEvent {
        let lease_ref = lease.as_ref();
        let result = match grants_only {
            true => {
                let replace =
                    self.replace_grants(bucket, key, &source, lease_ref, (target, object));
                Box::pin(replace).await
            }
            false => {
                Box::pin(self.reencode(bucket, key, source, lease_ref, (target, object))).await
            }
        };
        // The lease keeps the source key and archive until the new copy is written.
        drop(lease);
        result.unwrap_or_else(BlobEvent::Error)
    }

    async fn reencode(
        &self,
        bucket: &str,
        key: &str,
        source: BackendLocation,
        lease: Option<&ReadLease>,
        (target, object): (ResolvedBackend, Option<[u8; 32]>),
    ) -> Result<BlobEvent, BlobError> {
        // One reservation covers the read and the write, so two rewrites never wait half-held.
        // Work above the node budget is refused, never clipped to fit.
        let read_share = match &source.format.layout {
            StoredLayout::Pithos(_) => working_set(source.blob_size),
            _ => 0,
        };
        let write_share = match target.encryption {
            Some(_) => working_set(source.blob_size),
            None => 0,
        };
        let mut permit = match read_share + write_share {
            0 => None,
            share => Some(self.reserve_read(read_share, share).await?),
        };
        let plain = match &source.format.layout {
            StoredLayout::Pithos(layout) => {
                let keys = self.lease_keys(&source, lease)?;
                let operator = self.operator_from_location(&source)?;
                let path = self.object_path(&source)?;
                let range = 0..source.blob_size;
                let idle = self.transfer_idle_timeout();
                let opening = Opening {
                    original: source.blob_size,
                    share: permit.clone(),
                };
                let stream =
                    read_within(operator, path, layout, keys, range, idle, opening).await?;
                BackendStream::new(Exclusive(Mutex::new(Box::pin(stream))))
            }
            _ => match Box::pin(self.read_blob(source.clone())).await {
                BlobEvent::ReadFinished { blob, .. } => blob,
                BlobEvent::Error(error) => return Err(error),
                _ => return Err(BlobError::ReadError("unexpected read event".to_string())),
            },
        };
        // A sealed target takes the share into its encoder; otherwise it is held until the end.
        let reserved = target.encryption.and_then(|_| permit.take());
        let size = Some(source.blob_size);
        let created_by = source.created_by;
        let grants = (reserved, object);
        let written =
            self.write_granted_blob((bucket, key), target, created_by, plain, size, grants);
        let event = Box::pin(written).await;
        drop(permit);
        Ok(match event {
            BlobEvent::WriteFinished { location } => BlobEvent::CopyRewritten { location },
            BlobEvent::Error(BlobError::WriteCleanup { location, message }) => {
                // Nobody else releases this copy, so the cleanup may take it at once.
                self.clear_active(location.ulid);
                BlobEvent::Error(BlobError::WriteCleanup { location, message })
            }
            other => other,
        })
    }

    /// The key of a sealed source, only through a lease admitted for exactly this archive.
    pub(in crate::blob) fn lease_keys(
        &self,
        source: &BackendLocation,
        lease: Option<&ReadLease>,
    ) -> Result<AccessKeys, BlobError> {
        let key = (source.format.bucket_key()).ok_or_else(super::needs_bucket_key)?;
        // The lease keeps its own key, so a lock after admission does not stop this rewrite.
        let secret = lease
            .filter(|lease| lease.key == key && lease.archive == ArchiveKey::of(source))
            .and_then(LeaseGuard::secret)
            .ok_or(BucketKeyError::Locked(key.bucket_id))?;
        let bytes = secret.bytes().expose();
        if bytes.len() != 32 {
            return Err(BucketKeyError::WrongKey.into());
        }
        let mut raw = Zeroizing::new([0u8; 32]);
        raw.copy_from_slice(bytes);
        Ok(AccessKeys::new().with_key(PrivateKey::from_raw(raw)))
    }

    /// The unlocked key of `key`, for the node vault copy of a bucket leaving `vault_locked`.
    pub(in crate::blob) fn read_unlocked(&self, key: BucketKeyRef) -> BlobEvent {
        let unlocked = match self.unlocks.lock() {
            Ok(mut registry) => registry.unlocked_key(key, Instant::now()),
            Err(_) => Err(BucketKeyError::Locked(key.bucket_id)),
        };
        match unlocked {
            Ok((private_key, _)) => BlobEvent::UnlockedKeyRead { key, private_key },
            Err(error) => BlobEvent::Error(error.into()),
        }
    }

    /// Opens `source` with its key, grants its piece keys only to the target key and writes the
    /// result to a new path: the old header is replaced, the blocks copied, the directory new.
    async fn replace_grants(
        &self,
        bucket: &str,
        key: &str,
        source: &BackendLocation,
        lease: Option<&ReadLease>,
        (target, object): (ResolvedBackend, Option<[u8; 32]>),
    ) -> Result<BlobEvent, BlobError> {
        let (StoredLayout::Pithos(layout), Some(plan)) = (&source.format.layout, target.encryption)
        else {
            let message = "grant replacement needs a sealed source and target";
            return Err(BlobError::WriteError(message.to_string()));
        };
        let keys = self.lease_keys(source, lease)?;
        // Covers the decoded view, the raw directory and the replacement held at once.
        let _budget = self.reserve_pithos(working_set(source.blob_size)).await?;
        let operator = self.operator_from_location(source)?;
        let path = self.object_path(source)?;
        let idle = self.transfer_idle_timeout();
        let stored = StoredArchive {
            operator: operator.clone(),
            path: path.clone(),
            idle,
        };
        let options = OpenOptions::default()
            .with_limits(super::open_limits(source.blob_size))
            .with_access_keys(keys)
            .with_expected_metadata_digest(layout.metadata_digest);
        let archive = AsyncArchive::open(stored, options, Some(layout.stored_size)).await;
        let archive = archive.map_err(integrity)?;
        let view = archive.view();
        let directory = read_range(&operator, &path, view.directory_range(), idle).await?;
        let recipient = PublicKey::from_raw(plan.public_key).map_err(|error| {
            BlobError::WriteError(format!("invalid bucket public key: {error}"))
        })?;
        let mut recipients = vec![recipient];
        if let Some(object) = object {
            let object = PublicKey::from_raw(object).map_err(|error| {
                BlobError::WriteError(format!("invalid object public key: {error}"))
            })?;
            recipients.push(object);
        }
        let replacement = view.replace_grants(&directory, recipients);
        let replacement = replacement.map_err(integrity)?;
        let new_layout = PithosLayout {
            stored_size: replacement.archive_len(),
            metadata_digest: replacement.metadata_digest(),
            storage_generation: plan.storage_generation,
        };
        let format = StoredFormat::pithos(new_layout, plan.key);
        let copy = (&operator, path.as_str(), &replacement);
        Box::pin(self.write_replacement(bucket, key, source, target, format, copy)).await
    }

    /// Reserves and writes the replacement like any new copy, so an unclear outcome is
    /// reconciled from its reservation.
    async fn write_replacement(
        &self,
        bucket: &str,
        key: &str,
        source: &BackendLocation,
        target: ResolvedBackend,
        format: StoredFormat,
        copy: (&Operator, &str, &GrantReplacement),
    ) -> Result<BlobEvent, BlobError> {
        let root = self.registry.config_for(&target.backend)?.root.clone();
        let ulid = Ulid::generate();
        let backend_path = build_backend_path(bucket, key, ulid)?;
        let template = BackendLocation {
            backend: target.backend.clone(),
            storage_class: target.storage_class.clone(),
            root,
            storage_bucket: String::new(),
            backend_path,
            ulid,
            format,
            created_by: source.created_by,
            created_at: SystemTime::now(),
            staging: false,
            partial: false,
            blob_size: source.blob_size,
            // A reservation with a hash counts as written, and its missing object as gone.
            hashes: HashMap::new(),
        };
        let Some(mut reservation) = self.hold_reservation(ulid) else {
            let message = "too many active blob reservations";
            return Err(BlobError::WriteError(message.to_string()));
        };
        let mut location = self.reserve_bucket(&target.backend, &template).await?;
        match self.copy_archive(&location, copy).await {
            Ok(()) => {
                location.hashes = source.hashes.clone();
                match self.finalize_reservation(&location).await {
                    Ok(()) => {
                        reservation.retain();
                        Ok(BlobEvent::CopyRewritten { location })
                    }
                    Err(error) => Ok(BlobEvent::Error(BlobError::WriteCleanup {
                        location,
                        message: error.to_string(),
                    })),
                }
            }
            // The durable reservation stays until cleanup; dropping the guard lets it run.
            Err(error @ BlobError::WriteCleanup { .. }) => Err(error),
            Err(error) => match self.release_reservation(&location).await {
                Ok(()) => Err(error),
                Err(cleanup) => Err(BlobError::WriteCleanup {
                    location,
                    message: format!("{error}; {cleanup}"),
                }),
            },
        }
    }

    async fn copy_archive(
        &self,
        location: &BackendLocation,
        copy: (&Operator, &str, &GrantReplacement),
    ) -> Result<(), BlobError> {
        let operator = self.operator_from_location(location)?;
        let path = self.object_path(location)?;
        let backend = self.registry.config_for(&location.backend)?.backend_type;
        let chunk = compose_chunk(&backend, copy.2.archive_len(), true);
        let io = self.io_timeout();
        let opened = match chunk {
            Some(chunk) => {
                let writer = operator.writer_with(&path).chunk(chunk).into_future();
                timeout(io, writer).await
            }
            None => timeout(io, operator.writer(&path)).await,
        };
        let mut writer = match opened {
            Ok(Ok(writer)) => writer,
            Ok(Err(error)) => return Err(BlobError::OperatorCreationFailed(error.to_string())),
            Err(_) => {
                return Err(BlobError::WriteCleanup {
                    location: location.clone(),
                    message: expired().to_string(),
                });
            }
        };
        let (mut abandoned, mut uncertain) = (false, false);
        let copied = self
            .copy_blocks(&mut writer, (&mut abandoned, &mut uncertain), copy)
            .await;
        let Err(error) = copied else {
            return Ok(());
        };
        let cleaned = self
            .clean_partial(
                Some(&mut writer),
                abandoned,
                Some(&operator),
                Some(&path),
                Some(location),
            )
            .await;
        match (uncertain || abandoned, cleaned) {
            (false, Ok(())) => Err(error),
            (_, Ok(())) => Err(BlobError::WriteCleanup {
                location: location.clone(),
                message: error.to_string(),
            }),
            (_, Err(cleanup)) => Err(BlobError::WriteCleanup {
                location: location.clone(),
                message: format!("{error}; {cleanup}"),
            }),
        }
    }

    async fn copy_blocks(
        &self,
        writer: &mut Writer,
        (abandoned, uncertain): (&mut bool, &mut bool),
        (old, old_path, replacement): (&Operator, &str, &GrantReplacement),
    ) -> Result<(), BlobError> {
        let (io, idle) = (self.io_timeout(), self.transfer_idle_timeout());
        let header = Bytes::copy_from_slice(&replacement.header());
        within(abandoned, idle, writer.write(header)).await?;
        let range = replacement.copy_range();
        let mut offset = range.start;
        while offset < range.end {
            let end = range.end.min(offset + COPY_CHUNK);
            let bytes = read_range(old, old_path, offset..end, idle).await?;
            within(abandoned, idle, writer.write(bytes)).await?;
            offset = end;
        }
        let directory = Bytes::copy_from_slice(replacement.directory());
        within(abandoned, idle, writer.write(directory)).await?;
        *uncertain = true;
        within(abandoned, io, writer.close()).await?;
        Ok(())
    }
}

async fn within<T>(
    abandoned: &mut bool,
    limit: Duration,
    call: impl Future<Output = opendal::Result<T>>,
) -> Result<T, BlobError> {
    let Ok(result) = timeout(limit, call).await else {
        *abandoned = true;
        return Err(expired());
    };
    result.map_err(|error| BlobError::WriteError(error.to_string()))
}

fn expired() -> BlobError {
    BlobError::WriteError("archive copy deadline expired".to_string())
}

fn integrity(error: PithosError) -> BlobError {
    BlobError::IntegrityCheckFailed(error.to_string())
}
