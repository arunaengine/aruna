//! Prepared S3 writes of the NFS backend: the body of a publication or committed move read
//! from the effective file image in bounded chunks, and the routing and quota of the write.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use aruna_core::stream::{BackendStream, ByteStream};
use aruna_core::structs::storage::vfs::{NfsMountBinding, NfsMountTarget};
use aruna_ops_data::s3::object::put::{
    PreparePutError, PreparePutInput, PreparePutOperation, PutObjectConfig,
};
use aruna_ops_data::vfs::io::{ReadInput, VfsReadOperation};
use aruna_ops_data::vfs::{CHUNK_BYTES, VfsError};
use aruna_runner::driver::{DriverContext, chunked_body, drive, node_routing};
use bytes::Bytes;

use super::ArunaNfsBackend;
use crate::types::NfsStat4;

/// The bytes of `read`'s file image up to `size`, read in chunks of at most [`CHUNK_BYTES`]
/// only once the write consumes them, so no image is ever held in memory as a whole.
pub(super) fn image_body(context: Arc<DriverContext>, read: ReadInput, size: u64) -> ByteStream {
    let eof = Arc::new(AtomicBool::new(false));
    chunked_body::<VfsError, _, _>(size, CHUNK_BYTES, move |offset, length| {
        let (context, mut read, eof) = (context.clone(), read.clone(), eof.clone());
        async move {
            if eof.load(Ordering::Relaxed) {
                return Ok(None);
            }
            read.offset = offset;
            read.length = length;
            let chunk = drive(VfsReadOperation::new(read), &context).await?;
            if (chunk.data.len() as u32) < length || chunk.eof {
                eof.store(true, Ordering::Relaxed);
            }
            if chunk.data.is_empty() {
                return Ok(None);
            }
            Ok(Some(Bytes::from(chunk.data)))
        }
    })
}

/// The bucket of a bucket or folder binding.
pub(super) fn bucket_name(binding: &NfsMountBinding) -> Result<&str, NfsStat4> {
    match &binding.target {
        NfsMountTarget::Bucket { bucket, .. } | NfsMountTarget::Folder { bucket, .. } => {
            Ok(bucket.as_str())
        }
        NfsMountTarget::JobInputView { .. } => Err(NfsStat4::ReadOnly),
    }
}

impl ArunaNfsBackend {
    /// An ordinary write of `body` to `key` as the binding's principal, with the realm quota
    /// ceiling and the bucket's routing; the operation that runs it admits it again.
    pub(super) async fn put_config(
        &self,
        binding: &NfsMountBinding,
        key: &str,
        body: ByteStream,
        (size, exists): (u64, bool),
    ) -> Result<PutObjectConfig, NfsStat4> {
        let bucket = bucket_name(binding)?;
        let prepare = PreparePutOperation::new(PreparePutInput {
            realm_id: self.realm_id,
            node_id: self.node_id,
            user_id: binding.owner,
            bucket: bucket.to_string(),
            key: key.to_string(),
            content_length: size,
            exists,
            preassigned_version_id: None,
            routing: node_routing(&self.context),
        });
        let prepared = drive(prepare, &self.context)
            .await
            .map_err(|error| match error {
                PreparePutError::BucketNotFound => NfsStat4::Stale,
                PreparePutError::Unavailable(_) => NfsStat4::Delay,
            })?;
        Ok(prepared.into_config(Some(body)))
    }

    /// The zero-length write of a directory marker `d/`.
    pub(super) async fn marker_put(
        &self,
        binding: &NfsMountBinding,
        directory: &str,
    ) -> Result<PutObjectConfig, NfsStat4> {
        let marker = aruna_ops_data::vfs::path::marker_key(directory);
        self.put_config(binding, &marker, BackendStream::empty(), (0, false))
            .await
    }

    /// The zero-length parent marker write a close carries; the close sets its key and user
    /// from the instance it ends. `None` when the bucket row is gone.
    pub(super) async fn marker_template(
        &self,
        binding: &NfsMountBinding,
    ) -> Result<Option<PutObjectConfig>, NfsStat4> {
        match self
            .put_config(binding, "", BackendStream::empty(), (0, false))
            .await
        {
            Ok(put) => Ok(Some(put)),
            Err(NfsStat4::Stale) => Ok(None),
            Err(status) => Err(status),
        }
    }
}
