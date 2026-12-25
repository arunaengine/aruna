//! Tests stored bao outboards: reuse, repair, encryption, replicas and reader coalescing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{StreamCapture, keyspace_count, setup_blob_handle, stream_from_bytes, test_user_id};
use crate::blob::replication::{compute_lock, evict_outboard};
use crate::blob::{BAO_BLOCK_SIZE, BlobHandler};
use aruna_core::alpn::Alpn;
use aruna_core::compute::{SecretBytes, SharedSecret};
use aruna_core::effects::{BlobEffect, StorageEffect};
use aruna_core::events::{BlobEvent, Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{BLOB_OUTBOARD_KEYSPACE, BLOB_QUARANTINE_KEYSPACE};
use aruna_core::structs::checksum::HASH_BLAKE3;
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendLocation, BackendRef, ResolvedBackend,
};
use aruna_core::structs::storage::encryption::{BlockCipher, BlockKeys, BucketKeyRef, SealPlan};
use aruna_core::structs::storage::format::{StoredFormat, StoredLayout};
use aruna_core::structs::storage::outboard::{
    OUTBOARD_CHUNK_LOG, decode_outboard, outboard_prefix,
};
use aruna_core::types::{Key, Value};
use aruna_p2p::streams::BiStream;
use aruna_storage::storage::handle::StorageHandle;
use bao_tree::io::fsm::CreateOutboard;
use bao_tree::io::outboard::PreOrderOutboard;
use bytes::{Bytes, BytesMut};
use futures::TryStreamExt;
use iroh_io::AsyncSliceReader;
use pithos_lib::crypto::PrivateKey;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::timeout;
use ulid::Ulid;

const MIB: usize = 1 << 20;
const MIN_SIZE: u64 = 2 * MIB as u64;
const PAGE_BYTES: usize = 64;

/// Seeded payload unique to each test so shared process caches never collide.
fn payload(seed: u64, len: usize) -> Vec<u8> {
    let mut data = vec![0; len];
    let mut hasher = blake3::Hasher::new();
    hasher.update(&seed.to_be_bytes());
    hasher.finalize_xof().fill(&mut data);
    data
}

/// Counts bytes read from an in-memory object and optionally pauses on its first read.
struct CountingReader {
    data: Bytes,
    bytes: Arc<AtomicU64>,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl AsyncSliceReader for CountingReader {
    async fn read_at(&mut self, offset: u64, len: usize) -> std::io::Result<Bytes> {
        if let Some((entered, release)) = self.gate.take() {
            entered.notify_one();
            release.notified().await;
        }
        let slice = self.data.read_at(offset, len).await?;
        self.bytes.fetch_add(slice.len() as u64, Ordering::SeqCst);
        Ok(slice)
    }

    async fn size(&mut self) -> std::io::Result<u64> {
        self.data.size().await
    }
}

fn plain_location(blake3: [u8; 32], size: u64) -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "aruna-test-0".to_string(),
        backend_path: format!("bucket/{}", Ulid::generate()),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: test_user_id(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: size,
        hashes: HashMap::from([(HASH_BLAKE3.to_string(), blake3.to_vec())]),
    }
}

fn capture_streams(handler: &BlobHandler) -> UnboundedReceiver<(Alpn, BiStream, NodeId)> {
    let (stream_tx, stream_rx) = tokio::sync::mpsc::unbounded_channel();
    handler
        .net
        .set_inbound_handler(Arc::new(StreamCapture(stream_tx)));
    stream_rx
}

async fn open_pair(
    handler: &BlobHandler,
    stream_rx: &mut UnboundedReceiver<(Alpn, BiStream, NodeId)>,
) -> (Ulid, Ulid) {
    let local = handler.net.node_id();
    let BlobEvent::ConnectionEstablished { stream_id } = handler.open_connection(local).await
    else {
        panic!("open_connection failed")
    };
    let (alpn, inbound, peer) = timeout(Duration::from_secs(60), stream_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(alpn, Alpn::Bao);
    let inbound_id = handler.add_connection(None, peer, inbound).await.unwrap();
    (stream_id, inbound_id)
}

async fn read_served(
    handler: &BlobHandler,
    stream_id: Ulid,
    size: u64,
    blake3: [u8; 32],
    range: Option<Range<u64>>,
) -> Vec<u8> {
    let BlobEvent::ReadFinished { blob, .. } =
        handler.receive_read(stream_id, size, blake3, range).await
    else {
        panic!("receive_read failed")
    };
    let chunks: Vec<Bytes> = blob.try_collect().await.unwrap();
    chunks.concat()
}

async fn outboard_rows(storage: &StorageHandle, blake3: [u8; 32], size: u64) -> Vec<(Key, Value)> {
    let prefix = outboard_prefix(blake3, size, OUTBOARD_CHUNK_LOG);
    let Event::Storage(StorageEvent::IterResult { values, .. }) = storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: BLOB_OUTBOARD_KEYSPACE,
            prefix: Some(prefix.into()),
            start: None,
            limit: 64,
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected iter event")
    };
    values
}

async fn serve_range(
    handler: &BlobHandler,
    stream_rx: &mut UnboundedReceiver<(Alpn, BiStream, NodeId)>,
    location: BackendLocation,
    data: Bytes,
    range: Range<u64>,
    opts: (bool, u64, usize),
) -> (Vec<u8>, u64) {
    let (client, server) = open_pair(handler, stream_rx).await;
    let bytes = Arc::new(AtomicU64::new(0));
    let reader = CountingReader {
        data,
        bytes: bytes.clone(),
        gate: None,
    };
    let blake3: [u8; 32] = location.get_blake3().unwrap().try_into().unwrap();
    let size = location.blob_size;
    let target = (location, blake3, Some(range.clone()));
    let (served, received) = tokio::join!(
        handler.serve_with(server, target, reader, opts),
        read_served(handler, client, size, blake3, Some(range)),
    );
    assert!(matches!(served, BlobEvent::ReadServed { .. }), "{served:?}");
    (received, bytes.load(Ordering::SeqCst))
}

fn seal_plan(seed: u8) -> SealPlan {
    let key = PrivateKey::from_raw(zeroize::Zeroizing::new([seed; 32]));
    SealPlan {
        key: BucketKeyRef::new(Ulid::from_bytes([seed; 16]), 1),
        public_key: *key.public_key().as_bytes(),
        cipher: BlockCipher::ChaCha20Poly1305,
        block_keys: BlockKeys::ContentDerived,
        storage_generation: 1,
    }
}

fn unlock_key(handler: &BlobHandler, seal: SealPlan, seed: u8) {
    let prepare = BlobEffect::PrepareKey {
        key: seal.key,
        public_key: seal.public_key,
        private_key: SharedSecret::new(SecretBytes::new(vec![seed; 32])),
        duration: None,
        max: None,
    };
    let BlobEvent::KeyPrepared { ticket } = handler.unlock_effect(prepare) else {
        panic!("prepare key failed")
    };
    handler.unlock_effect(BlobEffect::ActivateKey { ticket });
}

#[tokio::test]
async fn reuses_stored_outboard() {
    let context = setup_blob_handle(16).await;
    let handler = context.blob_handle.handler.clone();
    let mut stream_rx = capture_streams(&handler);
    let data = Bytes::from(payload(11, 3 * MIB));
    let size = data.len() as u64;
    let blake3 = *blake3::hash(&data).as_bytes();
    let location = plain_location(blake3, size);
    let opts = (true, MIN_SIZE, PAGE_BYTES);

    let (first, first_bytes) = serve_range(
        &handler,
        &mut stream_rx,
        location.clone(),
        data.clone(),
        0..100,
        opts,
    )
    .await;
    assert_eq!(first, &data[0..100]);
    assert_eq!(first_bytes, 4 * MIB as u64);
    assert_eq!(
        outboard_rows(&context.storage_handle, blake3, size)
            .await
            .len(),
        2
    );

    // After clearing RAM, the second ranged read loads the stored outboard and skips rehashing.
    evict_outboard(blake3, size);
    let range = (2 * MIB as u64 + 10)..(2 * MIB as u64 + 500);
    let (second, second_bytes) = serve_range(
        &handler,
        &mut stream_rx,
        location,
        data.clone(),
        range.clone(),
        opts,
    )
    .await;
    assert_eq!(second, &data[range.start as usize..range.end as usize]);
    assert!(second_bytes <= MIB as u64, "read {second_bytes} bytes");

    // Files below the minimum size and linked external copies never persist outboard rows.
    let small = Bytes::from(payload(12, MIB + 4096));
    let small_hash = *blake3::hash(&small).as_bytes();
    let small_loc = plain_location(small_hash, small.len() as u64);
    serve_range(
        &handler,
        &mut stream_rx,
        small_loc,
        small.clone(),
        0..64,
        opts,
    )
    .await;
    assert!(
        outboard_rows(&context.storage_handle, small_hash, small.len() as u64)
            .await
            .is_empty()
    );

    let linked = Bytes::from(payload(13, 3 * MIB));
    let linked_hash = *blake3::hash(&linked).as_bytes();
    let mut linked_loc = plain_location(linked_hash, linked.len() as u64);
    linked_loc.backend = BackendRef::Group(Ulid::generate());
    linked_loc.storage_bucket = String::new();
    serve_range(
        &handler,
        &mut stream_rx,
        linked_loc,
        linked.clone(),
        0..64,
        opts,
    )
    .await;
    assert!(
        outboard_rows(&context.storage_handle, linked_hash, linked.len() as u64)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn repairs_bad_outboard() {
    let context = setup_blob_handle(16).await;
    let handler = context.blob_handle.handler.clone();
    let mut stream_rx = capture_streams(&handler);
    let data = Bytes::from(payload(22, 3 * MIB));
    let size = data.len() as u64;
    let blake3 = *blake3::hash(&data).as_bytes();
    let location = plain_location(blake3, size);
    let opts = (true, MIN_SIZE, PAGE_BYTES);

    serve_range(
        &handler,
        &mut stream_rx,
        location.clone(),
        data.clone(),
        0..100,
        opts,
    )
    .await;
    let valid = outboard_rows(&context.storage_handle, blake3, size).await;
    assert_eq!(valid.len(), 2);

    // A flipped byte in page 1 triggers recompute and rewrite without quarantining the blob.
    evict_outboard(blake3, size);
    let mut bad = valid[1].1.to_vec();
    bad[0] ^= 1;
    let corrupt = StorageEffect::Write {
        key_space: BLOB_OUTBOARD_KEYSPACE,
        key: valid[1].0.clone(),
        value: bad.into(),
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(corrupt).await;
    let range = (MIB as u64)..(MIB as u64 + 200);
    let (got, read_bytes) = serve_range(
        &handler,
        &mut stream_rx,
        location.clone(),
        data.clone(),
        range.clone(),
        opts,
    )
    .await;
    assert_eq!(got, &data[range.start as usize..range.end as usize]);
    assert_eq!(read_bytes, 4 * MIB as u64);
    assert_eq!(
        keyspace_count(&context.storage_handle, BLOB_QUARANTINE_KEYSPACE).await,
        0
    );
    assert_eq!(
        outboard_rows(&context.storage_handle, blake3, size).await,
        valid
    );

    // Deleting page 1 or page 0 likewise repairs the record without quarantining.
    for index in [1usize, 0] {
        evict_outboard(blake3, size);
        let delete = StorageEffect::Delete {
            key_space: BLOB_OUTBOARD_KEYSPACE,
            key: valid[index].0.clone(),
            txn_id: None,
        };
        context.storage_handle.send_storage_effect(delete).await;
        let (got, read_bytes) = serve_range(
            &handler,
            &mut stream_rx,
            location.clone(),
            data.clone(),
            0..128,
            opts,
        )
        .await;
        assert_eq!(got, &data[0..128]);
        assert_eq!(read_bytes, 4 * MIB as u64);
        assert_eq!(
            keyspace_count(&context.storage_handle, BLOB_QUARANTINE_KEYSPACE).await,
            0
        );
        assert_eq!(
            outboard_rows(&context.storage_handle, blake3, size).await,
            valid
        );
    }
}
