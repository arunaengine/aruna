//! Reads framed copies: checks the seek table, then decodes only the frames needed.
//! Also gives bao transfers random access to the original bytes of any copy.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::BlobHandler;
use super::io::reader_at;
use super::unlock::ArchivePin;
use crate::bao_tree::OpenDalReader;
use crate::codec::{self, FrameIndex, Guard};
use aruna_core::errors::BlobError;
use aruna_core::events::BlobEvent;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::storage::blob::{ArchiveKey, BackendLocation};
use aruna_core::structs::storage::format::{FrameLayout, StoredLayout};
use bytes::{Bytes, BytesMut};
use futures::{StreamExt, stream};
use iroh_io::AsyncSliceReader;
use lru::LruCache;
use opendal::Operator;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use tokio_util::task::AbortOnDropHandle;

/// Upper bound for the parsed seek tables kept in memory, about 1.3 TiB of framed data.
const INDEX_CACHE_BYTES: usize = 64 << 20;
/// Stored bytes one backend request fetches for consecutive frames, and their decoded bytes.
const FETCH_BYTES: u64 = 8 << 20;
/// Frames of one batch that decode on the blocking pool at the same time.
const DECODE_TASKS: usize = 4;
/// Memory a frame reader holds: the batch being decoded, its frames and the next fetch.
pub(super) const READ_MEMORY: u64 = 3 * FETCH_BYTES;

/// Parsed seek tables keyed by their hash. Stored objects never change, so entries stay valid.
#[derive(Debug)]
pub(super) struct IndexCache {
    entries: LruCache<[u8; 32], Arc<FrameIndex>>,
    bytes: usize,
}

impl IndexCache {
    pub(super) fn new() -> Self {
        Self {
            entries: LruCache::unbounded(),
            bytes: 0,
        }
    }

    fn get(&mut self, hash: &[u8; 32]) -> Option<Arc<FrameIndex>> {
        self.entries.get(hash).cloned()
    }

    fn insert(&mut self, hash: [u8; 32], index: Arc<FrameIndex>) {
        let memory = index.memory();
        if memory > INDEX_CACHE_BYTES {
            return;
        }
        if let Some((_, old)) = self.entries.push(hash, index) {
            self.bytes -= old.memory();
        }
        self.bytes += memory;
        while self.bytes > INDEX_CACHE_BYTES {
            let Some((_, old)) = self.entries.pop_lru() else {
                break;
            };
            self.bytes -= old.memory();
        }
    }
}

/// A running fetch of stored frame bytes; dropping it cancels the fetch.
type Fetch = AbortOnDropHandle<Result<Bytes, BlobError>>;

/// Random access to the original bytes of a framed copy. Fetches the stored bytes of
/// consecutive frames in one request, decodes a few in parallel, and fetches the next batch
/// of a longer read while the current one is decoded.
pub(super) struct FrameReader {
    operator: Operator,
    path: String,
    index: Arc<FrameIndex>,
    size: u64,
    /// The first frame of the decoded batch, and its frames.
    decoded: Option<(u64, Vec<Bytes>)>,
    ahead: Option<(Range<u64>, Fetch)>,
    idle: Duration,
    /// Reservation each decode task keeps until it ends, also after a cancelled read.
    guard: Option<Guard>,
    /// Keeps cleanup from deleting the framed object while range reads are still open.
    _pin: Option<ArchivePin>,
}

/// Walks the frames of one range.
struct FrameCursor {
    reader: FrameReader,
    position: u64,
    end: u64,
}

/// Reads one byte range on its own task, so the stream that awaits it stays `Sync`.
pub(super) async fn read_range(
    operator: &Operator,
    path: &str,
    range: Range<u64>,
    idle: Duration,
) -> Result<Bytes, BlobError> {
    if range.is_empty() {
        return Ok(Bytes::new());
    }
    let (operator, path) = (operator.clone(), path.to_string());
    let task = tokio::spawn(async move { operator.read_with(&path).range(range).await });
    let buffer = match timeout(idle, AbortOnDropHandle::new(task)).await {
        Ok(joined) => joined
            .map_err(|error| BlobError::ReadError(error.to_string()))?
            .map_err(|error| BlobError::ReadError(error.to_string()))?,
        Err(_) => return Err(BlobError::ReadError("frame read idle timeout".to_string())),
    };
    Ok(buffer.to_bytes())
}

impl FrameReader {
    /// Starts fetching the stored bytes of `frames` on its own task.
    fn fetch(&self, frames: Range<u64>) -> (Range<u64>, Fetch) {
        let range = self.index.frames_range(&frames);
        let (operator, path, idle) = (self.operator.clone(), self.path.clone(), self.idle);
        let task = AbortOnDropHandle::new(tokio::spawn(async move {
            let expected = range.end - range.start;
            let bytes = read_range(&operator, &path, range, idle).await?;
            match bytes.len() as u64 == expected {
                true => Ok(bytes),
                false => Err(BlobError::ReadError("short frame read".to_string())),
            }
        }));
        (frames, task)
    }

    /// The original bytes of one frame; `last` is the last frame the caller still needs.
    async fn frame(&mut self, frame: u64, last: u64) -> Result<Bytes, BlobError> {
        if let Some((first, frames)) = &self.decoded
            && let Some(bytes) = frame
                .checked_sub(*first)
                .and_then(|at| frames.get(at as usize))
        {
            return Ok(bytes.clone());
        }
        self.decoded = None;
        let (frames, task) = match self.ahead.take() {
            Some((frames, task)) if frames.start == frame => (frames, task),
            _ => self.fetch(self.index.fetch_frames(frame, last, FETCH_BYTES)),
        };
        let stored = task
            .await
            .map_err(|error| BlobError::ReadError(error.to_string()))??;
        if frames.end <= last {
            let next = self.index.fetch_frames(frames.end, last, FETCH_BYTES);
            self.ahead = Some(self.fetch(next));
        }
        let decoded = self.decode(&frames, stored).await?;
        let bytes = decoded[0].clone();
        self.decoded = Some((frames.start, decoded));
        Ok(bytes)
    }

    /// Checks and decodes each frame of one fetched batch on the blocking pool,
    /// at most `DECODE_TASKS` at a time.
    async fn decode(&self, frames: &Range<u64>, stored: Bytes) -> Result<Vec<Bytes>, BlobError> {
        let (index, guard) = (self.index.clone(), self.guard.clone());
        let base = index.frames_range(frames).start;
        let tasks = frames.clone().map(move |frame| {
            let range = index.frame_range(frame);
            let bytes = stored.slice((range.start - base) as usize..(range.end - base) as usize);
            let (length, digest) = (index.original_len(frame), *index.digest(frame));
            let guard = guard.clone();
            tokio::task::spawn_blocking(move || {
                let decoded = codec::decode_frame(length, &digest, bytes);
                drop(guard);
                decoded
            })
        });
        let mut tasks = stream::iter(tasks).buffered(DECODE_TASKS);
        let mut decoded = Vec::new();
        while let Some(task) = tasks.next().await {
            decoded.push(task.map_err(|error| BlobError::ReadError(error.to_string()))??);
        }
        Ok(decoded)
    }

    /// Original bytes from `start`, up to `end` and the end of that frame.
    async fn piece(&mut self, start: u64, end: u64) -> Result<Bytes, BlobError> {
        let frame = self.index.frame_at(start);
        let decoded = self.frame(frame, self.index.frame_at(end - 1)).await?;
        let frame_start = self.index.original_range(frame).start;
        let to = (end - frame_start).min(decoded.len() as u64);
        Ok(decoded.slice((start - frame_start) as usize..to as usize))
    }
}

impl AsyncSliceReader for FrameReader {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        let len = len.min(self.size.saturating_sub(offset) as usize);
        self.read_exact_at(offset, len).await
    }

    async fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        let end = offset
            .checked_add(len as u64)
            .filter(|end| *end <= self.size)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let mut out = BytesMut::with_capacity(len);
        let mut position = offset;
        while position < end {
            let piece = self.piece(position, end).await.map_err(io::Error::other)?;
            position += piece.len() as u64;
            out.extend_from_slice(&piece);
        }
        Ok(out.freeze())
    }

    async fn size(&mut self) -> io::Result<u64> {
        Ok(self.size)
    }
}

/// Source of a bao transfer: the stored bytes of a raw copy, decoded frames, or the plaintext
/// of a sealed copy under a read lease.
pub(super) enum SliceReader {
    Raw(Box<OpenDalReader>),
    Framed(FrameReader),
    Sealed(super::pithos::SealedReader),
    /// A folder object, whose key ends in `/`, holds no bytes.
    Empty,
}

impl AsyncSliceReader for SliceReader {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        match self {
            Self::Raw(reader) => reader.read_at(offset, len).await,
            Self::Framed(reader) => reader.read_at(offset, len).await,
            Self::Sealed(reader) => reader.read_at(offset, len).await,
            Self::Empty => Ok(Bytes::new()),
        }
    }

    async fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        match self {
            Self::Raw(reader) => reader.read_exact_at(offset, len).await,
            Self::Framed(reader) => reader.read_exact_at(offset, len).await,
            Self::Sealed(reader) => reader.read_exact_at(offset, len).await,
            Self::Empty if len == 0 => Ok(Bytes::new()),
            Self::Empty => Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
        }
    }

    async fn size(&mut self) -> io::Result<u64> {
        match self {
            Self::Raw(reader) => reader.size().await,
            Self::Framed(reader) => reader.size().await,
            Self::Sealed(reader) => reader.size().await,
            Self::Empty => Ok(0),
        }
    }
}

impl FrameCursor {
    async fn next(&mut self) -> Result<Option<Bytes>, BlobError> {
        if self.position >= self.end {
            return Ok(None);
        }
        let piece = self.reader.piece(self.position, self.end).await?;
        self.position += piece.len() as u64;
        Ok(Some(piece))
    }
}

impl BlobHandler {
    /// Streams the original bytes in `range` of a framed copy. Every frame is checked
    /// against its digest in the authenticated seek table before any of its bytes are returned,
    /// so a full read needs no separate check of the whole object's BLAKE3.
    pub(super) async fn read_frames(
        &self,
        location: &BackendLocation,
        layout: &FrameLayout,
        range: Range<u64>,
    ) -> BlobEvent {
        match self.open_frames(location, layout, range).await {
            Ok(cursor) => {
                let stream_size = cursor.end - cursor.position;
                BlobEvent::ReadFinished {
                    blob: BackendStream::new(stream::try_unfold(cursor, |mut cursor| async move {
                        Ok::<_, BlobError>(cursor.next().await?.map(|bytes| (bytes, cursor)))
                    })),
                    stream_size,
                }
            }
            Err(error) => BlobEvent::Error(error),
        }
    }

    /// The original bytes in `range` of a framed copy as a stream. Its decode tasks hold `guard`.
    pub(super) async fn frames_stream(
        &self,
        location: &BackendLocation,
        layout: &FrameLayout,
        range: Range<u64>,
        guard: Option<Guard>,
    ) -> Result<BackendStream<Result<Bytes, StreamError>>, BlobError> {
        let mut cursor = self.open_frames(location, layout, range).await?;
        cursor.reader.guard = guard;
        Ok(BackendStream::new(stream::try_unfold(
            cursor,
            |mut cursor| async move {
                Ok::<_, BlobError>(cursor.next().await?.map(|bytes| (bytes, cursor)))
            },
        )))
    }

    async fn open_frames(
        &self,
        location: &BackendLocation,
        layout: &FrameLayout,
        range: Range<u64>,
    ) -> Result<FrameCursor, BlobError> {
        let size = location.blob_size;
        if range.start > range.end || range.end > size {
            return Err(BlobError::ReadError(
                "range is outside the blob".to_string(),
            ));
        }
        Ok(FrameCursor {
            reader: self.frame_reader(location, layout).await?,
            position: range.start,
            end: range.end,
        })
    }

    /// Opens a framed copy with its seek table.
    pub(super) async fn frame_reader(
        &self,
        location: &BackendLocation,
        layout: &FrameLayout,
    ) -> Result<FrameReader, BlobError> {
        let pin = self
            .unlocks
            .lock()
            .map_err(|_| BlobError::ReadError("unlock registry poisoned".to_string()))?
            .pin(ArchiveKey::of(location))?;
        let size = location.blob_size;
        let operator = self.operator_from_location(location)?;
        let path = self.object_path(location)?;
        let idle = self.transfer_idle_timeout();
        let index = self
            .frame_index(&operator, &path, size, layout, idle)
            .await?;
        Ok(FrameReader {
            operator,
            path,
            index,
            size,
            decoded: None,
            ahead: None,
            idle,
            guard: None,
            _pin: Some(pin),
        })
    }

    /// The seek table from the cache, or read whole and checked against the record.
    async fn frame_index(
        &self,
        operator: &Operator,
        path: &str,
        size: u64,
        layout: &FrameLayout,
        idle: Duration,
    ) -> Result<Arc<FrameIndex>, BlobError> {
        let cached =
            (self.frame_indexes.lock().ok()).and_then(|mut cache| cache.get(&layout.index_hash));
        if let Some(index) = cached.filter(|index| index.size() == size) {
            return Ok(index);
        }
        let table = codec::table_range(size, layout)?;
        let table = read_range(operator, path, table, idle).await?;
        let index = Arc::new(FrameIndex::parse(size, layout, &table)?);
        if let Ok(mut cache) = self.frame_indexes.lock() {
            cache.insert(layout.index_hash, index.clone());
        }
        Ok(index)
    }

    /// Reader over the original bytes of any copy, for bao transfers.
    pub(super) async fn slice_reader(
        &self,
        location: &BackendLocation,
    ) -> Result<SliceReader, BlobError> {
        if let StoredLayout::Pithos(_) = &location.format.layout {
            return Err(super::pithos::needs_bucket_key());
        }
        if let StoredLayout::Frames(layout) = &location.format.layout {
            let reader = self.frame_reader(location, layout).await?;
            return Ok(SliceReader::Framed(reader));
        }
        if super::plain::is_folder(location) {
            return Ok(SliceReader::Empty);
        }
        let operator = self.operator_from_location(location)?;
        let path = self.object_path(location)?;
        let version = self.read_version(location).await?;
        let failed = |error: opendal::Error| BlobError::OperatorCreationFailed(error.to_string());
        let reader = reader_at(&operator, &path, version.as_deref())
            .await
            .map_err(failed)?;
        Ok(SliceReader::Raw(Box::new(OpenDalReader {
            stream: reader.into_futures_async_read(..).await.map_err(failed)?,
            blob_size: location.blob_size,
            idle_timeout: self.transfer_idle_timeout(),
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::FrameReader;
    use crate::codec::{FRAME_SIZE, FrameEncoder, FrameIndex, Guard};
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn cancel_keeps_guard() {
        // One blocking thread, held busy, so the decode tasks wait in the queue.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let data = vec![7u8; 2 * FRAME_SIZE as usize];
            let mut encoder = FrameEncoder::new(3);
            let mut stored = encoder.push(&data).await.unwrap().concat();
            let (tail, layout) = encoder.finish().await.unwrap();
            let table = tail.concat();
            stored.extend_from_slice(&table);
            let size = data.len() as u64;
            let index = Arc::new(FrameIndex::parse(size, &layout, &table).unwrap());
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let busy = tokio::task::spawn_blocking(move || wait.recv());
            let guard: Guard = Arc::new(());
            let operator = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
            let reader = FrameReader {
                operator,
                path: "framed".to_string(),
                index,
                size,
                decoded: None,
                ahead: None,
                idle: Duration::from_secs(60),
                guard: Some(guard.clone()),
                _pin: None,
            };
            let mut decode = Box::pin(reader.decode(&(0..2), bytes::Bytes::from(stored)));
            assert!(futures::poll!(&mut decode).is_pending());
            drop(decode);
            drop(reader);
            // Both cancelled decode tasks still keep the guard while they wait in the queue.
            assert_eq!(Arc::strong_count(&guard), 3);
            release.send(()).unwrap();
            busy.await.unwrap().unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert_eq!(Arc::strong_count(&guard), 1);
        });
    }

    #[tokio::test]
    async fn read_pins_frames() {
        // An open read of a compressed copy blocks backend deletion until the stream ends.
        use super::BlobHandler;
        use aruna_core::effects::BlobEffect;
        use aruna_core::egress::EgressPolicy;
        use aruna_core::errors::BlobError;
        use aruna_core::events::BlobEvent;
        use aruna_core::stream::BackendStream;
        use aruna_core::structs::storage::blob::{
            Backend, BackendConfig, BackendRef, ResolvedBackend,
        };
        use aruna_core::structs::storage::format::Compression;
        use aruna_p2p::NetHandle;
        use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
        use aruna_storage::storage::memory::MemoryStorage;
        use futures::StreamExt;
        use std::collections::HashMap;

        let dir = tempfile::tempdir().unwrap();
        let storage = MemoryStorage::open();
        let net = NetHandle::new(
            NetConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                discovery_method: DiscoveryMethod::None,
                relay_method: RelayMethod::None,
                ..NetConfig::default()
            },
            storage.clone(),
        )
        .await
        .unwrap();
        let handle = BlobHandler::with_egress(
            BackendConfig {
                backend_type: Backend::FileSystem,
                bucket_prefix: Some("aruna_".to_string()),
                max_bucket_size: Some(100_000),
                multipart_bucket: Some("multipart".to_string()),
                root: dir.path().to_str().unwrap().to_string(),
                service_config: HashMap::new(),
                timeouts: Default::default(),
            },
            storage,
            net,
            EgressPolicy::loopback(),
        )
        .await
        .unwrap();

        let data = vec![5u8; 2 * FRAME_SIZE as usize];
        let body = BackendStream::new(futures::stream::iter([Ok::<_, std::io::Error>(
            bytes::Bytes::from(data.clone()),
        )]));
        let written = handle
            .send_blob_effect(BlobEffect::Write {
                bucket: "b".to_string(),
                key: "k".to_string(),
                resolved: ResolvedBackend::new(BackendRef::node_default(), None)
                    .with_compression(Compression::Zstd { level: 3 }),
                created_by: Default::default(),
                blob: body,
                size: Some(data.len() as u64),
            })
            .await
            .into_blob()
            .unwrap();
        let BlobEvent::WriteFinished { location } = written else {
            panic!("expected WriteFinished, got {written:?}");
        };

        let read = handle
            .send_blob_effect(BlobEffect::Read {
                location: location.clone(),
            })
            .await
            .into_blob()
            .unwrap();
        let BlobEvent::ReadFinished { mut blob, .. } = read else {
            panic!("expected ReadFinished, got {read:?}");
        };

        let blocked = handle
            .send_blob_effect(BlobEffect::Delete {
                location: location.clone(),
            })
            .await
            .into_blob()
            .unwrap();
        assert!(matches!(
            blocked,
            BlobEvent::Error(BlobError::DeleteError(_))
        ));

        let mut received = Vec::new();
        while let Some(chunk) = blob.next().await {
            received.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(received, data);
        drop(blob);

        let deleted = handle
            .send_blob_effect(BlobEffect::Delete { location })
            .await
            .into_blob()
            .unwrap();
        assert!(matches!(deleted, BlobEvent::DeleteFinished));
    }
}
