//! Tests the seekable zstd format: round trips, frame ranges, tamper checks and size bounds.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

/// Seeded xorshift bytes, so random samples are the same on every run.
pub(crate) fn random(len: usize, mut seed: u64) -> Vec<u8> {
    (0..len)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect()
}

fn text(len: usize) -> Vec<u8> {
    b"aruna stores research data in frames. "
        .iter()
        .copied()
        .cycle()
        .take(len)
        .collect()
}

fn encode(data: &[u8], level: u8) -> (Vec<u8>, FrameLayout) {
    let mut writer = FrameWriter::new(level);
    let mut out = Vec::new();
    for chunk in data.chunks(FRAME_SIZE as usize) {
        let stored = encode_frame(Bytes::copy_from_slice(chunk), level).unwrap();
        writer.push(chunk.len(), &stored).unwrap();
        out.extend_from_slice(&stored);
    }
    let (table, layout) = writer.finish().unwrap();
    out.extend(table);
    (out, layout)
}

fn index_of(stored: &[u8], layout: &FrameLayout, size: u64) -> FrameIndex {
    let table = table_range(size, layout).unwrap();
    FrameIndex::parse(size, layout, &stored[table.start as usize..]).unwrap()
}

fn decode(
    stored: &[u8],
    layout: &FrameLayout,
    size: u64,
    range: Range<u64>,
) -> Result<Vec<u8>, BlobError> {
    let table = table_range(size, layout)?;
    let index = FrameIndex::parse(size, layout, &stored[table.start as usize..])?;
    let mut out = Vec::new();
    let mut position = range.start;
    while position < range.end {
        let frame = index.frame_at(position);
        let bytes = index.frame_range(frame);
        let bytes = &stored[bytes.start as usize..bytes.end as usize];
        let length = index.original_len(frame);
        let digest = index.digest(frame);
        let decoded = decode_frame(length, digest, Bytes::copy_from_slice(bytes))?;
        let frame_start = index.original_range(frame).start;
        let to = (range.end - frame_start).min(length);
        out.extend_from_slice(&decoded[(position - frame_start) as usize..to as usize]);
        position = frame_start + to;
    }
    Ok(out)
}

fn samples() -> Vec<Vec<u8>> {
    let mut mixed = text(3 * FRAME_SIZE as usize / 2);
    mixed.extend(random(2 * FRAME_SIZE as usize, 7));
    vec![
        text(5 * FRAME_SIZE as usize + 17),
        random(3 * FRAME_SIZE as usize + 5, 3),
        mixed,
        b"tiny".to_vec(),
        Vec::new(),
    ]
}

#[test]
fn round_trips_samples() {
    for data in samples() {
        let size = data.len() as u64;
        let (stored, layout) = encode(&data, 3);

        assert_eq!(layout.stored_size, stored.len() as u64);
        assert_eq!(decode(&stored, &layout, size, 0..size).unwrap(), data);
    }
    let compressible = text(4 * FRAME_SIZE as usize);
    let (stored, _) = encode(&compressible, 3);
    assert!(stored.len() < compressible.len() / 10);
    // Data that does not compress grows only by frame headers and the table.
    let random = random(3 * FRAME_SIZE as usize, 11);
    let (stored, _) = encode(&random, 3);
    assert!(stored.len() < random.len() + 1024);
}

#[test]
fn plain_zstd_decodes() {
    // The seek table is a skippable frame, so any zstd decoder returns the original.
    for data in samples() {
        let (stored, _) = encode(&data, 3);
        assert_eq!(zstd::stream::decode_all(&stored[..]).unwrap(), data);
    }
}

#[test]
fn ranges_cross_frames() {
    let data = samples().remove(2);
    let size = data.len() as u64;
    let (stored, layout) = encode(&data, 9);
    let ranges = [
        FRAME_SIZE - 10..FRAME_SIZE + 10,
        0..1,
        size - 1..size,
        FRAME_SIZE + 3..3 * FRAME_SIZE + 1,
        5..5,
    ];
    for range in ranges {
        let expected = &data[range.start as usize..range.end as usize];
        assert_eq!(decode(&stored, &layout, size, range).unwrap(), expected);
    }
}

#[test]
fn tampered_bytes_fail() {
    let data = samples().remove(0);
    let size = data.len() as u64;
    let (stored, layout) = encode(&data, 3);
    let integrity = |result: Result<Vec<u8>, BlobError>| {
        matches!(result, Err(BlobError::IntegrityCheckFailed(_)))
    };
    let table = table_range(size, &layout).unwrap();
    let frame = index_of(&stored, &layout, size).frame_range(1);
    for at in [
        frame.start + 10,
        frame.end - 1,
        table.start,
        table.start + HEADER_LEN,
        table.end - 1,
    ] {
        let mut tampered = stored.clone();
        tampered[at as usize] ^= 1;
        assert!(integrity(decode(&tampered, &layout, size, 0..size)));
    }
    let mut record = layout.clone();
    record.stored_size += 1;
    assert!(integrity(decode(&stored, &record, size, 0..size)));
    let mut record = layout.clone();
    record.index_hash[0] ^= 1;
    assert!(integrity(decode(&stored, &record, size, 0..size)));
}

#[test]
fn bombs_stay_bounded() {
    // A frame that claims more output than the frame may hold is refused unread.
    let large = zstd::bulk::compress(&vec![0u8; 64 * FRAME_SIZE as usize], 3).unwrap();
    let digest = *blake3::hash(&large).as_bytes();
    let result = decode_frame(FRAME_SIZE, &digest, Bytes::from(large));
    assert!(matches!(result, Err(BlobError::IntegrityCheckFailed(_))));
    // A frame without a declared size is refused too; zstd declares it unless told not to.
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3).unwrap();
    encoder.include_contentsize(false).unwrap();
    std::io::Write::write_all(&mut encoder, &vec![0u8; 1024]).unwrap();
    let open = encoder.finish().unwrap();
    let digest = *blake3::hash(&open).as_bytes();
    let result = decode_frame(1024, &digest, Bytes::from(open));
    assert!(matches!(result, Err(BlobError::IntegrityCheckFailed(_))));
    // A record claiming more frames than the format allows is refused before any read.
    let layout = FrameLayout {
        level: 3,
        frames: u32::MAX,
        stored_size: u64::MAX,
        index_hash: [0; 32],
    };
    assert!(table_range(u64::MAX, &layout).is_err());
}

#[test]
fn swapped_frames_fail() {
    // Valid frames of equal size in another order or from another object
    // still fail, because the table names each frame's own digest.
    let mut data = vec![b'a'; 2 * FRAME_SIZE as usize];
    data[FRAME_SIZE as usize..].fill(b'b');
    let size = data.len() as u64;
    let (stored, layout) = encode(&data, 3);
    let index = index_of(&stored, &layout, size);
    let (first, second) = (index.frame_range(0), index.frame_range(1));
    let bytes = |range: &Range<u64>| stored[range.start as usize..range.end as usize].to_vec();
    assert_eq!(first.end - first.start, second.end - second.start);
    let mut swapped = bytes(&second);
    swapped.extend(bytes(&first));
    swapped.extend_from_slice(&stored[second.end as usize..]);
    let mut replaced = bytes(&second);
    replaced.extend_from_slice(&stored[first.end as usize..]);

    for tampered in [swapped, replaced] {
        let result = decode(&tampered, &layout, size, 0..10);
        assert!(matches!(result, Err(BlobError::IntegrityCheckFailed(_))));
    }
}

#[test]
fn short_frames_inside() {
    // Two parts framed on their own: each ends with a short frame.
    let data = random(3 * FRAME_SIZE as usize, 4);
    let cuts = [FRAME_SIZE as usize, 300_000, FRAME_SIZE as usize, 5];
    let mut writer = FrameWriter::new(3);
    let mut stored = Vec::new();
    let mut at = 0;
    for cut in cuts {
        let frame = encode_frame(Bytes::copy_from_slice(&data[at..at + cut]), 3).unwrap();
        writer.push(cut, &frame).unwrap();
        stored.extend_from_slice(&frame);
        at += cut;
    }
    let (table, layout) = writer.finish().unwrap();
    stored.extend(table);
    let size = at as u64;
    let ranges = [
        0..size,
        FRAME_SIZE - 3..FRAME_SIZE + 300_003,
        size - 6..size,
    ];

    for range in ranges {
        let expected = &data[range.start as usize..range.end as usize];
        assert_eq!(decode(&stored, &layout, size, range).unwrap(), expected);
    }
    // A count that does not fit the size is refused before any read.
    let mut wrong = layout.clone();
    wrong.frames = 1;
    assert!(table_range(size, &wrong).is_err());
    // Frames are never empty and never longer than 1 MiB.
    assert!(FrameWriter::new(3).push(0, b"x").is_err());
    assert!(
        FrameWriter::new(3)
            .push(FRAME_SIZE as usize + 1, b"x")
            .is_err()
    );
}

#[test]
fn padded_parts_read() {
    // The first of two parts compresses well, so padding lifts it to the part minimum.
    let data = text(3 * FRAME_SIZE as usize + 100);
    let cut = 2 * FRAME_SIZE as usize;
    let mut writer = FrameWriter::new(3);
    let mut stored = Vec::new();
    for (index, part) in [&data[..cut], &data[cut..]].into_iter().enumerate() {
        for chunk in part.chunks(FRAME_SIZE as usize) {
            let frame = encode_frame(Bytes::copy_from_slice(chunk), 3).unwrap();
            writer.push(chunk.len(), &frame).unwrap();
            stored.extend_from_slice(&frame);
        }
        if index == 0 {
            let len = padding_len(stored.len() as u64);
            writer.pad(len).unwrap();
            stored.extend_from_slice(&padding(len));
            assert_eq!(stored.len() as u64, PART_MIN);
        }
    }
    let (table, layout) = writer.finish().unwrap();
    stored.extend(table);
    let size = data.len() as u64;

    for range in [
        0..size,
        2 * FRAME_SIZE - 5..2 * FRAME_SIZE + 5,
        size - 3..size,
    ] {
        let expected = &data[range.start as usize..range.end as usize];
        assert_eq!(decode(&stored, &layout, size, range).unwrap(), expected);
    }
    assert_eq!(zstd::stream::decode_all(&stored[..]).unwrap(), data);
    // Batches end before the padding entry and start after it, so its bytes are never read.
    let index = index_of(&stored, &layout, size);
    assert_eq!(index.frame_at(2 * FRAME_SIZE), 3);
    assert_eq!(index.fetch_frames(0, 4, u64::MAX), 0..2);
    assert_eq!(index.fetch_frames(2, 4, u64::MAX), 3..5);
    assert_eq!(padding_len(PART_MIN - 3), HEADER_LEN as u32);
    assert_eq!(padding_len(PART_MIN), 0);
}

use aruna_core::structs::storage::format::Compression;

#[test]
fn workspace_covers_levels() {
    // The compressor of each level fits its charge after framing 1 MiB.
    let data = random(FRAME_SIZE as usize, 3);
    for level in 1..=Compression::MAX_LEVEL {
        let mut cctx = zstd::zstd_safe::CCtx::create();
        let params = [
            CParameter::CompressionLevel(i32::from(level)),
            CParameter::ChecksumFlag(true),
        ];
        for param in params {
            cctx.set_parameter(param).unwrap();
        }
        let mut out = Vec::with_capacity(zstd::zstd_safe::compress_bound(data.len()));
        cctx.compress2(&mut out, &data).unwrap();
        assert!(
            cctx.sizeof() as u64 <= compressor_memory(level),
            "level {level}"
        );
    }
}

#[test]
fn cancel_keeps_guard() {
    // One blocking thread, held busy, so the compression task waits in the queue.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let busy = tokio::task::spawn_blocking(move || wait.recv());
        let guard: Guard = Arc::new(());
        let mut encoder = FrameEncoder::new(3).holding(guard.clone());
        let data = random(FRAME_SIZE as usize, 5);
        let mut push = Box::pin(encoder.push(&data));
        assert!(futures::poll!(&mut push).is_pending());
        drop(push);
        drop(encoder);
        // The cancelled push still keeps the guard in its queued task.
        assert_eq!(Arc::strong_count(&guard), 2);
        release.send(()).unwrap();
        busy.await.unwrap().unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert_eq!(Arc::strong_count(&guard), 1);
    });
}

#[test]
fn largest_upload_fits() {
    // 1,024 parts of 5 GiB in full frames, with padding after every part but the last.
    let size = 5 << 40;
    assert!(plausible_frames(size, MAX_FRAMES + 1_023));
    assert!(plausible_frames(size, MAX_ENTRIES));
    assert!(!plausible_frames(size, MAX_ENTRIES + 1));
    assert!(entry_room(MAX_FRAMES + 1_022).is_ok());
    assert!(entry_room(MAX_ENTRIES - 1).is_ok());
    assert!(entry_room(MAX_ENTRIES).is_err());
}

#[test]
fn fetches_join_frames() {
    let data = random(5 * FRAME_SIZE as usize, 9);
    let (stored, layout) = encode(&data, 3);
    let index = index_of(&stored, &layout, data.len() as u64);
    let frame = |frame| index.frame_range(frame);

    assert_eq!(index.fetch_frames(1, 4, 0), 1..2);
    assert_eq!(index.fetch_frames(1, 2, u64::MAX), 1..3);
    assert_eq!(index.fetch_frames(0, 4, 3 * FRAME_SIZE + 128), 0..3);
    assert_eq!(index.frames_range(&(1..3)), frame(1).start..frame(2).end);

    // Zero frames store a few bytes each, so their original bytes bound the batch.
    let zeros = vec![0u8; 5 * FRAME_SIZE as usize];
    let (stored, layout) = encode(&zeros, 3);
    let index = index_of(&stored, &layout, zeros.len() as u64);
    assert_eq!(index.fetch_frames(0, 4, 2 * FRAME_SIZE), 0..2);
}

#[test]
fn small_savings_raw() {
    // 10,000 zero bytes save about 9.7 KiB, less than 5 percent of 1 MiB.
    let mut weak = random(FRAME_SIZE as usize, 5);
    weak[..10_000].fill(0);
    let stored = encode_frame(Bytes::from(weak.clone()), 3).unwrap();
    assert!(stored.len() > weak.len());
    assert_eq!(zstd::stream::decode_all(&stored[..]).unwrap(), weak);

    let mut strong = random(FRAME_SIZE as usize, 5);
    strong[..FRAME_SIZE as usize / 10].fill(0);
    let stored = encode_frame(Bytes::from(strong.clone()), 3).unwrap();
    assert!(stored.len() < strong.len() - FRAME_SIZE as usize / 20);
}

#[tokio::test]
async fn encoder_matches_frames() {
    let data = samples().remove(2);
    let mut encoder = FrameEncoder::new(3);
    let mut stored = Vec::new();
    for chunk in data.chunks(300_001) {
        for piece in encoder.push(chunk).await.unwrap() {
            stored.extend_from_slice(&piece);
        }
    }
    let (rest, layout) = encoder.finish().await.unwrap();
    for piece in rest {
        stored.extend_from_slice(&piece);
    }

    assert_eq!((stored.clone(), layout.clone()), encode(&data, 3));
    let size = data.len() as u64;
    assert_eq!(decode(&stored, &layout, size, 0..size).unwrap(), data);

    // One large chunk gives the same frames and never buffers more than one frame of it.
    let mut encoder = FrameEncoder::new(3);
    let mut whole = Vec::new();
    for piece in encoder.push(&data).await.unwrap() {
        assert!(encoder.pending.capacity() <= FRAME_SIZE as usize);
        whole.extend_from_slice(&piece);
    }
    let (rest, _) = encoder.finish().await.unwrap();
    whole.extend(rest.concat());
    assert_eq!(whole, stored);
}
