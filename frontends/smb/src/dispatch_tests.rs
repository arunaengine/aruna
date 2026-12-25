//! Wire tests of the command handlers: CREATE grants, the per-command and per-class rights
//! matrix, append-only writes, directory enumeration and the rename buffer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::access::{
    ACCESS_SYSTEM_SECURITY, DELETE, END_OFFSET, FILE_ADD_FILE, FILE_APPEND_DATA,
    FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES, FILE_READ_DATA, FILE_READ_EA, FILE_WRITE_ATTRIBUTES,
    FILE_WRITE_DATA, GENERIC_READ, GENERIC_WRITE, MAXIMUM_ALLOWED, READ_CONTROL, READ_MAPPING,
};
use crate::info::security as parts;
use crate::info::volume;
use crate::testing::{
    Harness, Response, TestClient, close_body, create_body, directory_body, flush_body, ioctl_body,
    lock_body, logged_in, query_body, read_body, rename_buffer, runtime, seeded, set_body,
    write_body,
};
use crate::wire::{join_compound, split_compound, utf16_bytes};
use proptest::collection::vec;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::{TestCaseError, TestRunner};
use std::cell::RefCell;

const OPEN: u32 = 1;
const CREATE: u32 = 2;
const OVERWRITE: u32 = 4;
const LIMIT: u32 = 65_536;
const READER: Rights = Rights {
    read: true,
    write: false,
    delete: false,
};

async fn open(client: &mut TestClient, name: &str, desired: u32) -> FileId {
    let response = client.create(name, desired, OPEN, 0).await;
    assert_eq!(response.status(), status::SUCCESS, "open {name}");
    response.file_id()
}

async fn open_directory(client: &mut TestClient, name: &str, desired: u32) -> FileId {
    let response = client.create(name, desired, OPEN, DIRECTORY_FILE).await;
    assert_eq!(response.status(), status::SUCCESS, "open directory {name}");
    response.file_id()
}

async fn query(
    client: &mut TestClient,
    info_type: u8,
    file_class: u8,
    additional: u32,
    file_id: FileId,
) -> Response {
    query_sized(client, info_type, file_class, additional, file_id, LIMIT).await
}

async fn query_sized(
    client: &mut TestClient,
    info_type: u8,
    file_class: u8,
    additional: u32,
    file_id: FileId,
    limit: u32,
) -> Response {
    client
        .call(
            Command::QueryInfo,
            &query_body(info_type, file_class, additional, file_id, limit),
        )
        .await
}

async fn set(client: &mut TestClient, file_class: u8, file_id: FileId, buffer: &[u8]) -> Response {
    client
        .call(
            Command::SetInfo,
            &set_body(INFO_FILE, file_class, file_id, buffer),
        )
        .await
}

async fn write(client: &mut TestClient, file_id: FileId, offset: u64, data: &[u8]) -> Response {
    client
        .call(Command::Write, &write_body(file_id, offset, data))
        .await
}

#[tokio::test]
async fn honors_write_through() {
    let (mut client, _server, backend) = logged_in().await;
    for (name, options, flags, flush) in [
        ("create", FILE_WRITE_THROUGH, 0, true),
        ("write", 0, messages::WRITE_THROUGH, true),
        ("buffered", 0, 0, false),
    ] {
        let response = client.create(name, FILE_WRITE_DATA, CREATE, options).await;
        assert_eq!(response.status(), status::SUCCESS);
        let mut body = write_body(response.file_id(), 0, b"x");
        body[44..48].copy_from_slice(&flags.to_le_bytes());
        assert_eq!(
            client.call(Command::Write, &body).await.status(),
            status::SUCCESS
        );
        assert_eq!(
            backend
                .state
                .lock()
                .calls
                .contains(&format!("flush {name}")),
            flush
        );
    }
}

fn written(response: &Response) -> u32 {
    let body = response.body();
    u32::from_le_bytes([body[4], body[5], body[6], body[7]])
}

/// Names, FileIndex and FileId of FileIdBothDirectoryInformation entries.
fn entries(buffer: &[u8]) -> Vec<(String, u32, u64)> {
    let mut out = Vec::new();
    let mut start = 0usize;
    loop {
        let entry = &buffer[start..];
        let next = u32::from_le_bytes(entry[0..4].try_into().expect("offset")) as usize;
        let index = u32::from_le_bytes(entry[4..8].try_into().expect("index"));
        let length = u32::from_le_bytes(entry[60..64].try_into().expect("length")) as usize;
        let file_id = u64::from_le_bytes(entry[96..104].try_into().expect("file id"));
        let name = utf16_text(&entry[104..104 + length]).expect("name");
        out.push((name, index, file_id));
        if next == 0 {
            return out;
        }
        assert!(next.is_multiple_of(8), "entries are eight-byte aligned");
        start += next;
    }
}

fn names(buffer: &[u8]) -> Vec<String> {
    entries(buffer)
        .into_iter()
        .map(|(name, _, _)| name)
        .collect()
}

#[tokio::test]
async fn create_expands_generic() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("r.txt", ObjectKind::File, b"data");
    backend.state.lock().rights = READER;
    let file_id = open(&mut client, "r.txt", GENERIC_READ).await;
    let granted = query(&mut client, INFO_FILE, class::ACCESS, 0, file_id).await;
    assert_eq!(granted.output(), READ_MAPPING.to_le_bytes().to_vec());
    let denied = client.create("r.txt", GENERIC_WRITE, OPEN, 0).await;
    assert_eq!(denied.status(), status::ACCESS_DENIED);
    let maximum = open(&mut client, "r.txt", MAXIMUM_ALLOWED).await;
    let granted = query(&mut client, INFO_FILE, class::ACCESS, 0, maximum).await;
    let expected = access::allowed_mask(READER, false);
    assert_eq!(granted.output(), expected.to_le_bytes().to_vec());
    let system = client
        .create("r.txt", ACCESS_SYSTEM_SECURITY, OPEN, 0)
        .await;
    assert_eq!(system.status(), status::PRIVILEGE_NOT_HELD);
    let doomed = client
        .create("r.txt", FILE_READ_DATA, OPEN, DELETE_ON_CLOSE)
        .await;
    assert_eq!(
        doomed.status(),
        status::ACCESS_DENIED,
        "delete-on-close needs DELETE"
    );
    let fresh = client.create("new.txt", FILE_READ_DATA, CREATE, 0).await;
    assert_eq!(
        fresh.status(),
        status::ACCESS_DENIED,
        "creating needs write rights"
    );
    assert!(backend.data("new.txt").is_none());
}

#[tokio::test]
async fn read_needs_data() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("d.txt", ObjectKind::File, b"abcdef");
    let attributes = open(&mut client, "d.txt", FILE_READ_ATTRIBUTES).await;
    let refused = client
        .call(Command::Read, &read_body(attributes, 0, 3))
        .await;
    assert_eq!(refused.status(), status::ACCESS_DENIED);
    let reader = open(&mut client, "d.txt", FILE_READ_DATA).await;
    let data = client.call(Command::Read, &read_body(reader, 0, 3)).await;
    assert_eq!(data.status(), status::SUCCESS);
    assert_eq!(data.data(), b"abc");
    let past = client.call(Command::Read, &read_body(reader, 10, 3)).await;
    assert_eq!(past.status(), status::END_OF_FILE);
    let directory = open_directory(&mut client, "", FILE_READ_DATA).await;
    let refused = client
        .call(Command::Read, &read_body(directory, 0, 3))
        .await;
    assert_eq!(refused.status(), status::INVALID_DEVICE_REQUEST);
}

#[tokio::test]
async fn append_only_rules() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("log.txt", ObjectKind::File, b"1234");
    let appender = open(&mut client, "log.txt", FILE_APPEND_DATA).await;
    let interior = write(&mut client, appender, 0, b"x").await;
    assert_eq!(interior.status(), status::ACCESS_DENIED, "interior write");
    let crossing = write(&mut client, appender, 2, b"xyz").await;
    assert_eq!(
        crossing.status(),
        status::ACCESS_DENIED,
        "starts inside, crosses EOF"
    );
    let at_end = write(&mut client, appender, 4, b"56").await;
    assert_eq!(at_end.status(), status::SUCCESS);
    assert_eq!(written(&at_end), 2);
    let marker = write(&mut client, appender, END_OFFSET, b"78").await;
    assert_eq!(marker.status(), status::SUCCESS);
    assert_eq!(backend.data("log.txt"), Some(b"12345678".to_vec()));
    let empty = write(&mut client, appender, 0, b"").await;
    assert_eq!(empty.status(), status::SUCCESS);
    assert_eq!(written(&empty), 0);
    let overflow = write(&mut client, appender, u64::MAX - 1, b"ab").await;
    assert_eq!(overflow.status(), status::INVALID_PARAMETER);
    let writer = open(&mut client, "log.txt", FILE_WRITE_DATA).await;
    let crossing = write(&mut client, writer, 6, b"abcd").await;
    assert_eq!(crossing.status(), status::SUCCESS);
    let interior = write(&mut client, writer, 0, b"0").await;
    assert_eq!(interior.status(), status::SUCCESS);
    assert_eq!(backend.data("log.txt"), Some(b"023456abcd".to_vec()));
    let reader = open(&mut client, "log.txt", FILE_READ_DATA).await;
    let refused = write(&mut client, reader, 0, b"z").await;
    assert_eq!(refused.status(), status::ACCESS_DENIED);
}

#[tokio::test]
async fn write_charge_checked() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("big.bin", ObjectKind::File, b"");
    let writer = open(&mut client, "big.bin", FILE_WRITE_DATA).await;
    let payload = vec![7u8; 70_000];
    let short = client
        .call_charged(Command::Write, 1, &write_body(writer, 0, &payload))
        .await;
    assert_eq!(short.status(), status::INVALID_PARAMETER);
    let charged = client
        .call_charged(Command::Write, 2, &write_body(writer, 0, &payload))
        .await;
    assert_eq!(charged.status(), status::SUCCESS);
    assert_eq!(written(&charged), 70_000);
}

// The first login lifts the frame limit of the connection: a WRITE of the largest size the
// server offers arrives in one frame and is written whole.
#[tokio::test]
async fn full_write_admitted() {
    // A long interim delay keeps a slow machine from answering STATUS_PENDING first.
    let config = crate::server::SmbConfig {
        interim_delay: std::time::Duration::from_secs(600),
        ..crate::server::SmbConfig::default()
    };
    let size = config.max_write;
    let backend = crate::testing::MockBackend::new();
    let (mut client, _harness) =
        crate::testing::start(backend.clone(), config, crate::testing::test_limits());
    client.login().await;
    backend.put("big.bin", ObjectKind::File, b"");
    let writer = open(&mut client, "big.bin", FILE_WRITE_DATA).await;
    let charge = u16::try_from(size.div_ceil(LIMIT)).expect("a charge fits");
    let payload = vec![7u8; size as usize];
    let response = client
        .call_charged(Command::Write, charge, &write_body(writer, 0, &payload))
        .await;
    assert_eq!(response.status(), status::SUCCESS);
    assert_eq!(written(&response), size);
}

#[tokio::test]
async fn flush_needs_write() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("f.txt", ObjectKind::File, b"x");
    backend.put("dir", ObjectKind::Directory, b"");
    let reader = open(&mut client, "f.txt", FILE_READ_DATA).await;
    let refused = client.call(Command::Flush, &flush_body(reader)).await;
    assert_eq!(refused.status(), status::ACCESS_DENIED);
    for desired in [FILE_WRITE_DATA, FILE_APPEND_DATA] {
        let writer = open(&mut client, "f.txt", desired).await;
        let flushed = client.call(Command::Flush, &flush_body(writer)).await;
        assert_eq!(flushed.status(), status::SUCCESS);
    }
    let lister = open_directory(&mut client, "dir", FILE_LIST_DIRECTORY).await;
    let refused = client.call(Command::Flush, &flush_body(lister)).await;
    assert_eq!(refused.status(), status::ACCESS_DENIED);
    let adder = open_directory(&mut client, "dir", FILE_ADD_FILE).await;
    let flushed = client.call(Command::Flush, &flush_body(adder)).await;
    assert_eq!(flushed.status(), status::SUCCESS);
    let flushes = backend
        .state
        .lock()
        .calls
        .iter()
        .filter(|call| call.starts_with("flush"))
        .count();
    assert_eq!(flushes, 3);
}

#[tokio::test]
async fn listing_needs_list() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("dir", ObjectKind::Directory, b"");
    backend.put("dir/a.txt", ObjectKind::File, b"a");
    backend.put("dir/b.txt", ObjectKind::File, b"bb");
    backend.put("dir/c.md", ObjectKind::File, b"ccc");
    backend.put("dir/sub", ObjectKind::Directory, b"");
    backend.put("dir/sub/deep.txt", ObjectKind::File, b"d");
    let attributes = open_directory(&mut client, "dir", FILE_READ_ATTRIBUTES).await;
    let refused = client
        .call(
            Command::QueryDirectory,
            &directory_body(class::ID_BOTH_DIRECTORY, 0, attributes, "*", LIMIT),
        )
        .await;
    assert_eq!(refused.status(), status::ACCESS_DENIED);
    let lister = open_directory(&mut client, "dir", FILE_LIST_DIRECTORY).await;
    let listed = client
        .call(
            Command::QueryDirectory,
            &directory_body(class::ID_BOTH_DIRECTORY, 0, lister, "*", LIMIT),
        )
        .await;
    assert_eq!(listed.status(), status::SUCCESS);
    let found = entries(&listed.output());
    let found_names: Vec<&str> = found.iter().map(|(name, _, _)| name.as_str()).collect();
    assert_eq!(found_names, vec!["a.txt", "b.txt", "c.md", "sub"]);
    assert!(
        found
            .iter()
            .all(|(_, index, file_id)| *index == 0 && *file_id == 0),
        "V1 reports FileIndex and FileId zero"
    );
    let done = client
        .call(
            Command::QueryDirectory,
            &directory_body(class::ID_BOTH_DIRECTORY, 0, lister, "*", LIMIT),
        )
        .await;
    assert_eq!(done.status(), status::NO_MORE_FILES);
    let filtered = client
        .call(
            Command::QueryDirectory,
            &directory_body(
                class::ID_BOTH_DIRECTORY,
                messages::RESTART_SCANS,
                lister,
                "*.TXT",
                LIMIT,
            ),
        )
        .await;
    assert_eq!(names(&filtered.output()), vec!["a.txt", "b.txt"]);
    let nothing = client
        .call(
            Command::QueryDirectory,
            &directory_body(
                class::ID_BOTH_DIRECTORY,
                messages::RESTART_SCANS,
                lister,
                "zz*",
                LIMIT,
            ),
        )
        .await;
    assert_eq!(nothing.status(), status::NO_SUCH_FILE);
}

#[tokio::test]
async fn listing_pages_limits() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("dir", ObjectKind::Directory, b"");
    for name in ["a", "b", "c", "d"] {
        backend.put(&format!("dir/{name}"), ObjectKind::File, b"");
    }
    backend.state.lock().page_size = 1;
    let lister = open_directory(&mut client, "dir", FILE_LIST_DIRECTORY).await;
    let single = client
        .call(
            Command::QueryDirectory,
            &directory_body(
                class::ID_BOTH_DIRECTORY,
                messages::SINGLE_ENTRY,
                lister,
                "*",
                LIMIT,
            ),
        )
        .await;
    assert_eq!(names(&single.output()), vec!["a"]);
    let rest = client
        .call(
            Command::QueryDirectory,
            &directory_body(class::ID_BOTH_DIRECTORY, 0, lister, "*", LIMIT),
        )
        .await;
    assert_eq!(names(&rest.output()), vec!["b", "c", "d"]);
    let pages = backend
        .state
        .lock()
        .calls
        .iter()
        .filter(|call| *call == "list dir")
        .count();
    assert!(pages >= 4, "every backend slice is a separate list call");
    let tiny = client
        .call(
            Command::QueryDirectory,
            &directory_body(
                class::ID_BOTH_DIRECTORY,
                messages::RESTART_SCANS,
                lister,
                "*",
                50,
            ),
        )
        .await;
    assert_eq!(tiny.status(), status::INFO_LENGTH_MISMATCH);
    let unknown = client
        .call(
            Command::QueryDirectory,
            &directory_body(0x3C, messages::RESTART_SCANS, lister, "*", LIMIT),
        )
        .await;
    assert_eq!(unknown.status(), status::INVALID_INFO_CLASS);
}

#[tokio::test]
async fn listing_retry_resumes() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("dir", ObjectKind::Directory, b"");
    for name in ["a", "b", "c", "d"] {
        backend.put(&format!("dir/{name}"), ObjectKind::File, b"");
    }
    backend.state.lock().page_size = 1;
    let lister = open_directory(&mut client, "dir", FILE_LIST_DIRECTORY).await;
    let single = client
        .call(
            Command::QueryDirectory,
            &directory_body(
                class::ID_BOTH_DIRECTORY,
                messages::SINGLE_ENTRY,
                lister,
                "*",
                LIMIT,
            ),
        )
        .await;
    let mut delivered = names(&single.output());
    // The request buffers "b" from the second page before the third page fails.
    backend.state.lock().failing_page = Some("b".to_owned());
    let failed = client
        .call(
            Command::QueryDirectory,
            &directory_body(class::ID_BOTH_DIRECTORY, 0, lister, "*", LIMIT),
        )
        .await;
    assert_eq!(failed.status(), status::INSUFFICIENT_RESOURCES);
    backend.state.lock().failing_page = None;
    let retried = client
        .call(
            Command::QueryDirectory,
            &directory_body(class::ID_BOTH_DIRECTORY, 0, lister, "*", LIMIT),
        )
        .await;
    assert_eq!(retried.status(), status::SUCCESS);
    delivered.extend(names(&retried.output()));
    assert_eq!(delivered, vec!["a", "b", "c", "d"], "each name once");
    let done = client
        .call(
            Command::QueryDirectory,
            &directory_body(class::ID_BOTH_DIRECTORY, 0, lister, "*", LIMIT),
        )
        .await;
    assert_eq!(done.status(), status::NO_MORE_FILES);
}

#[tokio::test]
async fn listing_relists_live() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("dir", ObjectKind::Directory, b"");
    for name in ["a", "b", "c"] {
        backend.put(&format!("dir/{name}"), ObjectKind::File, b"");
    }
    let lister = open_directory(&mut client, "dir", FILE_LIST_DIRECTORY).await;
    let first = client
        .call(
            Command::QueryDirectory,
            &directory_body(
                class::ID_BOTH_DIRECTORY,
                messages::SINGLE_ENTRY,
                lister,
                "*",
                LIMIT,
            ),
        )
        .await;
    assert_eq!(names(&first.output()), vec!["a"]);
    // An entry the listing no longer shows is not served from the earlier page.
    backend.state.lock().entries.remove("dir/b");
    let rest = client
        .call(
            Command::QueryDirectory,
            &directory_body(class::ID_BOTH_DIRECTORY, 0, lister, "*", LIMIT),
        )
        .await;
    assert_eq!(names(&rest.output()), vec!["c"]);
}

#[tokio::test]
async fn query_classes_wire() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("q.txt", ObjectKind::File, b"hello");
    let reader = open(&mut client, "q.txt", FILE_READ_DATA).await;
    for file_class in [
        class::BASIC,
        class::ALL,
        class::NETWORK_OPEN,
        class::ATTRIBUTE_TAG,
    ] {
        let refused = query(&mut client, INFO_FILE, file_class, 0, reader).await;
        assert_eq!(
            refused.status(),
            status::ACCESS_DENIED,
            "class {file_class:#x}"
        );
    }
    let standard = query(&mut client, INFO_FILE, class::STANDARD, 0, reader).await;
    assert_eq!(standard.status(), status::SUCCESS);
    assert_eq!(standard.output()[8..16], 5u64.to_le_bytes());
    let internal = query(&mut client, INFO_FILE, class::INTERNAL, 0, reader).await;
    assert_eq!(internal.output(), vec![0u8; 8], "IndexNumber is zero");
    let extended = query(&mut client, INFO_FILE, class::EA, 0, reader).await;
    assert_eq!(extended.output(), vec![0u8; 4], "EaSize is zero");
    let full = query(&mut client, INFO_FILE, class::FULL_EA, 0, reader).await;
    assert_eq!(
        full.status(),
        status::ACCESS_DENIED,
        "FullEa needs FILE_READ_EA"
    );
    let normalized = query(&mut client, INFO_FILE, class::NORMALIZED_NAME, 0, reader).await;
    assert_eq!(normalized.status(), status::NOT_SUPPORTED);
    let unknown = query(&mut client, INFO_FILE, 0x77, 0, reader).await;
    assert_eq!(unknown.status(), status::INVALID_INFO_CLASS);
    let inspector = open(&mut client, "q.txt", FILE_READ_ATTRIBUTES | FILE_READ_EA).await;
    let basic = query(&mut client, INFO_FILE, class::BASIC, 0, inspector).await;
    assert_eq!(basic.output().len(), 40);
    let all = query(&mut client, INFO_FILE, class::ALL, 0, inspector).await;
    let output = all.output();
    assert_eq!(
        output[64..72],
        [0u8; 8],
        "IndexNumber inside FileAllInformation"
    );
    assert_eq!(output[100..], utf16_bytes("\\q.txt")[..]);
    let full = query(&mut client, INFO_FILE, class::FULL_EA, 0, inspector).await;
    assert_eq!(full.status(), status::NO_EXTENDED);
    let network = query(&mut client, INFO_FILE, class::NETWORK_OPEN, 0, inspector).await;
    assert_eq!(network.output().len(), 56);
    let tag = query(&mut client, INFO_FILE, class::ATTRIBUTE_TAG, 0, inspector).await;
    assert_eq!(tag.output().len(), 8);
    let short = query_sized(&mut client, INFO_FILE, class::BASIC, 0, inspector, 8).await;
    assert_eq!(short.status(), status::INFO_LENGTH_MISMATCH);
    let partial = query_sized(&mut client, INFO_FILE, class::ALL, 0, inspector, 70).await;
    assert_eq!(partial.status(), status::BUFFER_OVERFLOW);
    assert_eq!(partial.output().len(), 70);
    let size = query(
        &mut client,
        INFO_FILESYSTEM,
        volume::FULL_SIZE,
        0,
        inspector,
    )
    .await;
    assert_eq!(size.output().len(), 32);
    let kind = query(
        &mut client,
        INFO_FILESYSTEM,
        volume::ATTRIBUTE,
        0,
        inspector,
    )
    .await;
    assert!(kind.output().ends_with(&utf16_bytes("NTFS")));
}

#[tokio::test]
async fn security_queries_wire() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("s.txt", ObjectKind::File, b"x");
    let controller = open(&mut client, "s.txt", READ_CONTROL | FILE_READ_DATA).await;
    let owner = query(&mut client, INFO_SECURITY, 0, parts::OWNER, controller).await;
    assert_eq!(owner.status(), status::SUCCESS);
    assert_eq!(owner.output().len(), 32);
    for additional in [parts::SACL, parts::BACKUP, parts::DACL | parts::SACL] {
        let refused = query(&mut client, INFO_SECURITY, 0, additional, controller).await;
        assert_eq!(
            refused.status(),
            status::ACCESS_DENIED,
            "mask {additional:#x}"
        );
    }
    let small = query_sized(&mut client, INFO_SECURITY, 0, parts::DACL, controller, 8).await;
    assert_eq!(small.status(), status::BUFFER_TOO_SMALL);
    assert_eq!(small.body()[8..12], 48u32.to_le_bytes(), "the needed size");
    let reader = open(&mut client, "s.txt", FILE_READ_DATA).await;
    let refused = query(&mut client, INFO_SECURITY, 0, parts::DACL, reader).await;
    assert_eq!(refused.status(), status::ACCESS_DENIED);
}

#[tokio::test]
async fn set_classes_wire() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("s.txt", ObjectKind::File, b"abcdef");
    let reader = open(&mut client, "s.txt", FILE_READ_DATA).await;
    let mut basic = vec![0u8; 32];
    basic.extend_from_slice(&0x20u32.to_le_bytes());
    basic.extend_from_slice(&[0u8; 4]);
    let cases: [(u8, Vec<u8>); 6] = [
        (class::BASIC, basic.clone()),
        (class::END_OF_FILE, 3u64.to_le_bytes().to_vec()),
        (class::ALLOCATION, 4096u64.to_le_bytes().to_vec()),
        (class::DISPOSITION, vec![1]),
        (class::DISPOSITION_EX, 1u32.to_le_bytes().to_vec()),
        (class::RENAME, rename_buffer(false, "s.txt")),
    ];
    for (file_class, buffer) in &cases {
        let refused = set(&mut client, *file_class, reader, buffer).await;
        assert_eq!(
            refused.status(),
            status::ACCESS_DENIED,
            "class {file_class:#x}"
        );
    }
    let attributes = open(&mut client, "s.txt", FILE_WRITE_ATTRIBUTES).await;
    assert_eq!(
        set(&mut client, class::BASIC, attributes, &basic)
            .await
            .status(),
        status::SUCCESS
    );
    let writer = open(&mut client, "s.txt", FILE_WRITE_DATA).await;
    let truncate = set(&mut client, class::END_OF_FILE, writer, &3u64.to_le_bytes()).await;
    assert_eq!(truncate.status(), status::SUCCESS);
    assert_eq!(backend.data("s.txt"), Some(b"abc".to_vec()));
    let reserve = set(
        &mut client,
        class::ALLOCATION,
        writer,
        &4096u64.to_le_bytes(),
    )
    .await;
    assert_eq!(reserve.status(), status::SUCCESS);
    let deleter = open(&mut client, "s.txt", DELETE).await;
    let same = set(
        &mut client,
        class::RENAME,
        deleter,
        &rename_buffer(false, "s.txt"),
    )
    .await;
    assert_eq!(
        same.status(),
        status::SUCCESS,
        "a same-name rename with DELETE"
    );
    let link = set(
        &mut client,
        class::LINK,
        deleter,
        &rename_buffer(false, "t.txt"),
    )
    .await;
    assert_eq!(link.status(), status::NOT_SUPPORTED);
    let pending = set(&mut client, class::DISPOSITION, deleter, &[1]).await;
    assert_eq!(pending.status(), status::SUCCESS);
    for file_id in [reader, attributes, writer, deleter] {
        assert_eq!(client.close(file_id).await.status(), status::SUCCESS);
    }
    assert!(
        backend.data("s.txt").is_none(),
        "the last close deletes the file"
    );
}

#[tokio::test]
async fn rename_rules_wire() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("dir", ObjectKind::Directory, b"");
    backend.put("x.txt", ObjectKind::File, b"x");
    backend.put("y.txt", ObjectKind::File, b"y");
    let mover = open(&mut client, "x.txt", DELETE | FILE_READ_ATTRIBUTES).await;
    let full = rename_buffer(false, "z");
    let short = set(&mut client, class::RENAME, mover, &full[..23]).await;
    assert_eq!(short.status(), status::INFO_LENGTH_MISMATCH);
    let mut rooted = rename_buffer(false, "z.txt");
    rooted[8] = 1;
    assert_eq!(
        set(&mut client, class::RENAME, mover, &rooted)
            .await
            .status(),
        status::INVALID_PARAMETER
    );
    let mut odd = rename_buffer(false, "z.txt");
    odd[16] = 3;
    assert_eq!(
        set(&mut client, class::RENAME, mover, &odd).await.status(),
        status::INVALID_PARAMETER
    );
    for name in ["..\\x.txt", "\\abs.txt", "dir\\..\\..\\x", "a:b"] {
        let refused = set(
            &mut client,
            class::RENAME,
            mover,
            &rename_buffer(false, name),
        )
        .await;
        assert_eq!(refused.status(), status::NAME_INVALID, "{name}");
    }
    let taken = set(
        &mut client,
        class::RENAME,
        mover,
        &rename_buffer(false, "y.txt"),
    )
    .await;
    assert_eq!(taken.status(), status::NAME_COLLISION);
    let moved = set(
        &mut client,
        class::RENAME,
        mover,
        &rename_buffer(false, "dir\\moved.txt"),
    )
    .await;
    assert_eq!(moved.status(), status::SUCCESS);
    assert_eq!(backend.data("dir/moved.txt"), Some(b"x".to_vec()));
    assert!(backend.data("x.txt").is_none());
    let all = query(&mut client, INFO_FILE, class::ALL, 0, mover).await;
    assert_eq!(
        all.status(),
        status::SUCCESS,
        "the FileId survives the rename"
    );
    assert_eq!(all.output()[100..], utf16_bytes("\\dir\\moved.txt")[..]);
}

#[tokio::test]
async fn file_scope_enforced() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"abc");
    let file_id = open(&mut client, "a.txt", FILE_READ_DATA).await;
    let first_tree = client.tree_id;
    let second = client.connect(crate::testing::BUCKET).await;
    assert_eq!(second.status(), status::SUCCESS);
    client.tree_id = second.header.tree_id;
    assert_ne!(client.tree_id, first_tree);
    let other_tree = client.call(Command::Read, &read_body(file_id, 0, 1)).await;
    assert_eq!(other_tree.status(), status::FILE_CLOSED);
    client.tree_id = first_tree;
    let forged = FileId {
        persistent: file_id.persistent ^ 1,
        volatile: file_id.volatile,
    };
    let forged = client.call(Command::Read, &read_body(forged, 0, 1)).await;
    assert_eq!(forged.status(), status::FILE_CLOSED);
    let genuine = client.call(Command::Read, &read_body(file_id, 0, 1)).await;
    assert_eq!(genuine.status(), status::SUCCESS);
}

#[tokio::test]
async fn create_name_rules() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("dir", ObjectKind::Directory, b"");
    backend.put("x.txt", ObjectKind::File, b"x");
    let leading = client.create("\\lead.txt", FILE_READ_DATA, OPEN, 0).await;
    assert_eq!(leading.status(), status::INVALID_PARAMETER);
    for name in ["a:b", "CON", "dir\\..\\x.txt", "trail.", "dir\\\\x"] {
        let refused = client.create(name, FILE_READ_DATA, OPEN, 0).await;
        assert_eq!(refused.status(), status::NAME_INVALID, "{name}");
    }
    let file_as_directory = client
        .create("x.txt", FILE_READ_DATA, OPEN, DIRECTORY_FILE)
        .await;
    assert_eq!(file_as_directory.status(), status::NOT_DIRECTORY);
    let directory_as_file = client
        .create("dir", FILE_READ_DATA, OPEN, NON_DIRECTORY)
        .await;
    assert_eq!(directory_as_file.status(), status::IS_DIRECTORY);
    let collision = client.create("x.txt", FILE_READ_DATA, CREATE, 0).await;
    assert_eq!(collision.status(), status::NAME_COLLISION);
    let orphan = client
        .create("nope\\x.txt", FILE_READ_DATA, CREATE, 0)
        .await;
    assert_eq!(orphan.status(), status::PATH_NOT_FOUND);
    let created = client
        .create("dir\\new.txt", FILE_WRITE_DATA, CREATE, 0)
        .await;
    assert_eq!(created.status(), status::SUCCESS);
    assert_eq!(backend.data("dir/new.txt"), Some(Vec::new()));
}

#[tokio::test]
async fn close_failure_retains() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"abc");
    let first = open(&mut client, "a.txt", FILE_READ_DATA).await;
    let second = open(&mut client, "a.txt", FILE_READ_DATA).await;

    // Explicit CLOSE that fails while the backend still holds the handle retains the FileId.
    backend.state.lock().fail_close = true;
    let failed = client.close(first).await;
    assert_eq!(failed.status(), status::INTERNAL_ERROR);
    backend.state.lock().fail_close = false;
    let retried = client.close(first).await;
    assert_eq!(retried.status(), status::SUCCESS);

    // Tree disconnect when close fails transfers the retained handle via adopt_orphan.
    backend.state.lock().fail_close = true;
    let disc = client.call(Command::TreeDisconnect, &[4, 0, 0, 0]).await;
    assert_eq!(disc.status(), status::SUCCESS);
    assert_eq!(backend.state.lock().adopted.len(), 1);
    let _ = second;
}

// A server that stops while a CLOSE waits for its admission still closes the file.
#[tokio::test]
async fn stopped_close_ends() {
    stop_during(crate::testing::ACCESS_KEY, Command::Close).await;
}

// A server that stops between two opens of a tree disconnect still closes both.
#[tokio::test]
async fn stopped_disconnect_ends() {
    stop_during("a.txt", Command::TreeDisconnect).await;
}

/// Opens a file twice, stops the server once `command` waits at `gated` and checks that every
/// open the command took out of its table is closed.
async fn stop_during(gated: &str, command: Command) {
    let (mut client, harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"abc");
    let file = open(&mut client, "a.txt", FILE_READ_DATA).await;
    open(&mut client, "a.txt", FILE_READ_DATA).await;
    let (body, left) = match command {
        Command::Close => (close_body(file, 0), 1),
        _ => (vec![4, 0, 0, 0], 0),
    };
    backend.state.lock().gated = Some(gated.to_owned());
    let header = client.header(command, 1);
    let request = TestClient::message(&header, &body);
    client.send_sealed(&request).await;
    backend.reached.notified().await;
    harness.abort.cancel();
    harness.task.await.expect("the connection ends");
    backend.state.lock().gated = None;
    backend.gate.notify_one();
    let closed = async {
        while backend.state.lock().handles.len() > left {
            tokio::task::yield_now().await;
        }
    };
    let closed = tokio::time::timeout(std::time::Duration::from_secs(60), closed).await;
    assert!(closed.is_ok(), "{command:?} left an open behind");
}

/// Offsets and lengths around zero, i64::MAX and u64::MAX.
fn edge_u64() -> impl Strategy<Value = u64> {
    let signed = i64::MAX as u64;
    prop_oneof![
        0u64..64,
        (signed - 64)..=(signed + 64),
        (u64::MAX - 64)..=u64::MAX,
        any::<u64>(),
    ]
}

/// A logged-in client holding a ten-byte file opened with `desired`, for property runs.
fn opened(
    runtime: &tokio::runtime::Runtime,
    desired: u32,
) -> (RefCell<TestClient>, Harness, FileId) {
    let (mut client, harness, backend) = runtime.block_on(logged_in());
    backend.put("p.bin", ObjectKind::File, b"0123456789");
    let file = runtime.block_on(open(&mut client, "p.bin", desired));
    (RefCell::new(client), harness, file)
}

// READ, LOCK and WRITE ranges are refused exactly when they wrap or end past i64::MAX, for
// any offset and length a peer sends.
#[test]
fn ranges_never_wrap() {
    let runtime = runtime();
    let (client, _harness, file) = opened(&runtime, FILE_READ_DATA | FILE_WRITE_DATA);
    let read = (edge_u64(), 0u32..=LIMIT);
    let lock = (edge_u64(), edge_u64());
    let write_range = (0u8..4, 0u64..64, vec(any::<u8>(), 0..16));
    let mut runner = TestRunner::new(seeded(64));
    let outcome = runner.run(&(read, lock, write_range), |(read, lock, write_range)| {
        let mut client = client.borrow_mut();
        runtime.block_on(async {
            let signed = i64::MAX as u64;
            let (offset, length) = read;
            let response = client
                .call(Command::Read, &read_body(file, offset, length))
                .await;
            let fits = offset
                .checked_add(u64::from(length))
                .is_some_and(|end| end <= signed);
            prop_assert_eq!(response.status() == status::INVALID_PARAMETER, !fits);
            let (start, span) = lock;
            let wraps = span > 0 && start.checked_add(span - 1).is_none();
            let range = [(start, span, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)];
            let response = client.call(Command::Lock, &lock_body(file, &range)).await;
            prop_assert_eq!(response.status() == status::INVALID_LOCK_RANGE, wraps);
            if response.status() == status::SUCCESS {
                let range = [(start, span, LOCK_UNLOCK)];
                let response = client.call(Command::Lock, &lock_body(file, &range)).await;
                prop_assert_eq!(response.status(), status::SUCCESS);
            }
            // The in-memory backend grows the file to the offset, so accepted writes stay small.
            let (kind, small, data) = write_range;
            let length = data.len() as u64;
            let offset = match kind {
                0 => small,
                1 => (signed - length).saturating_add(small % 16 + 1),
                2 => u64::MAX - small,
                _ => signed + 1 + small,
            };
            let fits =
                offset == END_OFFSET || offset.checked_add(length).is_some_and(|end| end <= signed);
            let response = write(&mut client, file, offset, &data).await;
            prop_assert_eq!(response.status() == status::INVALID_PARAMETER, !fits);
            Ok::<(), TestCaseError>(())
        })
    });
    if let Err(error) = outcome {
        panic!("{error}");
    }
}

// SET_INFO buffers of any length answer a status; one shorter than its class needs is
// INFO_LENGTH_MISMATCH.
#[test]
fn set_buffers_bounded() {
    let runtime = runtime();
    let desired = FILE_READ_DATA | FILE_WRITE_DATA | FILE_WRITE_ATTRIBUTES | DELETE;
    let (client, _harness, file) = opened(&runtime, desired);
    let minimums = vec![
        (class::BASIC, 36),
        (class::END_OF_FILE, 8),
        (class::ALLOCATION, 8),
        (class::DISPOSITION, 1),
        (class::DISPOSITION_EX, 4),
    ];
    let cases = (
        prop::sample::select(minimums),
        vec(any::<u8>(), 0..48),
        any::<bool>(),
    );
    let mut runner = TestRunner::new(seeded(64));
    let outcome = runner.run(&cases, |((file_class, minimum), mut buffer, small)| {
        // The in-memory backend resizes the file to a new end, so only small or refused ends run.
        if matches!(file_class, class::END_OF_FILE | class::ALLOCATION) && buffer.len() >= 8 {
            let low = u64::from(buffer[0]);
            let end = if small { low } else { u64::MAX - low };
            buffer[..8].copy_from_slice(&end.to_le_bytes());
        }
        let mut client = client.borrow_mut();
        runtime.block_on(async {
            let response = set(&mut client, file_class, file, &buffer).await;
            let short = buffer.len() < minimum;
            prop_assert_eq!(response.status() == status::INFO_LENGTH_MISMATCH, short);
            Ok::<(), TestCaseError>(())
        })
    });
    if let Err(error) = outcome {
        panic!("{error}");
    }
}

// FSCTL_VALIDATE_NEGOTIATE_INFO echoes the negotiated values when the client's view of
// NEGOTIATE matches, and closes the connection without an answer when it differs.
#[tokio::test]
async fn validate_negotiate_checked() {
    let (mut client, harness, _backend) = logged_in().await;
    let dialects = [0x0202u16, 0x0210, 0x0300, 0x0302, 0x0311];
    let mut input = 0x7fu32.to_le_bytes().to_vec();
    input.extend_from_slice(&[0x11; 16]);
    input.extend_from_slice(&1u16.to_le_bytes());
    input.extend_from_slice(&(dialects.len() as u16).to_le_bytes());
    for dialect in dialects {
        input.extend_from_slice(&dialect.to_le_bytes());
    }
    let body = ioctl_body(VALIDATE_NEGOTIATE, &input);
    let response = client.call(Command::Ioctl, &body).await;
    assert_eq!(response.status(), status::SUCCESS);
    let output = &response.body()[48..72];
    let capabilities = crate::handshake::SERVER_CAPABILITIES.to_le_bytes();
    assert_eq!(&output[..4], &capabilities);
    assert_eq!(
        &output[20..22],
        &crate::handshake::SECURITY_MODE.to_le_bytes()
    );
    assert_eq!(&output[22..], &crate::handshake::DIALECT.to_le_bytes());
    input[0] ^= 0x01;
    let header = client.header(Command::Ioctl, 1);
    let mismatch = TestClient::message(&header, &ioctl_body(VALIDATE_NEGOTIATE, &input));
    client.send_sealed(&mismatch).await;
    let end = crate::wire::read_frame(&mut client.stream, crate::wire::TRANSPORT_LIMIT).await;
    assert_eq!(
        end,
        Ok(None),
        "a different view closes the connection cleanly"
    );
    harness
        .task
        .await
        .expect("the connection task ends without a panic");
}

// A connection holds OPEN_LIMIT opens: one more is refused before the backend looks it up, and
// a close makes room again.
#[tokio::test]
async fn opens_capped() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("file", ObjectKind::File, b"data");
    let mut last = None;
    for _ in 0..crate::session::OPEN_LIMIT {
        last = Some(open(&mut client, "file", FILE_READ_DATA).await);
    }
    let calls = backend.state.lock().calls.len();
    // The parent is missing, so a backend lookup would answer PATH_NOT_FOUND.
    let over = client
        .create("missing\\file", FILE_READ_DATA, OPEN, 0)
        .await;
    assert_eq!(over.status(), status::TOO_MANY_FILES);
    assert_eq!(backend.state.lock().calls.len(), calls, "no backend call");
    let closed = client.close(last.expect("an open")).await;
    assert_eq!(closed.status(), status::SUCCESS);
    open(&mut client, "file", FILE_READ_DATA).await;
}

/// The status of every element of a compound response.
fn compound_statuses(response: &Response) -> Vec<u32> {
    split_compound(&response.raw)
        .expect("compound splits")
        .iter()
        .map(|part| Header::decode(part).expect("header").status)
        .collect()
}

// A CREATE takes its place under OPEN_LIMIT before any backend call: while one waits in the
// backend for the last place, another is refused and leaves its file as it was.
#[tokio::test]
async fn create_reserves_place() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("file", ObjectKind::File, b"data");
    backend.put("slow", ObjectKind::File, b"slow");
    backend.put("kept", ObjectKind::File, b"kept");
    for _ in 1..crate::session::OPEN_LIMIT {
        open(&mut client, "file", FILE_READ_DATA).await;
    }
    backend.state.lock().gated = Some("slow".to_owned());
    let header = client.header(Command::Create, 1);
    let body = create_body("slow", FILE_WRITE_DATA, OVERWRITE, 0);
    let create = TestClient::message(&header, &body);
    let mut header = client.header(Command::Lock, 1);
    header.flags |= crate::wire::FLAG_RELATED;
    let range = [(0, 1, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)];
    let lock = TestClient::message(&header, &lock_body(RELATED_FILE, &range));
    // A LOCK in the compound makes the server run it on its own task.
    let compound = join_compound(vec![create, lock]);
    client.send_sealed(&compound).await;
    backend.reached.notified().await;
    let calls = backend.state.lock().calls.len();
    let over = client.create("kept", FILE_WRITE_DATA, OVERWRITE, 0).await;
    assert_eq!(over.status(), status::TOO_MANY_FILES);
    assert_eq!(backend.state.lock().calls.len(), calls, "no backend call");
    assert_eq!(
        backend.data("kept"),
        Some(b"kept".to_vec()),
        "a refused CREATE truncates nothing"
    );
    backend.state.lock().gated = None;
    backend.gate.notify_one();
    let response = client.receive().await.expect("compound response");
    assert_eq!(
        compound_statuses(&response),
        vec![status::SUCCESS, status::SUCCESS]
    );
    assert_eq!(backend.data("slow"), Some(Vec::new()));
}

// A CLOSE keeps its place until the backend answers, and a failed close whose handle the backend
// still holds keeps it for good; only a completed close frees it.
#[tokio::test]
async fn close_keeps_place() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("file", ObjectKind::File, b"data");
    backend.put("slow", ObjectKind::File, b"slow");
    backend.put("kept", ObjectKind::File, b"kept");
    let file = open(&mut client, "file", FILE_READ_DATA).await;
    for _ in 2..crate::session::OPEN_LIMIT {
        open(&mut client, "file", FILE_READ_DATA).await;
    }
    let slow = open(&mut client, "slow", FILE_READ_DATA).await;
    {
        let mut state = backend.state.lock();
        state.fail_close = true;
        state.gated = Some("slow".to_owned());
    }
    let header = client.header(Command::Lock, 1);
    let range = [(0, 1, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)];
    let lock = TestClient::message(&header, &lock_body(file, &range));
    let header = client.header(Command::Close, 1);
    let close = TestClient::message(&header, &close_body(slow, 0));
    // A LOCK in the compound makes the server run it on its own task.
    let compound = join_compound(vec![lock, close]);
    client.send_sealed(&compound).await;
    backend.reached.notified().await;
    let over = client.create("kept", FILE_WRITE_DATA, OVERWRITE, 0).await;
    assert_eq!(
        over.status(),
        status::TOO_MANY_FILES,
        "a closing open holds its place"
    );
    assert_eq!(backend.data("kept"), Some(b"kept".to_vec()));
    backend.state.lock().gated = None;
    backend.gate.notify_one();
    let response = client.receive().await.expect("compound response");
    assert_eq!(
        compound_statuses(&response),
        vec![status::SUCCESS, status::INTERNAL_ERROR]
    );
    let still = client.create("kept", FILE_WRITE_DATA, OVERWRITE, 0).await;
    assert_eq!(
        still.status(),
        status::TOO_MANY_FILES,
        "a retained open keeps its place"
    );
    backend.state.lock().fail_close = false;
    assert_eq!(client.close(slow).await.status(), status::SUCCESS);
    open(&mut client, "kept", FILE_WRITE_DATA).await;
}

// A TREE_DISCONNECT keeps the place of each open it closes until the backend has closed it, so a
// CREATE on another tree meanwhile is refused before the backend sees it.
#[tokio::test]
async fn disconnect_keeps_places() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("file", ObjectKind::File, b"data");
    backend.put("slow", ObjectKind::File, b"slow");
    backend.put("kept", ObjectKind::File, b"kept");
    let home = client.tree_id;
    open(&mut client, "slow", FILE_READ_DATA).await;
    let other = client.connect(crate::testing::BUCKET).await;
    assert_eq!(other.status(), status::SUCCESS);
    client.tree_id = other.header.tree_id;
    let file = open(&mut client, "file", FILE_READ_DATA).await;
    for _ in 2..crate::session::OPEN_LIMIT {
        open(&mut client, "file", FILE_READ_DATA).await;
    }
    backend.state.lock().gated = Some("slow".to_owned());
    let header = client.header(Command::Lock, 1);
    let range = [(0, 1, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)];
    let lock = TestClient::message(&header, &lock_body(file, &range));
    let mut header = client.header(Command::TreeDisconnect, 1);
    header.tree_id = home;
    let disconnect = TestClient::message(&header, &messages::empty_body());
    // A LOCK in the compound makes the server run it on its own task.
    let compound = join_compound(vec![lock, disconnect]);
    client.send_sealed(&compound).await;
    backend.reached.notified().await;
    let calls = backend.state.lock().calls.len();
    let over = client.create("kept", FILE_WRITE_DATA, OVERWRITE, 0).await;
    assert_eq!(
        over.status(),
        status::TOO_MANY_FILES,
        "a closing open holds its place"
    );
    assert_eq!(backend.state.lock().calls.len(), calls, "no backend call");
    backend.state.lock().gated = None;
    backend.gate.notify_one();
    let response = client.receive().await.expect("compound response");
    assert_eq!(
        compound_statuses(&response),
        vec![status::SUCCESS, status::SUCCESS]
    );
    open(&mut client, "kept", FILE_WRITE_DATA).await;
}

// A storage error in the live admission refuses that one request. The session and its opens stay,
// also when the error meets the check after missed revocations.
#[tokio::test]
async fn admission_error_passes() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"");
    let file = open(&mut client, "a.txt", FILE_WRITE_DATA).await;
    backend.state.lock().fail_admit = true;
    let refused = write(&mut client, file, 0, b"one").await;
    assert_eq!(refused.status(), status::INTERNAL_ERROR);
    backend.state.lock().fail_admit = false;
    let answer = write(&mut client, file, 0, b"one").await;
    assert_eq!(answer.status(), status::SUCCESS, "the open still writes");
    backend.state.lock().fail_admit = true;
    // One more than the queue holds, so the connection misses the first.
    for _ in 0..=16 {
        backend.revoke("AKIA-other");
    }
    let echo = client.call(Command::Echo, &messages::empty_body()).await;
    assert_eq!(echo.status(), status::SUCCESS);
    backend.state.lock().fail_admit = false;
    let answer = write(&mut client, file, 3, b"two").await;
    assert_eq!(answer.status(), status::SUCCESS, "the open outlives a lag");
    assert_eq!(backend.data("a.txt"), Some(b"onetwo".to_vec()));
}

// A session holds TREE_LIMIT trees: one more is refused before the backend sees the share, and
// a disconnect makes room again.
#[tokio::test]
async fn trees_capped() {
    let (mut client, _harness, _backend) = logged_in().await;
    let home = client.tree_id;
    let mut trees = Vec::new();
    for _ in 1..crate::session::TREE_LIMIT {
        let tree = client.connect(crate::testing::BUCKET).await;
        assert_eq!(tree.status(), status::SUCCESS);
        trees.push(tree.header.tree_id);
    }
    // The backend would answer BAD_NETWORK_NAME for a bucket that does not exist.
    let over = client.connect("missing").await;
    assert_eq!(over.status(), status::REQUEST_NOT_ACCEPTED);
    client.tree_id = trees[0];
    let gone = client
        .call(Command::TreeDisconnect, &messages::empty_body())
        .await;
    assert_eq!(gone.status(), status::SUCCESS);
    client.tree_id = home;
    let again = client.connect(crate::testing::BUCKET).await;
    assert_eq!(
        again.status(),
        status::SUCCESS,
        "a disconnect frees its place"
    );
}

/// One step of a client that keeps files and trees open the way clients do.
#[derive(Clone, Debug)]
enum Usage {
    Open,
    Close(Index),
    Connect,
    Disconnect(Index),
}

// A client that opens, closes, connects and disconnects in any order is served on every step
// while it holds fewer opens and trees than the limits.
#[test]
fn opens_trees_served() {
    let runtime = runtime();
    let usage = prop_oneof![
        Just(Usage::Open),
        any::<Index>().prop_map(Usage::Close),
        Just(Usage::Connect),
        any::<Index>().prop_map(Usage::Disconnect),
    ];
    let mut runner = TestRunner::new(seeded(16));
    let outcome = runner.run(&vec(usage, 1..48), |steps| {
        runtime.block_on(async {
            let (mut client, _harness, backend) = logged_in().await;
            backend.put("file", ObjectKind::File, b"data");
            let home = client.tree_id;
            let (mut files, mut trees) = (Vec::new(), Vec::new());
            for step in steps {
                match step {
                    Usage::Open => {
                        let answer = client.create("file", FILE_READ_DATA, OPEN, 0).await;
                        prop_assert_eq!(answer.status(), status::SUCCESS);
                        files.push(answer.file_id());
                    }
                    Usage::Close(pick) if !files.is_empty() => {
                        let file = files.swap_remove(pick.index(files.len()));
                        prop_assert_eq!(client.close(file).await.status(), status::SUCCESS);
                    }
                    Usage::Connect => {
                        let answer = client.connect(crate::testing::BUCKET).await;
                        prop_assert_eq!(answer.status(), status::SUCCESS);
                        trees.push(answer.header.tree_id);
                    }
                    Usage::Disconnect(pick) if !trees.is_empty() => {
                        client.tree_id = trees.swap_remove(pick.index(trees.len()));
                        let empty = messages::empty_body();
                        let answer = client.call(Command::TreeDisconnect, &empty).await;
                        client.tree_id = home;
                        prop_assert_eq!(answer.status(), status::SUCCESS);
                    }
                    Usage::Close(_) | Usage::Disconnect(_) => {}
                }
            }
            Ok::<(), TestCaseError>(())
        })
    });
    if let Err(error) = outcome {
        panic!("{error}");
    }
}
