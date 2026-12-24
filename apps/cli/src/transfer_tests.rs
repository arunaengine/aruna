//! Tests multipart upload parts and resume records, BLAKE3 download checks and session refreshes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_wire::session::{
    SessionGroupResponse, SessionIssuerResponse, SessionRestrictionResponse,
};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncReadExt;

#[test]
fn splits_into_parts() {
    let parts = split_parts(25, 10);
    assert_eq!(parts.len(), 3);
    assert_eq!(
        parts[2],
        Part {
            number: 3,
            offset: 20,
            length: 5
        }
    );
    // Parts grow so a huge file never needs more than 10 000.
    let parts = split_parts(MAX_PARTS * 100 + 1, 1);
    assert!(parts.len() as u64 <= MAX_PARTS);
    assert_eq!(
        parts.iter().map(|part| part.length).sum::<u64>(),
        MAX_PARTS * 100 + 1
    );
}

#[test]
fn changed_part_refused() {
    // A part whose stored MD5 differs from the hashed one fails the upload.
    let md5s = vec!["aa".to_string(), "bb".to_string()];
    let path = Path::new("data.bin");
    assert!(check_part(&md5s, (2, "\"BB\""), path).is_ok());
    assert!(matches!(
        check_part(&md5s, (1, "\"cc\""), path),
        Err(CliError::Checksum { .. })
    ));
    assert!(check_part(&md5s, (3, "\"aa\""), path).is_err());
}

#[test]
fn transfers_keep_apart() {
    // Another file for the same key is another transfer, with an upload of its own.
    let records = Path::new("records");
    let parts = split_parts(25, 10);
    let named = |blake3| ("http://node", "bucket", "key", blake3);
    let first = upload_record(records, named("aa"), &parts);
    assert_eq!(first, upload_record(records, named("aa"), &parts));
    assert_ne!(first, upload_record(records, named("bb"), &parts));
    let other = split_parts(25, 5);
    assert_ne!(first, upload_record(records, named("aa"), &other));
}

#[tokio::test]
async fn record_keeps_id() {
    // A rerun of the same transfer reads the id the first run kept; a finished one none.
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("nested").join("record.upload");
    let (mut record, kept) = claim_record(path.clone()).await.unwrap();
    assert_eq!(kept, None);
    keep_id(&mut record, "upload-1").unwrap();
    drop(record);
    let (mut record, kept) = claim_record(path.clone()).await.unwrap();
    assert_eq!(kept.as_deref(), Some("upload-1"));
    keep_id(&mut record, "").unwrap();
    drop(record);
    assert_eq!(claim_record(path).await.unwrap().1, None);
}

#[test]
fn clearing_best_effort() {
    // A record that cannot be written leaves the completed upload a success.
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("record.upload");
    std::fs::write(&path, "upload-1").unwrap();
    let mut read_only = std::fs::File::open(&path).unwrap();
    clear_record(&mut read_only, "key");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "upload-1");
}

#[tokio::test]
async fn finished_record_stays() {
    // A finished transfer keeps its emptied record, so a waiting run locks the same file.
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("record.upload");
    let (mut record, _) = claim_record(path.clone()).await.unwrap();
    keep_id(&mut record, "upload-1").unwrap();
    finish_record(&mut record).unwrap();
    assert!(path.exists(), "the record stays while its lock is held");
    drop(record);
    assert!(path.exists());
    assert_eq!(claim_record(path).await.unwrap().1, None);
}

#[test]
fn reuses_matching_parts() {
    let parts = split_parts(25, 10);
    let md5s = vec!["aa".to_string(), "bb".to_string(), "cc".to_string()];
    let stored = vec![
        StoredPart {
            number: 1,
            size: 10,
            etag: "\"AA\"".into(),
        },
        StoredPart {
            number: 2,
            size: 10,
            etag: "\"ff\"".into(),
        },
        StoredPart {
            number: 3,
            size: 4,
            etag: "\"cc\"".into(),
        },
    ];
    let reuse = reusable_parts(&parts, &md5s, &stored);
    assert_eq!(reuse, vec![Some("\"AA\"".to_string()), None, None]);
}

#[test]
fn digests_match_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.bin");
    let bytes: Vec<u8> = (0..3000u32).map(|value| value as u8).collect();
    std::fs::write(&path, &bytes).unwrap();
    let parts = split_parts(bytes.len() as u64, 1024);
    let (whole, md5s) = digest_file(&path, &parts).unwrap();
    assert_eq!(whole, blake3::hash(&bytes).to_hex().to_string());
    assert_eq!(md5s[1], format!("{:x}", md5::compute(&bytes[1024..2048])));
    assert_eq!(md5s.len(), 3);
}

#[test]
fn refreshes_near_expiry() {
    let now = chrono::DateTime::parse_from_rfc3339("2026-11-03T12:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    assert!(expires_within("2026-11-03T12:03:00Z", now, REFRESH_BEFORE));
    assert!(expires_within("2026-11-03T11:59:00Z", now, REFRESH_BEFORE));
    assert!(!expires_within("2026-11-03T12:30:00Z", now, REFRESH_BEFORE));
    assert!(!expires_within("not a time", now, REFRESH_BEFORE));
}

#[tokio::test]
async fn refuses_restricted_refresh() {
    let soon = chrono::Utc::now() + chrono::TimeDelta::minutes(1);
    let token = SessionTokenResponse {
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        session_token: "token".into(),
        expires_at: soon.to_rfc3339(),
        group: SessionGroupResponse { id: "g".into() },
        restrictions: vec![SessionRestrictionResponse {
            pattern: "/r/g/*".into(),
            permission: "READ".into(),
        }],
        issuer_node: SessionIssuerResponse {
            node_id: "node".into(),
            s3_endpoint: None,
        },
    };
    let session = S3Session {
        token,
        endpoint: "http://127.0.0.1:1".into(),
    };
    // The refusal comes before any request, so the unreachable API is never called.
    let mut access = S3Access {
        api: Api::new("http://127.0.0.1:1", None).unwrap(),
        client: s3_client(&session),
        session: Some(session),
        endpoint: "http://127.0.0.1:1".into(),
        group_id: "g".into(),
        fallback: None,
    };
    let error = access.client().await.unwrap_err();
    assert!(error.to_string().contains("cannot refresh"), "{error}");
    // An expired session is taken again, so the unreachable API is now asked.
    let lapsed = chrono::Utc::now() - chrono::TimeDelta::minutes(1);
    if let Some(session) = access.session.as_mut() {
        session.token.expires_at = lapsed.to_rfc3339();
    }
    let error = access.client().await.unwrap_err();
    assert!(
        error.to_string().contains("cannot reach the API"),
        "{error}"
    );
}

const S3_ENDPOINT: &str = "http://s3.example";

/// An unrestricted session token of `node` that expires at `expires_at`.
fn session_token(key: &str, expires_at: String, node: &str) -> SessionTokenResponse {
    SessionTokenResponse {
        access_key_id: key.into(),
        secret_access_key: "secret".into(),
        session_token: "token".into(),
        expires_at,
        group: SessionGroupResponse { id: "g".into() },
        restrictions: Vec::new(),
        issuer_node: SessionIssuerResponse {
            node_id: node.into(),
            s3_endpoint: Some(S3_ENDPOINT.into()),
        },
    }
}

/// Access through the API at `base` with a held session that expires at `expires_at`.
fn held_access(base: &str, expires_at: chrono::DateTime<chrono::Utc>) -> S3Access {
    let token = session_token("held", expires_at.to_rfc3339(), "node");
    let session = S3Session {
        token,
        endpoint: S3_ENDPOINT.into(),
    };
    S3Access {
        api: Api::new(base, Some("bearer".into())).unwrap(),
        client: s3_client(&session),
        session: Some(session),
        endpoint: S3_ENDPOINT.into(),
        group_id: "g".into(),
        fallback: None,
    }
}

/// A local API that answers each request by `reply` from its request line and keeps the
/// lines it saw.
async fn serve(reply: Reply) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let lines = seen.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let line = read_request(&mut stream).await;
            let (status, body) = reply(&line);
            lines.lock().unwrap().push(line);
            let length = body.len();
            let head = format!(
                "HTTP/1.1 {status} Reply\r\ncontent-type: application/json\r\n\
                     content-length: {length}\r\nconnection: close\r\n\r\n"
            );
            let reply = format!("{head}{body}");
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    (base, seen)
}

/// The request line of one request, read with its head and body.
async fn read_request(stream: &mut tokio::net::TcpStream) -> String {
    let (mut bytes, mut chunk) = (Vec::new(), [0u8; 1024]);
    let head = loop {
        let read = stream.read(&mut chunk).await.unwrap();
        bytes.extend_from_slice(&chunk[..read]);
        if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break end + 4;
        }
        if read == 0 {
            break bytes.len();
        }
    };
    let text = String::from_utf8_lossy(&bytes[..head]).to_string();
    let length = (text.lines())
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while bytes.len() < head + length {
        let read = stream.read(&mut chunk).await.unwrap();
        if read == 0 {
            break;
        }
        bytes.extend_from_slice(&chunk[..read]);
    }
    text.lines().next().unwrap_or_default().to_string()
}

/// A refresh refused by `status` and `error`, else a new session of the same destination.
fn refusing(line: &str, status: u16, error: &str) -> (u16, String) {
    if line.contains("/refresh ") {
        return (status, serde_json::json!({ "error": error }).to_string());
    }
    let later = (chrono::Utc::now() + chrono::TimeDelta::hours(1)).to_rfc3339();
    let token = session_token("fresh", later, "node");
    (200, serde_json::to_string(&token).unwrap())
}

/// A refresh refused as expired.
fn refused_refresh(line: &str) -> (u16, String) {
    refusing(line, 409, SESSION_EXPIRED)
}

/// A refresh of a session the node swept or evicted.
fn missing_refresh(line: &str) -> (u16, String) {
    refusing(line, 404, "Not found")
}

/// How the test server answers one request line: a status and a body.
type Reply = fn(&str) -> (u16, String);

/// A refresh before the node's refresh window.
fn early_refresh(line: &str) -> (u16, String) {
    refusing(line, 409, "session refresh is not available yet")
}

/// A refresh that fails for a while on the node.
fn failed_refresh(line: &str) -> (u16, String) {
    refusing(line, 503, "Service unavailable")
}

#[tokio::test]
async fn reacquires_refused_refresh() {
    // An expired or missing session is taken again; the old pair is not kept.
    let replies: [Reply; 2] = [refused_refresh, missing_refresh];
    for reply in replies {
        let (base, seen) = serve(reply).await;
        let soon = chrono::Utc::now() + chrono::TimeDelta::minutes(1);
        let mut access = held_access(&base, soon);
        access.client().await.unwrap();
        let held = (access.session.as_ref()).map(|session| &session.token.access_key_id);
        assert_eq!(held.map(String::as_str), Some("fresh"));
        let lines = seen.lock().unwrap().clone();
        assert!(lines[0].starts_with("POST ") && lines[0].contains("/held/refresh "));
        assert!(lines[1].starts_with("POST ") && lines[1].contains("/access/s3/sessions "));
    }
}

#[tokio::test]
async fn refuses_moved_refresh() {
    // A refresh to another endpoint ends the transfer and revokes the rotated session.
    let (base, seen) = serve(moved_session).await;
    let soon = chrono::Utc::now() + chrono::TimeDelta::minutes(1);
    let mut access = held_access(&base, soon);
    let error = access.client().await.unwrap_err();
    assert!(matches!(error, CliError::Routing(_)), "{error}");
    let held = (access.session.as_ref()).map(|session| &session.token.access_key_id);
    assert_eq!(held.map(String::as_str), Some("held"));
    let lines = seen.lock().unwrap().clone();
    assert!(lines[0].starts_with("POST ") && lines[0].contains("/held/refresh "));
    assert!(lines[1].starts_with("DELETE ") && lines[1].contains("/moved "));
}

#[tokio::test]
async fn keeps_live_session() {
    // An early or failed refresh keeps the held pair, which works until its expiry, and
    // takes no new session that could evict another transfer's.
    let replies: [Reply; 2] = [early_refresh, failed_refresh];
    for reply in replies {
        let (base, seen) = serve(reply).await;
        let soon = chrono::Utc::now() + chrono::TimeDelta::minutes(1);
        let mut access = held_access(&base, soon);
        access.client().await.unwrap();
        let held = (access.session.as_ref()).map(|session| &session.token.access_key_id);
        assert_eq!(held.map(String::as_str), Some("held"));
        assert_eq!(seen.lock().unwrap().len(), 1);
    }
}

/// A new session at another endpoint; revokes answer empty.
fn moved_session(line: &str) -> (u16, String) {
    if line.starts_with("DELETE ") {
        return (204, String::new());
    }
    let later = (chrono::Utc::now() + chrono::TimeDelta::hours(1)).to_rfc3339();
    let mut token = session_token("moved", later, "node");
    token.issuer_node.s3_endpoint = Some("http://moved.example".into());
    (200, serde_json::to_string(&token).unwrap())
}

/// A new session at the same endpoint from another node.
fn other_issuer(line: &str) -> (u16, String) {
    if line.starts_with("DELETE ") {
        return (204, String::new());
    }
    let later = (chrono::Utc::now() + chrono::TimeDelta::hours(1)).to_rfc3339();
    let token = session_token("moved", later, "other");
    (200, serde_json::to_string(&token).unwrap())
}

#[tokio::test]
async fn refuses_moved_destination() {
    // An upload locks the record of the held destination, so a moved session is revoked.
    let lapsed = chrono::Utc::now() - chrono::TimeDelta::minutes(1);
    for reply in [moved_session as fn(&str) -> (u16, String), other_issuer] {
        let (base, seen) = serve(reply).await;
        let mut access = held_access(&base, lapsed);
        let error = access.client().await.unwrap_err();
        assert!(matches!(error, CliError::Routing(_)), "{error}");
        let held = (access.session.as_ref()).map(|session| &session.token.access_key_id);
        assert_eq!(held.map(String::as_str), Some("held"));
        let lines = seen.lock().unwrap().clone();
        assert!(lines[1].starts_with("DELETE ") && lines[1].contains("/moved "));
    }
}

#[test]
fn keeps_foreign_partials() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("data.csv");
    let foreign = dir.path().join("data.csv.aruna-part");
    std::fs::write(&foreign, b"not ours").unwrap();
    let first = scratch_file(&dest).unwrap();
    let second = scratch_file(&dest).unwrap();
    assert_ne!(first.path(), second.path());
    assert_ne!(first.path(), foreign.as_path());
    assert!(first.path().to_string_lossy().ends_with(PARTIAL_SUFFIX));
    let name = first.path().file_name().unwrap().to_string_lossy();
    assert!(is_scratch(&name), "{name}");
    for name in [
        "data.csv.aruna-part",
        ".data.csv.aruna-part",
        "..a1B2c3.aruna-part",
        ".data.csv.a1B2.aruna-part",
        ".data.csv.a1-2c3.aruna-part",
    ] {
        assert!(!is_scratch(name), "{name}");
    }
    let scratch = first.path().to_path_buf();
    drop(first);
    assert!(!scratch.exists());
    assert_eq!(std::fs::read(&foreign).unwrap(), b"not ours");
}

/// Downloads a small object to `dest` and returns the rights of the file.
#[cfg(unix)]
async fn fetched_rights(dest: &Path) -> u32 {
    let (endpoint, _) = serve(|_| (200, "data".into())).await;
    let later = (chrono::Utc::now() + chrono::TimeDelta::hours(1)).to_rfc3339();
    let token = session_token("key", later, "node");
    let client = s3_client(&S3Session { token, endpoint });
    download(&client, "bucket", "key", dest, None, None)
        .await
        .unwrap();
    file_rights(dest)
}

#[cfg(unix)]
fn file_rights(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[cfg(unix)]
#[tokio::test]
async fn download_follows_umask() {
    // A download is as readable for others as any other new file of the user.
    let folder = tempfile::tempdir().unwrap();
    let made = folder.path().join("made");
    std::fs::File::create(&made).unwrap();
    // A link is replaced itself, so the rights of the file it names do not count.
    let (hidden, link) = (folder.path().join("hidden"), folder.path().join("link"));
    std::fs::File::create(&hidden).unwrap();
    let open = std::os::unix::fs::PermissionsExt::from_mode(0o606);
    std::fs::set_permissions(&hidden, open).unwrap();
    std::os::unix::fs::symlink(&hidden, &link).unwrap();
    let expected = file_rights(&made);
    for dest in [folder.path().join("fetched"), link] {
        let fetched = fetched_rights(&dest).await;
        assert_eq!(fetched, expected, "{fetched:o} instead of {expected:o}");
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn replacement_keeps_rights() {
    // A shared file stays shared and a private one private when a download replaces it.
    use std::os::unix::fs::PermissionsExt;
    let folder = tempfile::tempdir().unwrap();
    let dest = folder.path().join("data");
    std::fs::File::create(&dest).unwrap();
    for rights in [0o600, 0o640, 0o664] {
        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(rights)).unwrap();
        let fetched = fetched_rights(&dest).await;
        assert_eq!(fetched, rights, "{fetched:o} instead of {rights:o}");
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn access_list_narrows() {
    // Only one named person may read this file: its group bits limit the list, and the group
    // itself has no rights. The list is not carried over, so nobody else may read the new file.
    use rustix::fs::{XattrFlags, setxattr};
    use std::os::unix::fs::MetadataExt;
    let folder = tempfile::tempdir().unwrap();
    let dest = folder.path().join("data");
    let named = std::fs::File::create(&dest)
        .unwrap()
        .metadata()
        .unwrap()
        .uid();
    let mut list = 2u32.to_le_bytes().to_vec();
    for (tag, rights, id) in [
        (0x01u16, 6u16, u32::MAX),
        (0x02, 4, named),
        (0x04, 0, u32::MAX),
        (0x10, 4, u32::MAX),
        (0x20, 0, u32::MAX),
    ] {
        list.extend([tag.to_le_bytes(), rights.to_le_bytes()].concat());
        list.extend(id.to_le_bytes());
    }
    setxattr(&dest, "system.posix_acl_access", &list, XattrFlags::empty()).unwrap();
    assert_eq!(file_rights(&dest), 0o640);
    let fetched = fetched_rights(&dest).await;
    assert_eq!(fetched, 0o600, "{fetched:o}");
}

#[cfg(unix)]
#[test]
fn new_group_narrows() {
    // Members of the old group count as others now, and those of the new group did before.
    for (old, kept) in [
        (0o100604, 0o600),
        (0o100640, 0o600),
        (0o100644, 0o644),
        (0o100664, 0o644),
        (0o100775, 0o755),
        (0o100646, 0o644),
    ] {
        let rights = kept_rights(old, false);
        assert_eq!(rights, kept, "{old:o} gives {rights:o}");
        assert_eq!(kept_rights(old, true), old & 0o777);
    }
}

#[test]
fn splits_exact_sizes() {
    // No parts for an empty file, no zero-length last part, and a zero part size means one byte.
    assert!(split_parts(0, 10).is_empty());
    let parts = split_parts(20, 10);
    let lengths: Vec<(i32, u64, u64)> = parts
        .iter()
        .map(|part| (part.number, part.offset, part.length))
        .collect();
    assert_eq!(lengths, vec![(1, 0, 10), (2, 10, 10)]);
    assert_eq!(split_parts(3, 0).len(), 3);
}

#[test]
fn detects_gone_session() {
    // Only a missing session or the node's expiry text counts as gone; other refusals do not.
    let api = |status, body| CliError::from(crate::error::ApiError::from_body(status, "", body));
    assert!(session_gone(&api(404, "")));
    assert!(session_gone(&api(
        409,
        r#"{"error":"session has expired"}"#
    )));
    assert!(!session_gone(&api(409, r#"{"error":"conflict"}"#)));
    assert!(!session_gone(&api(
        403,
        r#"{"error":"session has expired"}"#
    )));
    assert!(!session_gone(&CliError::usage("session has expired")));
}
