//! Wire tests of the connection engine: strict negotiation, NTLMv2 logons, encryption,
//! compounds, interim responses, cancellation, revocation and the server handle.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::access::{
    DELETE, FILE_READ_ATTRIBUTES, FILE_READ_DATA, FILE_WRITE_DATA, GENERIC_WRITE, INFO_FILE,
};
use crate::backend::ObjectKind;
use crate::crypto::{
    CIPHER_AES128_CCM, CIPHER_AES256_CCM, CIPHER_AES256_GCM, Cipher, HASH_SHA512, SIGNING_HMAC,
    Signing,
};
use crate::info::class;
use crate::messages::{LOCK_EXCLUSIVE, LOCK_IMMEDIATE, LOCK_UNLOCK};
use crate::spnego::{ClientToken, NTLMSSP_OID, parse_client};
use crate::testing::{
    ACCESS_KEY, BUCKET, MockBackend, Response, SECRET, TestClient, Wrapping, close_body,
    connect_body, create_body, default_contexts, list_context, lock_body, logged_in,
    negotiate_request, ntlm_negotiate, principal, read_body, rename_buffer, runtime, seeded,
    set_body, setup_body, start, test_limits, tight_limits, write_body,
};
use crate::wire::{FLAG_SIGNED, FileId, RELATED_FILE, utf16_bytes};
use proptest::collection::vec;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::{TestCaseError, TestRunner};
use tokio::io::AsyncWriteExt;
use ulid::Ulid;

const OPEN: u32 = 1;

async fn assert_closed(client: &mut TestClient) {
    assert!(
        client.receive_raw().await.is_none(),
        "the server closed the connection"
    );
}

fn security_of(response: &Response) -> Vec<u8> {
    let body = response.body();
    let offset = u16::from_le_bytes([body[56], body[57]]) as usize;
    let length = u16::from_le_bytes([body[58], body[59]]) as usize;
    response.raw[offset..offset + length].to_vec()
}

#[tokio::test]
async fn negotiate_selects_gcm() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    let response = client.negotiate().await;
    assert_eq!(response.status(), status::SUCCESS);
    let body = response.body();
    assert_eq!(u16::from_le_bytes([body[4], body[5]]), 0x0311);
    assert_eq!(
        u16::from_le_bytes([body[2], body[3]]),
        0x0003,
        "signing required"
    );
    let capabilities = u32::from_le_bytes([body[24], body[25], body[26], body[27]]);
    assert_eq!(
        capabilities & 0x40,
        0,
        "3.1.1 negotiates encryption by context"
    );
    assert_eq!(
        client.cipher,
        Cipher::Aes256Gcm,
        "the client's first GCM cipher"
    );
    assert_eq!(client.signing, Signing::AesGmac);
    let ClientToken::Init(hint) = parse_client(&security_of(&response)).expect("hint") else {
        panic!("the hint is a NegTokenInit");
    };
    assert_eq!(hint.mechanisms, vec![NTLMSSP_OID.to_vec()]);
}

#[tokio::test]
async fn refuses_old_dialects() {
    let (mut client, harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    let response = client
        .negotiate_with(&[0x0202, 0x0210, 0x0300, 0x0302], &default_contexts())
        .await
        .expect("an answer before closing");
    assert_eq!(response.status(), status::NOT_SUPPORTED);
    assert_closed(&mut client).await;
    harness.task.await.expect("connection task ends");
}

#[tokio::test]
async fn refuses_legacy_probe() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    let mut probe = b"\xFFSMBr".to_vec();
    probe.extend_from_slice(&[0u8; 40]);
    client.send_raw(&probe).await;
    assert_closed(&mut client).await;
}

#[tokio::test]
async fn refuses_ccm_ciphers() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    let contexts = vec![
        list_context(0x0001, &[HASH_SHA512]),
        list_context(0x0002, &[CIPHER_AES128_CCM, CIPHER_AES256_CCM]),
    ];
    let response = client
        .negotiate_with(&[0x0311], &contexts)
        .await
        .expect("answer");
    assert_eq!(response.status(), status::NOT_SUPPORTED);
    assert_closed(&mut client).await;
}

#[tokio::test]
async fn signing_offer_honoured() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    let absent = vec![
        list_context(0x0001, &[HASH_SHA512]),
        list_context(0x0002, &[CIPHER_AES256_GCM]),
    ];
    let response = client
        .negotiate_with(&[0x0311], &absent)
        .await
        .expect("answer");
    assert_eq!(response.status(), status::SUCCESS);
    assert_eq!(client.signing, Signing::AesCmac, "the dialect default");
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    let mut offered = absent.clone();
    offered.push(list_context(0x0008, &[SIGNING_HMAC]));
    let response = client
        .negotiate_with(&[0x0311], &offered)
        .await
        .expect("answer");
    assert_eq!(response.status(), status::NOT_SUPPORTED);
    assert_closed(&mut client).await;
}

#[tokio::test]
async fn requires_preauth_context() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    let contexts = vec![list_context(0x0002, &[crypto::CIPHER_AES128_GCM])];
    let response = client
        .negotiate_with(&[0x0311], &contexts)
        .await
        .expect("answer");
    assert_eq!(response.status(), status::INVALID_PARAMETER);
    assert_closed(&mut client).await;
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    let contexts = vec![
        list_context(0x0001, &[0x0002]),
        list_context(0x0002, &[crypto::CIPHER_AES128_GCM]),
    ];
    let response = client
        .negotiate_with(&[0x0311], &contexts)
        .await
        .expect("answer");
    assert_eq!(
        response.status(),
        status::NOT_SUPPORTED,
        "SHA-512 is required"
    );
}

#[tokio::test]
async fn login_derives_keys() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let response = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
    assert_eq!(response.status(), status::SUCCESS);
    assert_ne!(response.header.flags & FLAG_SIGNED, 0);
    let session_flags = u16::from_le_bytes([response.body()[2], response.body()[3]]);
    assert_eq!(
        session_flags, 0x0004,
        "ENCRYPT_DATA and never guest or null"
    );
    assert!(
        client.server_mic.is_some(),
        "the server answers with a mechListMIC"
    );
    let tree = client.connect(BUCKET).await;
    assert_eq!(tree.status(), status::SUCCESS);
}

#[tokio::test]
async fn mic_policy_applies() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let response = client.setup(ACCESS_KEY, SECRET, Wrapping::Bare).await;
    assert_eq!(response.status(), status::LOGON_FAILURE);
    let config = SmbConfig {
        mic_policy: MicPolicy::AllowMissing,
        ..SmbConfig::default()
    };
    let (mut client, _harness) = start(MockBackend::new(), config, test_limits());
    client.negotiate().await;
    let response = client.setup(ACCESS_KEY, SECRET, Wrapping::Bare).await;
    assert_eq!(response.status(), status::SUCCESS);
    assert!(client.server_mic.is_none());
}

#[tokio::test]
async fn spnego_without_exchange() {
    use crate::ntlm;
    use crate::spnego::{encode_init, encode_response, ntlm_list};
    use crate::testing::{AuthOptions, ntlm_authenticate};
    use crate::wire::Command;
    use md5::{Digest, Md5};

    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let mut negotiate = ntlm_negotiate();
    let flags = u32::from_le_bytes([negotiate[12], negotiate[13], negotiate[14], negotiate[15]])
        & !ntlm::KEY_EXCHANGE;
    negotiate[12..16].copy_from_slice(&flags.to_le_bytes());
    let init = encode_init(&[NTLMSSP_OID], Some(negotiate.as_slice()));
    let first = client
        .plain(Command::SessionSetup, &setup_body(&init))
        .await;
    assert_eq!(first.status(), status::MORE_PROCESSING);
    client.session_id = first.header.session_id;
    let body = first.body();
    let offset = u16::from_le_bytes([body[4], body[5]]) as usize;
    let length = u16::from_le_bytes([body[6], body[7]]) as usize;
    let ClientToken::Response(reply) =
        parse_client(&first.raw[offset..offset + length]).expect("reply")
    else {
        panic!("expected a SPNEGO response");
    };
    let challenge = reply.token.expect("challenge token");
    let (mut auth, _) = ntlm_authenticate(
        &negotiate,
        &challenge,
        AuthOptions {
            user: ACCESS_KEY,
            secret: SECRET,
            mic: true,
            legacy: false,
        },
    );
    let nt_offset = u32::from_le_bytes([auth[24], auth[25], auth[26], auth[27]]) as usize;
    let proof = &auth[nt_offset..nt_offset + 16];
    let hash = ntlm::nt_hash(SECRET);
    let key = ntlm::response_key(&hash, ACCESS_KEY, "WORKGROUP").expect("key");
    let base = ntlm::hmac_md5(key.as_slice(), &[proof]).expect("base");
    auth[72..88].fill(0);
    let mic = ntlm::hmac_md5(&base, &[&negotiate, &challenge, &auth]).expect("mic");
    auth[72..88].copy_from_slice(&mic);
    let mut hasher = Md5::new();
    hasher.update(base);
    hasher.update(b"session key to client-to-server signing key magic constant\0");
    let sign_key = hasher.finalize();
    let list = ntlm_list();
    let digest =
        ntlm::hmac_md5(sign_key.as_slice(), &[&0u32.to_le_bytes(), &list]).expect("digest");
    let mut list_mic = [0u8; 16];
    list_mic[..4].copy_from_slice(&1u32.to_le_bytes());
    list_mic[4..12].copy_from_slice(&digest[..8]);
    let second = encode_response(
        None,
        false,
        Some(auth.as_slice()),
        Some(list_mic.as_slice()),
    );
    let answer = client
        .plain(Command::SessionSetup, &setup_body(&second))
        .await;
    assert_eq!(answer.status(), status::SUCCESS);
}

#[tokio::test]
async fn wrong_secret_fails() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let response = client
        .setup(ACCESS_KEY, "not the secret", Wrapping::Spnego)
        .await;
    assert_eq!(response.status(), status::LOGON_FAILURE);
    client.session_id = 0;
    let response = client.setup("akia-tester", SECRET, Wrapping::Spnego).await;
    assert_eq!(
        response.status(),
        status::LOGON_FAILURE,
        "no case-folded alias"
    );
    client.session_id = 0;
    let response = client.setup("nobody", SECRET, Wrapping::Spnego).await;
    assert_eq!(response.status(), status::LOGON_FAILURE);
    client.session_id = 0;
    let response = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
    assert_eq!(
        response.status(),
        status::SUCCESS,
        "the connection survives failures"
    );
}

#[tokio::test]
async fn raw_ntlmssp_login() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let response = client.setup(ACCESS_KEY, SECRET, Wrapping::Raw).await;
    assert_eq!(response.status(), status::SUCCESS);
    assert_eq!(client.connect(BUCKET).await.status(), status::SUCCESS);
}

#[tokio::test]
async fn admission_failure_refuses() {
    let backend = MockBackend::new();
    backend.state.lock().revoked.insert(ACCESS_KEY.to_owned());
    let (mut client, _harness) = start(backend, SmbConfig::default(), test_limits());
    client.negotiate().await;
    let response = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
    assert_eq!(response.status(), status::LOGON_FAILURE);
}

#[tokio::test]
async fn plaintext_after_login() {
    let (mut client, _harness, _backend) = logged_in().await;
    let response = client
        .plain(Command::Echo, &crate::messages::empty_body())
        .await;
    assert_eq!(response.status(), status::ACCESS_DENIED);
    assert_closed(&mut client).await;
}

#[tokio::test]
async fn echo_before_login() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let response = client
        .plain(Command::Echo, &crate::messages::empty_body())
        .await;
    assert_eq!(response.status(), status::SUCCESS);
    let response = client
        .plain(Command::TreeConnect, &[9, 0, 0, 0, 0, 0, 0, 0, 0])
        .await;
    assert_eq!(response.status(), status::USER_SESSION_DELETED);
}

#[tokio::test]
async fn tampered_transform_closes() {
    let (mut client, _harness, _backend) = logged_in().await;
    let header = client.header(Command::Echo, 1);
    let message = TestClient::message(&header, &crate::messages::empty_body());
    let mut packet = client.seal(&message);
    let last = packet.len() - 1;
    packet[last] ^= 0x01;
    client.send_raw(&packet).await;
    assert_closed(&mut client).await;
}

#[tokio::test]
async fn reused_message_closes() {
    let (mut client, _harness, _backend) = logged_in().await;
    let mut header = client.header(Command::Echo, 1);
    let response = client
        .call(Command::Echo, &crate::messages::empty_body())
        .await;
    assert_eq!(response.status(), status::SUCCESS);
    header.message_id = response.header.message_id;
    let message = TestClient::message(&header, &crate::messages::empty_body());
    client.send_sealed(&message).await;
    assert_closed(&mut client).await;
}

#[tokio::test]
async fn handshake_rate_limited() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), tight_limits(1));
    assert_eq!(client.negotiate().await.status(), status::SUCCESS);
    let header = client.header(Command::SessionSetup, 1);
    let mut body = vec![25, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 88, 0, 0, 0];
    body.extend_from_slice(&[0u8; 9]);
    let message = TestClient::message(&header, &body);
    client.send_raw(&message).await;
    assert_closed(&mut client).await;
}

fn related(client: &mut TestClient, command: Command, body: &[u8]) -> Vec<u8> {
    let mut header = client.header(command, 1);
    header.flags |= wire::FLAG_RELATED;
    header.session_id = u64::MAX;
    header.tree_id = u32::MAX;
    TestClient::message(&header, body)
}

#[tokio::test]
async fn compound_propagates_ids() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"hello");
    let create = {
        let header = client.header(Command::Create, 1);
        TestClient::message(
            &header,
            &create_body("a.txt", FILE_READ_DATA | FILE_READ_ATTRIBUTES, OPEN, 0),
        )
    };
    let read = related(&mut client, Command::Read, &read_body(RELATED_FILE, 0, 5));
    let close = related(&mut client, Command::Close, &close_body(RELATED_FILE, 0));
    client
        .send_sealed(&wire::join_compound(vec![create, read, close]))
        .await;
    let response = client.receive().await.expect("compound response");
    let parts = wire::split_compound(&response.raw).expect("compound splits");
    assert_eq!(parts.len(), 3);
    let replies: Vec<Response> = parts
        .iter()
        .map(|part| Response {
            header: Header::decode(part).expect("header"),
            raw: part.to_vec(),
        })
        .collect();
    for reply in &replies {
        assert_eq!(reply.status(), status::SUCCESS);
        assert_eq!(reply.header.session_id, client.session_id);
        assert_eq!(reply.header.tree_id, client.tree_id);
    }
    assert_ne!(replies[1].header.flags & wire::FLAG_RELATED, 0);
    assert_eq!(replies[1].data(), b"hello");
    assert!(
        backend.state.lock().handles.is_empty(),
        "the related CLOSE closed the open"
    );
}

#[tokio::test]
async fn compound_failure_propagates() {
    let (mut client, _harness, _backend) = logged_in().await;
    let create = {
        let header = client.header(Command::Create, 1);
        TestClient::message(
            &header,
            &create_body("missing.txt", FILE_READ_DATA, OPEN, 0),
        )
    };
    let read = related(&mut client, Command::Read, &read_body(RELATED_FILE, 0, 5));
    client
        .send_sealed(&wire::join_compound(vec![create, read]))
        .await;
    let response = client.receive().await.expect("compound response");
    let parts = wire::split_compound(&response.raw).expect("compound splits");
    let statuses: Vec<u32> = parts
        .iter()
        .map(|part| Header::decode(part).expect("header").status)
        .collect();
    assert_eq!(
        statuses,
        vec![status::NAME_NOT_FOUND, status::NAME_NOT_FOUND]
    );
}

async fn two_opens(client: &mut TestClient, backend: &MockBackend) -> (FileId, FileId) {
    backend.put("lock.bin", ObjectKind::File, &[0u8; 16]);
    let first = client
        .create("lock.bin", FILE_READ_DATA | FILE_WRITE_DATA, OPEN, 0)
        .await;
    let second = client
        .create("lock.bin", FILE_READ_DATA | FILE_WRITE_DATA, OPEN, 0)
        .await;
    assert_eq!(first.status(), status::SUCCESS);
    assert_eq!(second.status(), status::SUCCESS);
    (first.file_id(), second.file_id())
}

#[tokio::test(start_paused = true)]
async fn pending_lock_completes() {
    let (mut client, _harness, backend) = logged_in().await;
    let (holder, waiter) = two_opens(&mut client, &backend).await;
    let taken = client
        .call(
            Command::Lock,
            &lock_body(holder, &[(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)]),
        )
        .await;
    assert_eq!(taken.status(), status::SUCCESS);
    let refused = client
        .call(
            Command::Lock,
            &lock_body(waiter, &[(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)]),
        )
        .await;
    assert_eq!(refused.status(), status::LOCK_NOT_GRANTED);
    let interim = client
        .call(Command::Lock, &lock_body(waiter, &[(0, 8, LOCK_EXCLUSIVE)]))
        .await;
    assert_eq!(interim.status(), status::PENDING);
    assert_ne!(interim.header.flags & FLAG_ASYNC, 0);
    assert_ne!(interim.header.async_id, 0);
    assert!(
        interim.header.credits > 0,
        "the interim response grants credits"
    );
    let header = client.header(Command::Lock, 1);
    let unlock = TestClient::message(&header, &lock_body(holder, &[(0, 8, LOCK_UNLOCK)]));
    client.send_sealed(&unlock).await;
    let mut answers = [
        client.receive().await.expect("answer"),
        client.receive().await.expect("answer"),
    ];
    answers.sort_by_key(|answer| answer.header.message_id);
    let (pending, unlocked) = (&answers[0], &answers[1]);
    assert_eq!(unlocked.header.message_id, header.message_id);
    assert_eq!(unlocked.status(), status::SUCCESS);
    assert_eq!(pending.header.message_id, interim.header.message_id);
    assert_eq!(pending.header.async_id, interim.header.async_id);
    assert_ne!(pending.header.flags & FLAG_ASYNC, 0);
    assert_eq!(
        pending.status(),
        status::SUCCESS,
        "a final response follows the interim"
    );
    assert_eq!(pending.header.credits, 0);
}

#[tokio::test(start_paused = true)]
async fn cancel_ends_pending() {
    let (mut client, _harness, backend) = logged_in().await;
    let (holder, waiter) = two_opens(&mut client, &backend).await;
    let taken = client
        .call(
            Command::Lock,
            &lock_body(holder, &[(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)]),
        )
        .await;
    assert_eq!(taken.status(), status::SUCCESS);
    let interim = client
        .call(Command::Lock, &lock_body(waiter, &[(0, 8, LOCK_EXCLUSIVE)]))
        .await;
    assert_eq!(interim.status(), status::PENDING);
    let cancel = Header {
        command: Command::Cancel.code(),
        flags: FLAG_ASYNC,
        message_id: interim.header.message_id,
        async_id: interim.header.async_id,
        session_id: client.session_id,
        ..Header::default()
    };
    client
        .send_sealed(&TestClient::message(
            &cancel,
            &crate::messages::empty_body(),
        ))
        .await;
    let last = client.receive().await.expect("final response");
    assert_eq!(last.header.message_id, interim.header.message_id);
    assert_eq!(last.header.async_id, interim.header.async_id);
    assert_eq!(last.status(), status::CANCELLED);
    assert_eq!(
        backend.state.lock().cancelled.len(),
        1,
        "the backend hears of it"
    );
    let still = client
        .call(Command::Echo, &crate::messages::empty_body())
        .await;
    assert_eq!(still.status(), status::SUCCESS, "CANCEL consumed no credit");
}

#[tokio::test(start_paused = true)]
async fn plaintext_cancel_ignored() {
    let (mut client, _harness, backend) = logged_in().await;
    let (holder, waiter) = two_opens(&mut client, &backend).await;
    let taken = client
        .call(
            Command::Lock,
            &lock_body(holder, &[(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)]),
        )
        .await;
    assert_eq!(taken.status(), status::SUCCESS);
    let interim = client
        .call(Command::Lock, &lock_body(waiter, &[(0, 8, LOCK_EXCLUSIVE)]))
        .await;
    assert_eq!(interim.status(), status::PENDING);
    let cancel = Header {
        command: Command::Cancel.code(),
        flags: FLAG_ASYNC,
        message_id: interim.header.message_id,
        async_id: interim.header.async_id,
        session_id: client.session_id,
        ..Header::default()
    };
    let message = TestClient::message(&cancel, &crate::messages::empty_body());
    client.send_raw(&message).await;
    let still = client
        .call(Command::Echo, &crate::messages::empty_body())
        .await;
    assert_eq!(still.status(), status::SUCCESS);
    assert!(backend.state.lock().cancelled.is_empty(), "still waiting");
    client.send_sealed(&message).await;
    let last = client.receive().await.expect("final response");
    assert_eq!(last.header.message_id, interim.header.message_id);
    assert_eq!(last.status(), status::CANCELLED);
}

#[tokio::test(start_paused = true)]
async fn disconnect_ends_lock() {
    let (mut client, harness, backend) = logged_in().await;
    let (holder, waiter) = two_opens(&mut client, &backend).await;
    let taken = client
        .call(
            Command::Lock,
            &lock_body(holder, &[(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)]),
        )
        .await;
    assert_eq!(taken.status(), status::SUCCESS);
    let interim = client
        .call(Command::Lock, &lock_body(waiter, &[(0, 8, LOCK_EXCLUSIVE)]))
        .await;
    assert_eq!(interim.status(), status::PENDING);
    drop(client);
    let ended = tokio::time::timeout(Duration::from_secs(60), harness.task).await;
    assert!(ended.is_ok(), "a waiting LOCK does not hold the connection");
    assert!(
        backend.state.lock().handles.is_empty(),
        "the disconnect closes every open"
    );
}

/// Takes the range on `holder`, then sends ECHO and a waiting LOCK on `waiter` as one
/// compound; returns the LOCK's MessageId.
async fn compound_waiter(client: &mut TestClient, holder: FileId, waiter: FileId) -> u64 {
    let taken = client
        .call(
            Command::Lock,
            &lock_body(holder, &[(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)]),
        )
        .await;
    assert_eq!(taken.status(), status::SUCCESS);
    let echo = client.header(Command::Echo, 1);
    let echo = TestClient::message(&echo, &crate::messages::empty_body());
    let header = client.header(Command::Lock, 1);
    let lock = TestClient::message(&header, &lock_body(waiter, &[(0, 8, LOCK_EXCLUSIVE)]));
    client
        .send_sealed(&wire::join_compound(vec![echo, lock]))
        .await;
    header.message_id
}

#[tokio::test(start_paused = true)]
async fn compound_lock_disconnect() {
    let (mut client, harness, backend) = logged_in().await;
    let (holder, waiter) = two_opens(&mut client, &backend).await;
    compound_waiter(&mut client, holder, waiter).await;
    drop(client);
    let ended = tokio::time::timeout(Duration::from_secs(60), harness.task).await;
    assert!(
        ended.is_ok(),
        "a waiting LOCK in a compound does not hold the connection"
    );
    assert!(
        backend.state.lock().handles.is_empty(),
        "the disconnect closes every open"
    );
}

#[tokio::test(start_paused = true)]
async fn compound_lock_cancel() {
    let (mut client, _harness, backend) = logged_in().await;
    let (holder, waiter) = two_opens(&mut client, &backend).await;
    let message_id = compound_waiter(&mut client, holder, waiter).await;
    let cancel = Header {
        command: Command::Cancel.code(),
        message_id,
        session_id: client.session_id,
        ..Header::default()
    };
    client
        .send_sealed(&TestClient::message(
            &cancel,
            &crate::messages::empty_body(),
        ))
        .await;
    let response = client.receive().await.expect("compound response");
    let parts = wire::split_compound(&response.raw).expect("compound splits");
    let statuses: Vec<u32> = parts
        .iter()
        .map(|part| Header::decode(part).expect("header").status)
        .collect();
    assert_eq!(statuses, vec![status::SUCCESS, status::CANCELLED]);
}

/// Runs `command` on a file whose backend call waits. The client gets an interim answer, an ECHO
/// is answered meanwhile, and a CANCEL does not end the work.
async fn slow_change(command: Command) {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("slow", ObjectKind::File, b"data");
    let access = DELETE | FILE_WRITE_DATA;
    let file = client.create("slow", access, OPEN, 0).await.file_id();
    backend.state.lock().gated = Some("slow".to_owned());
    let body = match command {
        Command::Close => close_body(file, 0),
        Command::SetInfo => {
            let target = rename_buffer(false, "moved");
            set_body(INFO_FILE, class::RENAME, file, &target)
        }
        _ => create_body("slow", access, OPEN, 0),
    };
    let answer = tokio::time::timeout(Duration::from_secs(60), client.call(command, &body)).await;
    let interim = answer.unwrap_or_else(|_| panic!("a slow {command:?} gets no interim answer"));
    assert_eq!(interim.status(), status::PENDING);
    let cancel = Header {
        command: Command::Cancel.code(),
        flags: FLAG_ASYNC,
        message_id: interim.header.message_id,
        async_id: interim.header.async_id,
        session_id: client.session_id,
        ..Header::default()
    };
    let empty = crate::messages::empty_body();
    client
        .send_sealed(&TestClient::message(&cancel, &empty))
        .await;
    let echo = client.call(Command::Echo, &empty).await;
    assert_eq!(echo.header.command, Command::Echo.code());
    assert_eq!(echo.status(), status::SUCCESS);
    backend.state.lock().gated = None;
    backend.gate.notify_one();
    let last = client.receive().await.expect("final response");
    assert_eq!(last.header.message_id, interim.header.message_id);
    assert_eq!(
        last.status(),
        status::SUCCESS,
        "{command:?} runs to its end"
    );
}

#[tokio::test(start_paused = true)]
async fn slow_close_waits() {
    slow_change(Command::Close).await;
}

#[tokio::test(start_paused = true)]
async fn slow_rename_waits() {
    slow_change(Command::SetInfo).await;
}

#[tokio::test(start_paused = true)]
async fn slow_create_waits() {
    slow_change(Command::Create).await;
}

/// A change goes on to its end when the interim answer no longer reaches the client.
#[tokio::test(start_paused = true)]
async fn lost_client_finishes() {
    let (mut client, harness, backend) = logged_in().await;
    backend.put("slow", ObjectKind::File, b"data");
    let access = DELETE | FILE_WRITE_DATA;
    let file = client.create("slow", access, OPEN, 0).await.file_id();
    backend.state.lock().gated = Some("slow".to_owned());
    let echo = client.header(Command::Echo, 1);
    let empty = crate::messages::empty_body();
    client
        .send_sealed(&TestClient::message(&echo, &empty))
        .await;
    let rename = client.header(Command::SetInfo, 1);
    let target = rename_buffer(false, "moved");
    let body = set_body(INFO_FILE, class::RENAME, file, &target);
    client
        .send_sealed(&TestClient::message(&rename, &body))
        .await;
    drop(client);
    backend.reached.notified().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    backend.state.lock().gated = None;
    backend.gate.notify_one();
    harness.task.await.expect("connection ends");
    assert_eq!(backend.data("moved"), Some(b"data".to_vec()));
}

/// A client that renames with one compound still gets its other requests answered meanwhile.
#[tokio::test(start_paused = true)]
async fn slow_compound_waits() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("slow", ObjectKind::File, b"data");
    backend.state.lock().gated = Some("slow".to_owned());
    let header = client.header(Command::Create, 1);
    let create = TestClient::message(&header, &create_body("slow", DELETE, OPEN, 0));
    let target = rename_buffer(false, "moved");
    let body = set_body(INFO_FILE, class::RENAME, RELATED_FILE, &target);
    let rename = related(&mut client, Command::SetInfo, &body);
    let close = related(&mut client, Command::Close, &close_body(RELATED_FILE, 0));
    client
        .send_sealed(&wire::join_compound(vec![create, rename, close]))
        .await;
    let empty = crate::messages::empty_body();
    let echo = client.call(Command::Echo, &empty);
    let echo = tokio::time::timeout(Duration::from_secs(60), echo).await;
    let echo = echo.expect("a slow compound leaves the connection free");
    assert_eq!(echo.header.command, Command::Echo.code());
    backend.state.lock().gated = None;
    backend.gate.notify_one();
    let response = client.receive().await.expect("compound response");
    let parts = wire::split_compound(&response.raw).expect("compound splits");
    assert_eq!(parts.len(), 3);
    for part in parts {
        assert_eq!(
            Header::decode(part).expect("header").status,
            status::SUCCESS
        );
    }
    assert_eq!(backend.data("moved"), Some(b"data".to_vec()));
}

#[tokio::test]
async fn revocation_expires_session() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"x");
    let open = client.create("a.txt", FILE_READ_DATA, OPEN, 0).await;
    assert_eq!(open.status(), status::SUCCESS);
    backend.revoke(ACCESS_KEY);
    let response = client.create("a.txt", FILE_READ_DATA, OPEN, 0).await;
    assert_eq!(response.status(), status::NETWORK_SESSION_EXPIRED);
    let response = client
        .call(Command::Read, &read_body(open.file_id(), 0, 1))
        .await;
    assert_eq!(response.status(), status::NETWORK_SESSION_EXPIRED);
    let state = backend.state.lock();
    assert!(
        state.handles.is_empty(),
        "opens of the expired session are closed"
    );
}

#[tokio::test]
async fn job_view_routes() {
    let backend = MockBackend::new();
    let job = Ulid::from(42u128);
    backend
        .state
        .lock()
        .job_views
        .insert(job, ACCESS_KEY.to_owned());
    let (mut client, _harness) = start(backend, SmbConfig::default(), test_limits());
    client.login().await;
    let view = client.connect(&format!("in-{job}")).await;
    assert_eq!(view.status(), status::SUCCESS);
    let share_flags = u32::from_le_bytes(view.body()[4..8].try_into().expect("flags"));
    assert_eq!(share_flags & 0x30, 0x30, "client-side caching is off");
    assert_ne!(share_flags & 0x8000, 0);
    let maximal = u32::from_le_bytes(view.body()[12..16].try_into().expect("access"));
    assert_eq!(maximal & FILE_WRITE_DATA, 0, "a job view is read-only");
    client.tree_id = view.header.tree_id;
    let response = client.create("new.txt", GENERIC_WRITE, 2, 0).await;
    assert_eq!(response.status(), status::ACCESS_DENIED);
    let other = Ulid::from(43u128);
    assert_eq!(
        client.connect(&format!("in-{other}")).await.status(),
        status::ACCESS_DENIED
    );
    for name in ["in-notajob", "IPC$", "Data", "C$"] {
        assert_eq!(
            client.connect(name).await.status(),
            status::BAD_NETWORK_NAME,
            "{name}"
        );
    }
}

#[tokio::test]
async fn logoff_ends_session() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"x");
    assert_eq!(
        client
            .create("a.txt", FILE_READ_DATA, OPEN, 0)
            .await
            .status(),
        status::SUCCESS
    );
    let response = client
        .call(Command::Logoff, &crate::messages::empty_body())
        .await;
    assert_eq!(response.status(), status::SUCCESS);
    assert!(backend.state.lock().handles.is_empty());
    let header = client.header(Command::Echo, 1);
    client
        .send_sealed(&TestClient::message(
            &header,
            &crate::messages::empty_body(),
        ))
        .await;
    assert_closed(&mut client).await;
}

// An expired session still takes an encrypted LOGOFF, which removes it from the connection.
#[tokio::test]
async fn expired_logoff_served() {
    let (mut client, _harness, backend) = logged_in().await;
    backend.revoke(ACCESS_KEY);
    let response = client.create("a.txt", FILE_READ_DATA, OPEN, 0).await;
    assert_eq!(response.status(), status::NETWORK_SESSION_EXPIRED);
    let empty = crate::messages::empty_body();
    let logoff = client.call(Command::Logoff, &empty).await;
    assert_eq!(logoff.status(), status::SUCCESS);
    let header = client.header(Command::Echo, 1);
    let echo = TestClient::message(&header, &empty);
    client.send_sealed(&echo).await;
    assert_closed(&mut client).await;
}

async fn tcp_negotiate(address: SocketAddr) -> tokio::net::TcpStream {
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    let header = Header {
        command: Command::Negotiate.code(),
        credits: 1,
        ..Header::default()
    };
    let message = TestClient::message(&header, &negotiate_request(&[0x0311], &default_contexts()));
    stream
        .write_all(&wire::frame(&message).expect("frame"))
        .await
        .expect("send");
    let reply = wire::read_frame(&mut stream, wire::TRANSPORT_LIMIT)
        .await
        .expect("frame")
        .expect("response");
    assert_eq!(
        Header::decode(&reply).expect("header").status,
        status::SUCCESS
    );
    stream
}

#[tokio::test]
async fn handle_drains_gracefully() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let server =
        SmbServer::new(MockBackend::new(), test_limits(), SmbConfig::default()).expect("server");
    let shutdown = CancellationToken::new();
    let (address, mut handle) = server
        .run_with_listener(listener, shutdown.clone())
        .expect("run");
    let mut stream = tcp_negotiate(address).await;
    assert!(!handle.is_finished());
    shutdown.cancel();
    handle.wait_until_released().await;
    assert!(handle.is_finished());
    assert_eq!(handle.connection_count(), 0);
    let closed = wire::read_frame(&mut stream, wire::TRANSPORT_LIMIT).await;
    assert!(
        matches!(closed, Ok(None) | Err(_)),
        "the server closed the socket"
    );
}

#[tokio::test]
async fn handle_aborts() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let server =
        SmbServer::new(MockBackend::new(), test_limits(), SmbConfig::default()).expect("server");
    let (address, mut handle) = server
        .run_with_listener(listener, CancellationToken::new())
        .expect("run");
    let _stream = tcp_negotiate(address).await;
    handle.abort();
    assert_eq!(handle.exit("SMB").await, "SMB server aborted");
    handle.wait_until_released().await;
    assert!(handle.is_finished());
}

#[tokio::test]
async fn shutdown_closes_opens() {
    let (mut client, harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"x");
    let open = client.create("a.txt", FILE_READ_DATA, OPEN, 0).await;
    assert_eq!(open.status(), status::SUCCESS);
    harness.shutdown.cancel();
    harness.task.await.expect("connection task ends");
    assert!(
        backend.state.lock().handles.is_empty(),
        "graceful shutdown closes opens"
    );
    assert_closed(&mut client).await;
}

#[tokio::test]
async fn abort_stops_connection() {
    let (mut client, harness, backend) = logged_in().await;
    backend.put("a.txt", ObjectKind::File, b"x");
    let open = client.create("a.txt", FILE_READ_DATA, OPEN, 0).await;
    assert_eq!(open.status(), status::SUCCESS);
    harness.abort.cancel();
    harness.task.await.expect("connection task ends");
    assert_eq!(backend.state.lock().handles.len(), 1, "abort skips cleanup");
    assert_closed(&mut client).await;
}

#[tokio::test]
async fn tunnel_serves_streams() {
    let server =
        SmbServer::new(MockBackend::new(), test_limits(), SmbConfig::default()).expect("server");
    let shutdown = CancellationToken::new();
    let (tunnel, mut handle) = server.into_tunnel(shutdown.clone());
    assert!(!handle.is_finished(), "tunnel-only handle stays alive");

    let (mut client, server_side) = tokio::io::duplex(64 * 1024);
    let _task = tunnel
        .try_serve(server_side, IpAddr::from([127, 0, 0, 1]), false)
        .expect("admit");
    let header = Header {
        command: Command::Negotiate.code(),
        credits: 1,
        ..Header::default()
    };
    let message = TestClient::message(&header, &negotiate_request(&[0x0311], &default_contexts()));
    client
        .write_all(&wire::frame(&message).expect("frame"))
        .await
        .expect("send");
    let reply = wire::read_frame(&mut client, wire::TRANSPORT_LIMIT)
        .await
        .expect("frame")
        .expect("response");
    assert_eq!(
        Header::decode(&reply).expect("header").status,
        status::SUCCESS
    );

    shutdown.cancel();
    let stopped = tunnel.try_serve(
        tokio::io::duplex(1024).1,
        IpAddr::from([127, 0, 0, 1]),
        false,
    );
    assert_eq!(stopped.unwrap_err(), TunnelError::Stopped);
    handle.wait_until_released().await;
    assert!(handle.is_finished());
    assert_eq!(handle.connection_count(), 0);
}

#[tokio::test]
async fn tunnel_read_only() {
    let backend = MockBackend::new();
    let server = SmbServer::new(backend, test_limits(), SmbConfig::default()).expect("server");
    let shutdown = CancellationToken::new();
    let (tunnel, mut handle) = server.into_tunnel(shutdown.clone());

    let (client_side, server_side) = tokio::io::duplex(1 << 20);
    let _task = tunnel
        .try_serve(server_side, IpAddr::from([127, 0, 0, 1]), true)
        .expect("admit");

    let mut client = TestClient::new(client_side);
    client.login().await;
    let create = client
        .create("blocked.txt", crate::access::FILE_WRITE_DATA, 2, 0x0040)
        .await;
    assert_eq!(create.status(), status::ACCESS_DENIED);

    drop(client);
    shutdown.cancel();
    handle.wait_until_released().await;
}

// A client that lost its network logs in on a new connection and names its old session. That
// session ends with its locks before the login is answered; another user's login ends nothing.
#[tokio::test]
async fn previous_session_ends() {
    let backend = MockBackend::new();
    backend.put("a.txt", ObjectKind::File, b"x");
    let other = (principal(2), SECRET.to_owned());
    let known = "AKIA-other".to_owned();
    backend.state.lock().credentials.insert(known, other);
    let server =
        SmbServer::new(backend.clone(), test_limits(), SmbConfig::default()).expect("server");
    let (tunnel, _handle) = server.into_tunnel(CancellationToken::new());
    let connect = || {
        let (client, server_side) = tokio::io::duplex(1 << 20);
        let peer = IpAddr::from([127, 0, 0, 1]);
        let task = tunnel.try_serve(server_side, peer, false).expect("admit");
        (TestClient::new(client), task)
    };
    let range = [(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)];
    let (mut lost, ended) = connect();
    lost.login().await;
    let held = lost.create("a.txt", FILE_WRITE_DATA, OPEN, 0).await;
    let body = lock_body(held.file_id(), &range);
    let taken = lost.call(Command::Lock, &body).await;
    assert_eq!(taken.status(), status::SUCCESS);

    let (mut stranger, _task) = connect();
    stranger.previous_session = lost.session_id;
    stranger.negotiate().await;
    let login = stranger.setup("AKIA-other", SECRET, Wrapping::Spnego).await;
    assert_eq!(login.status(), status::SUCCESS);
    assert_eq!(backend.state.lock().handles.len(), 1, "the open stays");

    let (mut back, _task) = connect();
    back.previous_session = lost.session_id;
    back.login().await;
    let open = back.create("a.txt", FILE_WRITE_DATA, OPEN, 0).await;
    let body = lock_body(open.file_id(), &range);
    let taken = back.call(Command::Lock, &body).await;
    assert_eq!(taken.status(), status::SUCCESS, "the old lock is gone");
    ended.await.expect("the old connection ends");
}

// A lock the old session still waits for ends with it, also when another session holds the range
// on the same connection. Else the closed file would take the range later.
#[tokio::test(start_paused = true)]
async fn previous_lock_ends() {
    let backend = MockBackend::new();
    backend.put("a.txt", ObjectKind::File, b"x");
    let server =
        SmbServer::new(backend.clone(), test_limits(), SmbConfig::default()).expect("server");
    let (tunnel, _handle) = server.into_tunnel(CancellationToken::new());
    let connect = || {
        let (client, server_side) = tokio::io::duplex(1 << 20);
        let peer = IpAddr::from([127, 0, 0, 1]);
        let task = tunnel.try_serve(server_side, peer, false).expect("admit");
        (TestClient::new(client), task)
    };
    let (mut lost, _task) = connect();
    lost.login().await;
    let held = lost.create("a.txt", FILE_WRITE_DATA, OPEN, 0).await;
    let body = lock_body(held.file_id(), &[(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)]);
    let taken = lost.call(Command::Lock, &body).await;
    assert_eq!(taken.status(), status::SUCCESS);

    lost.session_id = 0;
    let login = lost.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
    assert_eq!(login.status(), status::SUCCESS);
    lost.tree_id = lost.connect(BUCKET).await.header.tree_id;
    let open = lost.create("a.txt", FILE_WRITE_DATA, OPEN, 0).await;
    let body = lock_body(open.file_id(), &[(0, 8, LOCK_EXCLUSIVE)]);
    let interim = lost.call(Command::Lock, &body).await;
    assert_eq!(interim.status(), status::PENDING);

    let (mut back, _task) = connect();
    back.previous_session = lost.session_id;
    back.login().await;
    let answer = tokio::time::timeout(Duration::from_secs(60), lost.receive()).await;
    let answer = answer.expect("the waiting LOCK ends").expect("answer");
    assert_eq!(answer.status(), status::CANCELLED);
}

/// The kernel timer on the server's socket to `client`: its kind, 0 for none and 2 for the
/// keepalive, and the hundredths of a second left.
#[cfg(target_os = "linux")]
fn socket_timer(server: SocketAddr, client: SocketAddr) -> (u8, u64) {
    let (local, remote) = (server.port(), client.port());
    let (local, remote) = (format!(":{local:04X}"), format!(":{remote:04X}"));
    loop {
        let table = std::fs::read_to_string("/proc/net/tcp").expect("socket table");
        let timer = table.lines().find_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let found = fields[1].ends_with(&local) && fields[2].ends_with(&remote);
            found.then(|| fields[5].split_once(':'))?
        });
        // Kind 1 is an answer the client has not acknowledged yet.
        if let Some((kind, left)) = timer.filter(|(kind, _)| *kind != "01") {
            let kind = kind.parse().expect("timer kind");
            return (kind, u64::from_str_radix(left, 16).expect("timer"));
        }
        std::thread::yield_now();
    }
}

// A client that vanishes sends no end of stream, so the kernel probes each quiet connection.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn quiet_peer_probed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let server =
        SmbServer::new(MockBackend::new(), test_limits(), SmbConfig::default()).expect("server");
    let (address, _handle) = server
        .run_with_listener(listener, CancellationToken::new())
        .expect("run");
    let stream = tcp_negotiate(address).await;
    let (kind, left) = socket_timer(address, stream.local_addr().expect("address"));
    assert_eq!(kind, 2, "the keepalive timer runs");
    assert!(left <= 6_000, "the first probe comes within a minute");
}

// A session still in its handshake names no usable session: CREATE on it is refused before
// dispatch, where the handler would answer ACCESS_DENIED for an unfinished session.
#[tokio::test]
async fn handshake_session_unusable() {
    let backend = MockBackend::new();
    let (mut client, _harness) = start(backend.clone(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let setup = client
        .plain(Command::SessionSetup, &setup_body(&ntlm_negotiate()))
        .await;
    assert_eq!(setup.status(), status::MORE_PROCESSING);
    client.session_id = setup.header.session_id;
    let create = create_body("a.txt", GENERIC_WRITE, 2, 0);
    let refused = client.plain(Command::Create, &create).await;
    assert_eq!(refused.status(), status::USER_SESSION_DELETED);
    let state = backend.state.lock();
    assert!(state.calls.is_empty() && state.handles.is_empty());
}

/// A body built for `code`: a raw NTLM NEGOTIATE or `noise` for SESSION_SETUP, a valid
/// request for the commands with a builder and `noise` otherwise.
fn early_body(code: u16, noise: &[u8]) -> Vec<u8> {
    let file = FileId {
        persistent: 1,
        volatile: 1,
    };
    match Command::from_code(code) {
        Some(Command::SessionSetup) if noise.len() % 2 == 0 => setup_body(&ntlm_negotiate()),
        Some(Command::SessionSetup) => setup_body(noise),
        Some(Command::TreeConnect) => connect_body(&utf16_bytes("\\\\server\\data")),
        Some(Command::Create) => create_body("a.txt", GENERIC_WRITE, 2, 0),
        Some(Command::Close) => close_body(file, 0),
        Some(Command::Read) => read_body(file, 0, 16),
        Some(Command::Write) => write_body(file, 0, noise),
        Some(Command::Lock) => lock_body(file, &[(0, 1, LOCK_EXCLUSIVE)]),
        Some(Command::Echo | Command::Logoff | Command::TreeDisconnect) => {
            crate::messages::empty_body()
        }
        _ => noise.to_vec(),
    }
}

// Before a session setup completes, no plaintext request reaches a command handler: ECHO
// without a session answers, SESSION_SETUP never succeeds and all else is refused.
#[test]
fn early_requests_refused() {
    let runtime = runtime();
    let codes: Vec<u16> = (0x01..=0x13).filter(|code| *code != 0x0C).collect();
    let request = (
        prop::sample::select(codes),
        any::<Index>(),
        vec(any::<u8>(), 0..48),
    );
    let mut runner = TestRunner::new(seeded(48));
    let outcome = runner.run(&vec(request, 1..8), |requests| {
        runtime.block_on(async {
            let backend = MockBackend::new();
            let (mut client, _harness) =
                start(backend.clone(), SmbConfig::default(), test_limits());
            client.negotiate().await;
            let mut handshake = 0;
            for (code, session, noise) in requests {
                let mut header = client.header(Command::Echo, 1);
                header.command = code;
                header.session_id = [0, handshake, 0x5151][session.index(3)];
                let message = TestClient::message(&header, &early_body(code, &noise));
                client.send_raw(&message).await;
                let response = client.receive().await.expect("the connection stays open");
                let answer = response.status();
                match Command::from_code(code) {
                    Some(Command::Echo) if header.session_id == 0 => {
                        prop_assert_eq!(answer, status::SUCCESS);
                    }
                    Some(Command::SessionSetup) => {
                        prop_assert_ne!(answer, status::SUCCESS);
                        if answer == status::MORE_PROCESSING {
                            handshake = response.header.session_id;
                        }
                    }
                    _ => prop_assert_eq!(answer, status::USER_SESSION_DELETED),
                }
            }
            let state = backend.state.lock();
            prop_assert!(state.calls.is_empty() && state.handles.is_empty());
            Ok::<(), TestCaseError>(())
        })
    });
    if let Err(error) = outcome {
        panic!("{error}");
    }
}

// Arbitrary negotiate contexts, well formed or not, get an answer: success, or a refusal
// sent before the connection closes.
#[test]
fn negotiate_contexts_answered() {
    let runtime = runtime();
    let kinds = vec![0x0001u16, 0x0002, 0x0003, 0x0008, 0x0100];
    let item = (
        prop::sample::select(kinds),
        vec(any::<u16>(), 0..6),
        any::<bool>(),
    );
    let mut runner = TestRunner::new(seeded(64));
    let outcome = runner.run(&vec(item, 0..5), |items| {
        let contexts: Vec<(u16, Vec<u8>)> = items
            .into_iter()
            .map(|(kind, values, listed)| {
                if listed {
                    list_context(kind, &values)
                } else {
                    (
                        kind,
                        values
                            .iter()
                            .flat_map(|value| value.to_le_bytes())
                            .collect(),
                    )
                }
            })
            .collect();
        runtime.block_on(async {
            let (mut client, _harness) =
                start(MockBackend::new(), SmbConfig::default(), test_limits());
            let response = client.negotiate_with(&[0x0311], &contexts).await;
            let answer = response.expect("an answer before any close").status();
            let known = [
                status::SUCCESS,
                status::NOT_SUPPORTED,
                status::INVALID_PARAMETER,
            ];
            prop_assert!(known.contains(&answer), "status {:#x}", answer);
            Ok::<(), TestCaseError>(())
        })
    });
    if let Err(error) = outcome {
        panic!("{error}");
    }
}

// A connection holds at most HANDSHAKE_LIMIT unfinished session setups: one more is refused
// with INSUFFICIENT_RESOURCES, and a finished or failed setup frees its slot.
#[tokio::test]
async fn handshakes_capped() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let first_leg = setup_body(&ntlm_negotiate());
    let mut unfinished = Vec::new();
    for _ in 1..crate::handshake::HANDSHAKE_LIMIT {
        let response = client.plain(Command::SessionSetup, &first_leg).await;
        assert_eq!(response.status(), status::MORE_PROCESSING);
        unfinished.push(response.header.session_id);
    }
    client.session_id = 0;
    let login = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
    assert_eq!(
        login.status(),
        status::SUCCESS,
        "the last free slot logs in"
    );
    client.session_id = 0;
    let last = client.plain(Command::SessionSetup, &first_leg).await;
    assert_eq!(
        last.status(),
        status::MORE_PROCESSING,
        "a login frees its slot"
    );
    unfinished.push(last.header.session_id);
    let refused = client.plain(Command::SessionSetup, &first_leg).await;
    assert_eq!(refused.status(), status::INSUFFICIENT_RESOURCES);
    client.session_id = unfinished[0];
    let failed = client
        .plain(Command::SessionSetup, &setup_body(b"not a token"))
        .await;
    assert_eq!(failed.status(), status::LOGON_FAILURE);
    client.session_id = 0;
    let freed = client.plain(Command::SessionSetup, &first_leg).await;
    assert_eq!(
        freed.status(),
        status::MORE_PROCESSING,
        "a failed setup frees its slot"
    );
}

// A connection holds SESSION_LIMIT sessions: one more setup is refused with
// INSUFFICIENT_RESOURCES, and a LOGOFF makes room again.
#[tokio::test]
async fn sessions_capped() {
    let limit = crate::handshake::SESSION_LIMIT;
    // Every login charges one handshake, far above the default burst.
    let limits = tight_limits(2 * limit as u32);
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), limits);
    client.negotiate().await;
    for _ in 0..limit {
        client.session_id = 0;
        let login = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
        assert_eq!(login.status(), status::SUCCESS);
    }
    let last = client.session_id;
    client.session_id = 0;
    let refused = client
        .plain(Command::SessionSetup, &setup_body(&ntlm_negotiate()))
        .await;
    assert_eq!(refused.status(), status::INSUFFICIENT_RESOURCES);
    client.session_id = last;
    let empty = crate::messages::empty_body();
    let logoff = client.call(Command::Logoff, &empty).await;
    assert_eq!(logoff.status(), status::SUCCESS);
    client.session_id = 0;
    let login = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
    assert_eq!(login.status(), status::SUCCESS, "a logoff frees its place");
}

// At SESSION_LIMIT a login takes the place of an expired session that owes no answer. One with a
// waiting LOCK keeps its keys and refuses LOGOFF until answered, and other sessions keep working.
#[tokio::test(start_paused = true)]
async fn expired_sessions_reclaimed() {
    let limit = crate::handshake::SESSION_LIMIT;
    let other = "AKIA-other";
    let backend = MockBackend::new();
    let account = (principal(2), SECRET.to_owned());
    backend
        .state
        .lock()
        .credentials
        .insert(other.to_owned(), account);
    let limits = tight_limits(2 * limit as u32);
    let (mut client, _harness) = start(backend.clone(), SmbConfig::default(), limits);
    client.negotiate().await;
    let login = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
    assert_eq!(login.status(), status::SUCCESS);
    let tree = client.connect(BUCKET).await;
    client.tree_id = tree.header.tree_id;
    let (holder, waiter) = two_opens(&mut client, &backend).await;
    let body = lock_body(holder, &[(0, 8, LOCK_EXCLUSIVE | LOCK_IMMEDIATE)]);
    let taken = client.call(Command::Lock, &body).await;
    assert_eq!(taken.status(), status::SUCCESS);
    let body = lock_body(waiter, &[(0, 8, LOCK_EXCLUSIVE)]);
    let interim = client.call(Command::Lock, &body).await;
    assert_eq!(interim.status(), status::PENDING);
    let waiting = (client.session_id, client.keys.take());
    client.session_id = 0;
    let login = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
    assert_eq!(login.status(), status::SUCCESS);
    let quiet = (client.session_id, client.keys.take());
    for _ in 2..limit {
        client.session_id = 0;
        let login = client.setup(other, SECRET, Wrapping::Spnego).await;
        assert_eq!(login.status(), status::SUCCESS);
    }
    let live = (client.session_id, client.keys.take());
    // A failed close keeps the held range, so the waiting LOCK outlives the expiry.
    backend.state.lock().fail_close = true;
    backend.revoke(ACCESS_KEY);
    (client.session_id, client.keys) = quiet;
    let expired = client.connect(BUCKET).await;
    assert_eq!(expired.status(), status::NETWORK_SESSION_EXPIRED);
    (client.session_id, client.keys) = waiting;
    let expired = client.connect(BUCKET).await;
    assert_eq!(expired.status(), status::NETWORK_SESSION_EXPIRED);
    let waiting = (client.session_id, client.keys.take());
    client.session_id = 0;
    let login = client.setup(other, SECRET, Wrapping::Spnego).await;
    assert_eq!(
        login.status(),
        status::SUCCESS,
        "the quiet expired session gave its place"
    );
    client.session_id = 0;
    let first_leg = setup_body(&ntlm_negotiate());
    let refused = client.plain(Command::SessionSetup, &first_leg).await;
    assert_eq!(refused.status(), status::INSUFFICIENT_RESOURCES);
    (client.session_id, client.keys) = waiting;
    let logoff = client
        .call(Command::Logoff, &crate::messages::empty_body())
        .await;
    assert_eq!(
        logoff.status(),
        status::NETWORK_SESSION_EXPIRED,
        "the LOCK still waits for these keys"
    );
    let waiting = (client.session_id, client.keys.take());
    (client.session_id, client.keys) = live;
    let tree = client.connect(BUCKET).await;
    assert_eq!(tree.status(), status::SUCCESS, "another session works on");
    let live = (client.session_id, client.keys.take());
    (client.session_id, client.keys) = waiting;
    let cancel = Header {
        command: Command::Cancel.code(),
        flags: FLAG_ASYNC,
        message_id: interim.header.message_id,
        async_id: interim.header.async_id,
        session_id: client.session_id,
        ..Header::default()
    };
    let message = TestClient::message(&cancel, &crate::messages::empty_body());
    client.send_sealed(&message).await;
    let answer = client.receive().await.expect("final response");
    assert_eq!(
        answer.status(),
        status::CANCELLED,
        "sealed with the keys of the expired session"
    );
    client.session_id = 0;
    let login = client.setup(other, SECRET, Wrapping::Spnego).await;
    assert_eq!(
        login.status(),
        status::SUCCESS,
        "an answered expired session gives its place"
    );
    (client.session_id, client.keys) = live;
    let tree = client.connect(BUCKET).await;
    assert_eq!(tree.status(), status::SUCCESS, "the connection stays open");
}

// A client that sets up sessions and logs them off in any order, as a multiuser mount does for
// its users, is served on every step while it holds fewer than SESSION_LIMIT sessions.
#[test]
fn setups_served() {
    let runtime = runtime();
    let mut runner = TestRunner::new(seeded(8));
    let outcome = runner.run(&vec(any::<Option<Index>>(), 1..24), |steps| {
        runtime.block_on(async {
            let (mut client, _harness) =
                start(MockBackend::new(), SmbConfig::default(), tight_limits(64));
            client.negotiate().await;
            let mut held = Vec::new();
            for step in steps {
                match step {
                    Some(pick) if !held.is_empty() => {
                        let (session_id, keys) = held.swap_remove(pick.index(held.len()));
                        client.session_id = session_id;
                        client.keys = keys;
                        let empty = crate::messages::empty_body();
                        let answer = client.call(Command::Logoff, &empty).await;
                        prop_assert_eq!(answer.status(), status::SUCCESS);
                    }
                    _ => {
                        client.session_id = 0;
                        let answer = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
                        prop_assert_eq!(answer.status(), status::SUCCESS);
                        held.push((client.session_id, client.keys.take()));
                    }
                }
            }
            Ok::<(), TestCaseError>(())
        })
    });
    if let Err(error) = outcome {
        panic!("{error}");
    }
}

// An unfinished session setup outlives HANDSHAKE_DEADLINE on a quiet connection and expires once
// a new setup needs a slot: the slot frees, and a later leg on it finds no session.
#[tokio::test(start_paused = true)]
async fn handshakes_expire() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let first_leg = setup_body(&ntlm_negotiate());
    let mut unfinished = Vec::new();
    for _ in 0..crate::handshake::HANDSHAKE_LIMIT {
        let response = client.plain(Command::SessionSetup, &first_leg).await;
        assert_eq!(response.status(), status::MORE_PROCESSING);
        unfinished.push(response.header.session_id);
    }
    let refused = client.plain(Command::SessionSetup, &first_leg).await;
    assert_eq!(refused.status(), status::INSUFFICIENT_RESOURCES);
    tokio::time::advance(crate::handshake::HANDSHAKE_DEADLINE).await;
    // The setup still exists, so a NEGOTIATE where AUTHENTICATE belongs is a failed logon.
    client.session_id = unfinished[1];
    let slow = client.plain(Command::SessionSetup, &first_leg).await;
    assert_eq!(slow.status(), status::LOGON_FAILURE);
    client.session_id = 0;
    let fresh = client.plain(Command::SessionSetup, &first_leg).await;
    assert_eq!(fresh.status(), status::MORE_PROCESSING);
    client.session_id = unfinished[0];
    let late = client.plain(Command::SessionSetup, &first_leg).await;
    assert_eq!(late.status(), status::USER_SESSION_DELETED);
}

// Before its first login a connection takes frames of PRELOGIN_FRAME bytes at most: a padded
// first leg of exactly that size is answered, and one byte more closes the connection.
#[tokio::test]
async fn prelogin_frames_bounded() {
    let (mut client, _harness) = start(MockBackend::new(), SmbConfig::default(), test_limits());
    client.negotiate().await;
    let mut body = setup_body(&ntlm_negotiate());
    body.resize(PRELOGIN_FRAME - HEADER_SIZE, 0);
    let at = client.plain(Command::SessionSetup, &body).await;
    assert_eq!(at.status(), status::MORE_PROCESSING);
    body.push(0);
    let header = client.header(Command::SessionSetup, 1);
    client.send_raw(&TestClient::message(&header, &body)).await;
    assert_closed(&mut client).await;
}

/// One step of a client that runs session setups on one connection.
#[derive(Clone, Debug)]
enum Leg {
    /// A first leg whose setup is then left unfinished.
    Abandon,
    /// A failing second leg for the oldest unfinished setup.
    Fail,
    Login,
    /// LOGOFF of the session the client logged in last.
    Logoff,
}

// Over any order of setup legs a first leg is admitted only below HANDSHAKE_LIMIT unfinished
// setups, and a client that runs one setup at a time is never refused. Abandoned setups are
// weighted and sequences long, so most mixed cases reach the refusal.
#[test]
fn handshake_slots_bounded() {
    let runtime = runtime();
    let any_leg = prop_oneof![
        6 => Just(Leg::Abandon),
        1 => Just(Leg::Fail),
        1 => Just(Leg::Login),
        1 => Just(Leg::Logoff),
    ];
    let behaved = prop_oneof![Just(Leg::Login), Just(Leg::Logoff)];
    let sequences = prop_oneof![vec(any_leg, 32..64), vec(behaved, 1..10)];
    let mut runner = TestRunner::new(seeded(24));
    let outcome = runner.run(&sequences, |legs| {
        runtime.block_on(async {
            let limit = crate::handshake::HANDSHAKE_LIMIT;
            // Up to 64 first legs are charged, above the default handshake burst.
            let (mut client, _harness) =
                start(MockBackend::new(), SmbConfig::default(), tight_limits(128));
            client.negotiate().await;
            let first_leg = setup_body(&ntlm_negotiate());
            let mut unfinished = Vec::new();
            let mut current = None;
            for leg in legs {
                match leg {
                    Leg::Abandon => {
                        client.session_id = 0;
                        let answer = client.plain(Command::SessionSetup, &first_leg).await;
                        if unfinished.len() < limit {
                            prop_assert_eq!(answer.status(), status::MORE_PROCESSING);
                            unfinished.push(answer.header.session_id);
                        } else {
                            prop_assert_eq!(answer.status(), status::INSUFFICIENT_RESOURCES);
                        }
                    }
                    Leg::Fail if !unfinished.is_empty() => {
                        client.session_id = unfinished.remove(0);
                        let wrong = setup_body(b"wrong");
                        let answer = client.plain(Command::SessionSetup, &wrong).await;
                        prop_assert_eq!(answer.status(), status::LOGON_FAILURE);
                    }
                    Leg::Login => {
                        client.session_id = 0;
                        let answer = client.setup(ACCESS_KEY, SECRET, Wrapping::Spnego).await;
                        if unfinished.len() < limit {
                            prop_assert_eq!(answer.status(), status::SUCCESS);
                            current = Some(client.session_id);
                        } else {
                            prop_assert_eq!(answer.status(), status::INSUFFICIENT_RESOURCES);
                        }
                    }
                    Leg::Logoff => {
                        if let Some(session_id) = current.take() {
                            client.session_id = session_id;
                            let empty = crate::messages::empty_body();
                            let answer = client.call(Command::Logoff, &empty).await;
                            prop_assert_eq!(answer.status(), status::SUCCESS);
                        }
                    }
                    Leg::Fail => {}
                }
            }
            Ok::<(), TestCaseError>(())
        })
    });
    if let Err(error) = outcome {
        panic!("{error}");
    }
}
