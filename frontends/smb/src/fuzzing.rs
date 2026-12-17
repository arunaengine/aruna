//! Entry points of the SMB fuzz targets: each runs the server's own decoders on untrusted bytes
//! and checks what an accepted input must satisfy. Built only under `cfg(fuzzing)`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use futures_util::FutureExt;
use zeroize::Zeroizing;

use crate::crypto::{Cipher, Sealer, Signing, sign, unseal, verify};
use crate::messages::{self, CreateRequest};
use crate::ntlm::{
    Challenge, KEY_EXCHANGE, MicPolicy, REQUIRED, SIGNATURE, TargetNames, av_pairs,
    parse_authenticate,
};
use crate::path::parse_path;
use crate::rename::parse_rename;
use crate::spnego::{ClientToken, NTLMSSP_OID, encode_response, parse_client};
use crate::wire::{
    self, Command, FLAG_ASYNC, HEADER_SIZE, Header, TRANSFORM_SIZE, TRANSPORT_LIMIT,
    TransformHeader, utf16_bytes, utf16_text,
};

/// The server challenge of every fixed NTLM challenge.
const SERVER_CHALLENGE: [u8; 8] = [7; 8];
/// Every byte of the transform and signing keys; the transform seeds are sealed with it.
const KEY_BYTE: u8 = 9;
/// FileRenameInformation holds 20 fixed bytes before the name.
const RENAME_PREFIX: usize = 20;

/// Decodes one 64-byte header; an accepted header re-encodes to the same bytes.
pub fn header(bytes: &[u8]) {
    let Ok(decoded) = Header::decode(bytes) else {
        return;
    };
    let mut encoded = Vec::with_capacity(HEADER_SIZE);
    decoded.encode(&mut encoded);
    let mut expected = bytes[..HEADER_SIZE].to_vec();
    // The sync form has four reserved bytes that decoding skips and encoding writes as zero.
    if decoded.flags & FLAG_ASYNC == 0 {
        expected[32..36].fill(0);
    }
    assert_eq!(encoded, expected, "an accepted header is not canonical");
}

/// Reads one direct TCP frame and splits its compound; both re-encode to the input bytes,
/// and every element is decoded as a header and a request.
pub fn frame(bytes: &[u8]) {
    let mut stream = bytes;
    let read = wire::read_frame(&mut stream, TRANSPORT_LIMIT)
        .now_or_never()
        .expect("reading from memory never waits");
    let Ok(Some(message)) = read else {
        return;
    };
    let framed = wire::frame(&message).expect("an accepted frame fits the transport");
    bounded(framed.len(), bytes.len());
    assert_eq!(
        framed.as_slice(),
        &bytes[..framed.len()],
        "an accepted frame is not canonical"
    );
    let Ok(elements) = wire::split_compound(&message) else {
        return;
    };
    assert_eq!(elements.concat(), message, "compound splitting lost bytes");
    let owned = elements.iter().map(|element| element.to_vec()).collect();
    assert_eq!(
        wire::join_compound(owned),
        message,
        "a split compound does not join back"
    );
    for element in elements {
        header(element);
        request(element);
    }
}

/// Decodes one request with the parser its header command selects, then the names, paths,
/// rename targets and security tokens inside it.
pub fn request(message: &[u8]) {
    let Ok(decoded) = Header::decode(message) else {
        return;
    };
    let size = message.len();
    match Command::from_code(decoded.command) {
        Some(Command::Negotiate) => {
            if let Ok(request) = messages::parse_negotiate(message) {
                bounded(2 * request.dialects.len(), size);
                let contexts = request.contexts.iter();
                bounded(contexts.map(|item| 8 + item.data.len()).sum(), size);
            }
        }
        Some(Command::SessionSetup) => {
            if let Ok(request) = messages::parse_setup(message) {
                bounded(request.security.len(), size);
                spnego(&request.security);
            }
        }
        Some(Command::Logoff | Command::TreeDisconnect | Command::Echo) => {
            let _ = messages::parse_empty(message);
        }
        Some(Command::TreeConnect) => {
            if let Ok(request) = messages::parse_tree(message) {
                bounded(request.path.len(), size);
                let _ = text_of(&request.path);
            }
        }
        Some(Command::Create) => {
            if let Ok(request) = messages::parse_create(message) {
                check_create(&request, size);
            }
        }
        Some(Command::Close) => {
            let _ = messages::parse_close(message);
        }
        Some(Command::Flush) => {
            let _ = messages::parse_flush(message);
        }
        Some(Command::Read) => {
            let _ = messages::parse_read(message);
        }
        Some(Command::Write) => {
            if let Ok(request) = messages::parse_write(message) {
                bounded(request.data.len(), size);
            }
        }
        Some(Command::Lock) => {
            if let Ok(request) = messages::parse_lock(message) {
                bounded(24 * request.locks.len(), size);
            }
        }
        Some(Command::Ioctl) => {
            if let Ok(request) = messages::parse_ioctl(message) {
                bounded(request.input.len(), size);
            }
        }
        Some(Command::QueryDirectory) => {
            if let Ok(request) = messages::parse_directory(message) {
                bounded(request.pattern.len(), size);
                let _ = text_of(&request.pattern);
            }
        }
        Some(Command::QueryInfo) => {
            let _ = messages::parse_query(message);
        }
        Some(Command::SetInfo) => {
            if let Ok(request) = messages::parse_set(message) {
                bounded(request.buffer.len(), size);
                check_rename(&request.buffer);
            }
        }
        Some(Command::Cancel | Command::ChangeNotify | Command::OplockBreak) | None => {}
    }
}

/// Answers the input as a NEGOTIATE and decodes it as an AUTHENTICATE, which must then
/// verify without a panic and succeed under a required MIC only with a MIC present.
pub fn ntlm(bytes: &[u8]) {
    let names = TargetNames {
        domain: "ARUNA".to_owned(),
        computer: "FUZZ".to_owned(),
    };
    if let Ok(challenge) = Challenge::answer(bytes, SERVER_CHALLENGE, 1, &names) {
        assert!(
            challenge.message().starts_with(SIGNATURE),
            "a challenge lost its signature"
        );
    }
    if let Ok(pairs) = av_pairs(bytes) {
        for (_, value) in pairs {
            bounded(value.len(), bytes.len());
        }
    }
    let Ok(auth) = parse_authenticate(bytes) else {
        return;
    };
    for name in [&auth.user, &auth.domain, &auth.workstation] {
        bounded(2 * name.encode_utf16().count(), bytes.len());
    }
    let challenge = Challenge::answer(&negotiate_message(), SERVER_CHALLENGE, 1, &names)
        .expect("the fixed NEGOTIATE is accepted");
    for policy in [MicPolicy::Require, MicPolicy::AllowMissing] {
        if let Ok(verified) = challenge.verify(&auth, "fuzz secret", policy) {
            assert!(
                verified.mic_present || policy == MicPolicy::AllowMissing,
                "a message without a MIC verified under a required MIC"
            );
        }
    }
}

/// Decodes a client security token. A NegTokenResp naming NTLMSSP or no mechanism re-encodes,
/// no longer than its input, to a token that decodes to the same value.
pub fn spnego(bytes: &[u8]) {
    let Ok(token) = parse_client(bytes) else {
        return;
    };
    match token {
        ClientToken::Raw(raw) => assert_eq!(raw, bytes, "a raw token changed"),
        ClientToken::Init(init) => {
            bounded(init.mechanism_list.len(), bytes.len());
            let items = init
                .mechanisms
                .iter()
                .chain(&init.token)
                .chain(&init.list_mic);
            for item in items {
                bounded(item.len(), bytes.len());
            }
        }
        ClientToken::Response(response) => {
            let fields = [&response.mechanism, &response.token, &response.list_mic];
            for item in fields.into_iter().flatten() {
                bounded(item.len(), bytes.len());
            }
            if response
                .mechanism
                .as_deref()
                .is_some_and(|oid| oid != NTLMSSP_OID)
            {
                return;
            }
            let encoded = encode_response(
                response.state,
                response.mechanism.is_some(),
                response.token.as_deref(),
                response.list_mic.as_deref(),
            );
            bounded(encoded.len(), bytes.len());
            assert_eq!(
                parse_client(&encoded),
                Ok(ClientToken::Response(response)),
                "a response token does not round trip"
            );
        }
    }
}

/// Decodes a transform header, which re-encodes to the same bytes but its reserved field, and
/// opens the input with fixed keys; sealing and signing any message must round trip.
pub fn transform(bytes: &[u8]) {
    if let Ok(decoded) = TransformHeader::decode(bytes) {
        let mut encoded = Vec::with_capacity(TRANSFORM_SIZE);
        decoded.encode(&mut encoded);
        let mut expected = bytes[..TRANSFORM_SIZE].to_vec();
        expected[40..42].fill(0);
        assert_eq!(
            encoded, expected,
            "an accepted transform header is not canonical"
        );
    }
    for cipher in [Cipher::Aes128Gcm, Cipher::Aes256Gcm] {
        let key = Zeroizing::new(vec![KEY_BYTE; cipher.key_bits() as usize / 8]);
        if let Ok(plain) = unseal(cipher, key.as_slice(), bytes) {
            assert_eq!(
                plain.len() + TRANSFORM_SIZE,
                bytes.len(),
                "an opened message has another size"
            );
        }
        if bytes.len() < HEADER_SIZE {
            continue;
        }
        let sealed = Sealer::new(cipher, key.clone())
            .seal(1, bytes)
            .expect("a message seals");
        let opened = unseal(cipher, key.as_slice(), &sealed).expect("a sealed message opens");
        assert_eq!(opened, bytes, "a sealed message changed");
    }
    if bytes.len() < HEADER_SIZE {
        return;
    }
    for signing in [Signing::AesCmac, Signing::AesGmac] {
        let mut message = bytes.to_vec();
        sign(signing, &[KEY_BYTE; 16], &mut message).expect("a message signs");
        assert_eq!(
            verify(signing, &[KEY_BYTE; 16], &message),
            Ok(true),
            "a signed message does not verify"
        );
    }
}

/// Checks the name and contexts of a CREATE request and the path its name decodes to.
fn check_create(request: &CreateRequest, size: usize) {
    bounded(request.name.len(), size);
    for context in &request.contexts {
        bounded(context.name.len(), size);
        bounded(context.data.len(), size);
    }
    if let Some(name) = text_of(&request.name)
        && let Ok(components) = parse_path(&name)
    {
        assert_eq!(components.join("\\"), name, "a parsed path lost characters");
    }
}

/// A decoded rename target, joined again, fits behind the fixed prefix of its buffer.
fn check_rename(buffer: &[u8]) {
    if let Ok(target) = parse_rename(buffer) {
        let name = utf16_bytes(&target.components.join("\\"));
        bounded(RENAME_PREFIX + name.len(), buffer.len());
    }
}

/// A minimal NEGOTIATE message offering the flags the acceptor requires.
fn negotiate_message() -> Vec<u8> {
    let mut message = SIGNATURE.to_vec();
    message.extend_from_slice(&1u32.to_le_bytes());
    message.extend_from_slice(&(REQUIRED | KEY_EXCHANGE).to_le_bytes());
    message
}

fn bounded(length: usize, size: usize) {
    assert!(
        length <= size,
        "a decoded field of {length} bytes exceeds its {size}-byte input"
    );
}

/// Decodes UTF-16LE text, which must re-encode to the same bytes.
fn text_of(bytes: &[u8]) -> Option<String> {
    let text = utf16_text(bytes)?;
    assert_eq!(
        utf16_bytes(&text),
        bytes,
        "accepted UTF-16 text is not canonical"
    );
    Some(text)
}
