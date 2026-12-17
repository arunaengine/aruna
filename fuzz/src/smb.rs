//! Valid SMB headers, requests, frames, security tokens and transforms that seed the smb fuzz
//! targets, built with the server's public encoders.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_smb::crypto::{Cipher, Sealer};
use aruna_smb::ntlm::{AV_FLAGS, KEY_EXCHANGE, MIC_PRESENT, REQUIRED, SIGNATURE};
use aruna_smb::spnego::{ACCEPT_INCOMPLETE, encode_response, server_hint};
use aruna_smb::wire::{self, Command, FLAG_ASYNC, HEADER_SIZE, Header, utf16_bytes};
use zeroize::Zeroizing;

/// Every key byte the smb fuzz entry point opens transforms with.
const KEY_BYTE: u8 = 9;

/// The seed corpora of the smb targets, by target name.
pub fn seeds() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    let negotiate = request(Command::Negotiate, &negotiate_body());
    let echo = request(Command::Echo, &[4, 0, 0, 0]);
    let ntlm = ntlm_negotiate();
    let requests = vec![
        negotiate.clone(),
        request(Command::SessionSetup, &setup_body(&ntlm)),
        request(Command::TreeConnect, &tree_body("\\\\server\\share")),
        request(Command::Create, &create_body("dir\\file.txt")),
        request(Command::SetInfo, &rename_body("dir\\renamed.txt")),
        echo.clone(),
    ];
    let compound = wire::join_compound(vec![echo.clone(), echo]);
    let tokens = vec![
        server_hint(),
        encode_response(Some(ACCEPT_INCOMPLETE), true, Some(ntlm.as_slice()), None),
        ntlm.clone(),
    ];
    vec![
        (
            "smb_header",
            vec![negotiate[..HEADER_SIZE].to_vec(), async_header()],
        ),
        ("smb_frame", vec![framed(&negotiate), framed(&compound)]),
        ("smb_request", requests),
        ("smb_ntlm", vec![ntlm, authenticate()]),
        ("smb_spnego", tokens),
        (
            "smb_transform",
            vec![
                sealed(Cipher::Aes128Gcm, &negotiate),
                sealed(Cipher::Aes256Gcm, &negotiate),
            ],
        ),
    ]
}

/// One request: a sync header naming `command`, then `body`.
fn request(command: Command, body: &[u8]) -> Vec<u8> {
    let header = Header {
        command: command.code(),
        credits: 1,
        message_id: 1,
        ..Header::default()
    };
    let mut message = Vec::with_capacity(HEADER_SIZE + body.len());
    header.encode(&mut message);
    message.extend_from_slice(body);
    message
}

fn async_header() -> Vec<u8> {
    let header = Header {
        command: Command::Read.code(),
        flags: FLAG_ASYNC,
        async_id: 5,
        session_id: 6,
        ..Header::default()
    };
    let mut message = Vec::with_capacity(HEADER_SIZE);
    header.encode(&mut message);
    message
}

/// A NEGOTIATE body offering dialect 3.1.1 with SHA-512 preauthentication and AES-128-GCM.
fn negotiate_body() -> Vec<u8> {
    let dialect_count = 1u16;
    let security_mode = 1u16;
    let client_guid = [5u8; 16];
    // The contexts start at message offset 104, the first multiple of eight after the dialect.
    let context_offset = 104u32;
    let context_count = 2u16;
    let mut body = 36u16.to_le_bytes().to_vec();
    body.extend_from_slice(&dialect_count.to_le_bytes());
    body.extend_from_slice(&security_mode.to_le_bytes());
    body.extend_from_slice(&[0; 6]);
    body.extend_from_slice(&client_guid);
    body.extend_from_slice(&context_offset.to_le_bytes());
    body.extend_from_slice(&context_count.to_le_bytes());
    body.extend_from_slice(&[0; 2]);
    body.extend_from_slice(&0x0311u16.to_le_bytes());
    let mut preauth = vec![1, 0, 32, 0, 1, 0];
    preauth.extend_from_slice(&[6; 32]);
    push_context(&mut body, 1, &preauth);
    push_context(&mut body, 2, &[1, 0, 2, 0]);
    body
}

/// Appends one negotiate context after padding the message to an eight-byte boundary.
fn push_context(body: &mut Vec<u8>, kind: u16, data: &[u8]) {
    while !(HEADER_SIZE + body.len()).is_multiple_of(8) {
        body.push(0);
    }
    body.extend_from_slice(&kind.to_le_bytes());
    body.extend_from_slice(&(data.len() as u16).to_le_bytes());
    body.extend_from_slice(&[0; 4]);
    body.extend_from_slice(data);
}

/// A SESSION_SETUP body whose security buffer directly follows it.
fn setup_body(security: &[u8]) -> Vec<u8> {
    let offset = (HEADER_SIZE + 24) as u16;
    let mut body = 25u16.to_le_bytes().to_vec();
    body.extend_from_slice(&[0; 10]);
    body.extend_from_slice(&offset.to_le_bytes());
    body.extend_from_slice(&(security.len() as u16).to_le_bytes());
    body.extend_from_slice(&[0; 8]);
    body.extend_from_slice(security);
    body
}

fn tree_body(path: &str) -> Vec<u8> {
    let path = utf16_bytes(path);
    let offset = (HEADER_SIZE + 8) as u16;
    let mut body = 9u16.to_le_bytes().to_vec();
    body.extend_from_slice(&[0; 2]);
    body.extend_from_slice(&offset.to_le_bytes());
    body.extend_from_slice(&(path.len() as u16).to_le_bytes());
    body.extend_from_slice(&path);
    body
}

/// A CREATE body that opens or creates a file named `name`, without create contexts.
fn create_body(name: &str) -> Vec<u8> {
    let name = utf16_bytes(name);
    let impersonation = 2u32;
    let desired_access = 0x0012_019Fu32;
    let attributes = 0x80u32;
    let share_access = 7u32;
    let open_if = 3u32;
    let non_directory = 0x40u32;
    let offset = (HEADER_SIZE + 56) as u16;
    let mut body = 57u16.to_le_bytes().to_vec();
    body.extend_from_slice(&[0; 2]);
    body.extend_from_slice(&impersonation.to_le_bytes());
    body.extend_from_slice(&[0; 16]);
    for word in [
        desired_access,
        attributes,
        share_access,
        open_if,
        non_directory,
    ] {
        body.extend_from_slice(&word.to_le_bytes());
    }
    body.extend_from_slice(&offset.to_le_bytes());
    body.extend_from_slice(&(name.len() as u16).to_le_bytes());
    body.extend_from_slice(&[0; 8]);
    body.extend_from_slice(&name);
    body
}

/// A SET_INFO body with FileRenameInformation that moves the open to `name`.
fn rename_body(name: &str) -> Vec<u8> {
    let name = utf16_bytes(name);
    let mut buffer = vec![0; 16];
    buffer.extend_from_slice(&(name.len() as u32).to_le_bytes());
    buffer.extend_from_slice(&name);
    let file_info = 1u8;
    let rename_class = 10u8;
    let offset = (HEADER_SIZE + 32) as u16;
    let mut body = 33u16.to_le_bytes().to_vec();
    body.push(file_info);
    body.push(rename_class);
    body.extend_from_slice(&(buffer.len() as u32).to_le_bytes());
    body.extend_from_slice(&offset.to_le_bytes());
    body.extend_from_slice(&[0; 22]);
    body.extend_from_slice(&buffer);
    body
}

/// A minimal NEGOTIATE message offering the flags the acceptor requires.
fn ntlm_negotiate() -> Vec<u8> {
    let mut message = SIGNATURE.to_vec();
    message.extend_from_slice(&1u32.to_le_bytes());
    message.extend_from_slice(&(REQUIRED | KEY_EXCHANGE).to_le_bytes());
    message
}

/// An AUTHENTICATE message whose NTLMv2 response announces a MIC. Its proof is zero, so it
/// parses but never verifies.
fn authenticate() -> Vec<u8> {
    let mut blob = vec![1, 1];
    blob.extend_from_slice(&[0; 26]);
    blob.extend_from_slice(&AV_FLAGS.to_le_bytes());
    blob.extend_from_slice(&4u16.to_le_bytes());
    blob.extend_from_slice(&MIC_PRESENT.to_le_bytes());
    blob.extend_from_slice(&[0; 4]);
    let mut response = vec![0; 16];
    response.extend_from_slice(&blob);
    let payload = [
        response,
        utf16_bytes("ARUNA"),
        utf16_bytes("fuzz"),
        utf16_bytes("HOST"),
        vec![0; 16],
    ];
    let mut message = SIGNATURE.to_vec();
    message.extend_from_slice(&3u32.to_le_bytes());
    message.extend_from_slice(&[0; 8]);
    // The payload follows the fixed part, which ends with the version and the MIC at 88.
    let mut offset = 88u32;
    for item in &payload {
        let length = item.len() as u16;
        message.extend_from_slice(&length.to_le_bytes());
        message.extend_from_slice(&length.to_le_bytes());
        message.extend_from_slice(&offset.to_le_bytes());
        offset += u32::from(length);
    }
    message.extend_from_slice(&(REQUIRED | KEY_EXCHANGE).to_le_bytes());
    message.extend_from_slice(&[0; 24]);
    for item in payload {
        message.extend_from_slice(&item);
    }
    message
}

fn framed(message: &[u8]) -> Vec<u8> {
    wire::frame(message).expect("a fixed message fits the transport")
}

fn sealed(cipher: Cipher, message: &[u8]) -> Vec<u8> {
    let key = Zeroizing::new(vec![KEY_BYTE; cipher.key_bits() as usize / 8]);
    Sealer::new(cipher, key)
        .seal(1, message)
        .expect("a fixed message seals")
}
