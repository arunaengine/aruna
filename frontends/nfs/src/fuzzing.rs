//! Entry points of the NFS fuzz targets: record marking, RPC calls, operation arguments,
//! filehandles and whole COMPOUNDs through the engine. Built only under `cfg(fuzzing)`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The in-memory backend of the protocol tests is free of I/O, so the engine runs on it here.
#[allow(dead_code, reason = "the fuzz targets use part of the test backend")]
#[path = "mock.rs"]
mod mock;

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use tokio::time::Instant;
use ulid::Ulid;

use self::mock::{MockBackend, ROOT};
use crate::arguments::{LockArgs, Locker, OpenClaim, OpenCreate, Operation, decode};
use crate::attributes::{ClientAttributes, decode_change};
use crate::compound::{CompoundOutcome, ConnectionInfo, Engine, EngineConfig};
use crate::filehandle::{Filehandle, FilehandleKey, FilehandleKind};
use crate::record::{read_record, write_record};
use crate::rpc::{RPC_VERSION, RpcCall, RpcCred, RpcPrincipal, flavor, parse_call};
use crate::session::ServerLimits;
use crate::types::{NfsOp4, OPAQUE_LIMIT};
use crate::xdr::{XdrReader, XdrWriter};

/// The record size limit the record target reads with.
const RECORD_LIMIT: usize = 1 << 20;
/// The node secret of every fixed filehandle key; the filehandle seeds are sealed under it.
const NODE_SECRET: [u8; 32] = [3; 32];
/// The RPC message type of a call.
const CALL: u32 = 0;

/// Reads one record; it re-frames and reads back to the same record, and a record of one
/// fragment re-frames to the same bytes.
pub fn record(bytes: &[u8]) {
    let mut stream = bytes;
    let read = read_record(&mut stream, RECORD_LIMIT)
        .now_or_never()
        .expect("reading from memory never waits");
    let Ok(Some(record)) = read else {
        return;
    };
    let mut framed = Vec::new();
    write_record(&mut framed, &record)
        .now_or_never()
        .expect("writing to memory never waits")
        .expect("an accepted record re-frames");
    assert!(
        framed.len() <= bytes.len(),
        "a record is longer than its input"
    );
    if bytes[0] & 0x80 != 0 {
        assert_eq!(
            framed.as_slice(),
            &bytes[..framed.len()],
            "a single fragment is not canonical"
        );
    }
    let mut again = framed.as_slice();
    let reread = read_record(&mut again, RECORD_LIMIT)
        .now_or_never()
        .expect("reading from memory never waits");
    assert_eq!(
        reread.ok().flatten(),
        Some(record),
        "a record does not round trip"
    );
}

/// Parses one call record. Its canonical form, with the credential re-encoded and an empty
/// verifier body, is no longer and parses to the same call.
pub fn call(bytes: &[u8]) {
    let Ok(parsed) = parse_call(Bytes::copy_from_slice(bytes)) else {
        return;
    };
    let encoded = encode_call(&parsed);
    assert!(encoded.len() <= bytes.len(), "a re-encoded call grew");
    let again = parse_call(encoded).expect("a re-encoded call parses");
    assert_eq!(
        call_fields(&again),
        call_fields(&parsed),
        "a call does not round trip"
    );
}

/// Decodes the arguments of the operation the first byte names. The variable data of an
/// accepted operation fits in what it read, and its attribute values go through decoding.
pub fn arguments(bytes: &[u8]) {
    let Some((code, rest)) = bytes.split_first() else {
        return;
    };
    let code = u32::from(*code);
    let mut reader = XdrReader::new(Bytes::copy_from_slice(rest));
    let Ok(operation) = decode(code, &mut reader) else {
        return;
    };
    let read = rest.len() - reader.remaining();
    assert!(
        held_bytes(&operation) <= read,
        "an operation holds more bytes than it read"
    );
    if NfsOp4::from_code(code).is_none() {
        assert_eq!(
            operation,
            Operation::Illegal,
            "an unknown operation decoded"
        );
    }
    if let Some(attributes) = attribute_set(&operation) {
        let _ = decode_change(attributes);
    }
}

/// Opens the input as a filehandle under a fixed key: an accepted handle seals back to the
/// same bytes, and a handle built from the input's fields seals and opens to itself.
pub fn filehandle(bytes: &[u8]) {
    let key = FilehandleKey::derive(&NODE_SECRET).expect("a fixed key derives");
    if let Ok(handle) = key.open(bytes) {
        assert_eq!(
            key.seal(&handle).as_slice(),
            bytes,
            "an accepted handle is not canonical"
        );
    }
    let Some(fields) = bytes.first_chunk::<44>() else {
        return;
    };
    let kind = match fields[1] % 4 {
        0 => FilehandleKind::PseudoRoot,
        1 => FilehandleKind::Mounts,
        2 => FilehandleKind::ExportRoot,
        _ => FilehandleKind::Object,
    };
    let mut mount = [0u8; 16];
    mount.copy_from_slice(&fields[4..20]);
    let mut object = [0u8; 8];
    object.copy_from_slice(&fields[20..28]);
    let mut incarnation = [0u8; 16];
    incarnation.copy_from_slice(&fields[28..44]);
    let handle = Filehandle {
        kind,
        flags: u16::from_be_bytes([fields[2], fields[3]]),
        mount_id: Ulid::from_bytes(mount),
        object_id: u64::from_be_bytes(object),
        incarnation: u128::from_be_bytes(incarnation),
    };
    assert_eq!(
        key.open(&key.seal(&handle)),
        Ok(handle),
        "a sealed handle does not open"
    );
}

/// Runs the input as a COMPOUND on a fresh engine, where no session exists, and then on another
/// engine behind the first SEQUENCE of a new session, twice on the same slot and sequence.
pub fn compound(bytes: &[u8]) {
    let now = Instant::now();
    let body = Bytes::copy_from_slice(bytes);
    let fresh = Harness::new();
    if let CompoundOutcome::Reply(reply) = fresh.run(body.clone(), now) {
        assert!(
            reply_head(&reply).1 <= 1,
            "an operation ran before a session existed"
        );
    }
    assert!(
        fresh.untouched(),
        "the backend changed before a session existed"
    );
    let harness = Harness::new();
    let session = harness.open_session(now);
    let Some(sequenced) = with_sequence(&body, session) else {
        return;
    };
    let CompoundOutcome::Reply(first) = harness.run(sequenced.clone(), now) else {
        return;
    };
    // A retry on the same slot and sequence gets the cached reply or an error, never a rerun.
    if let CompoundOutcome::Reply(again) = harness.run(sequenced, now) {
        assert!(
            again == first || reply_head(&again).0 != 0,
            "a retried compound ran again"
        );
    }
}

/// A fresh engine on the in-memory backend and the connection of its enrolled host.
struct Harness {
    backend: Arc<MockBackend>,
    engine: Engine<MockBackend>,
    connection: ConnectionInfo,
}

impl Harness {
    fn new() -> Self {
        let (backend, fixture) = MockBackend::with_host([1; 32]);
        let key = FilehandleKey::derive(&NODE_SECRET).expect("a fixed key derives");
        let config = EngineConfig {
            lease: Duration::from_secs(90),
            limits: ServerLimits {
                max_request: 1 << 20,
                max_response: 1 << 20,
            },
            boot: 11,
            session_key: [4; 32],
            server_owner: Bytes::from_static(b"fuzz"),
        };
        Self {
            engine: Engine::new(backend.clone(), key, config),
            backend,
            connection: ConnectionInfo {
                id: 1,
                host: fixture.host,
                peer: IpAddr::V4(Ipv4Addr::LOCALHOST),
            },
        }
    }

    fn run(&self, body: Bytes, now: Instant) -> CompoundOutcome {
        let principal = RpcPrincipal::Sys {
            uid: 1000,
            gid: 1000,
        };
        self.engine
            .compound(&self.connection, principal, body, true, now)
            .now_or_never()
            .expect("the in-memory backend never waits")
    }

    /// Runs EXCHANGE_ID and CREATE_SESSION and returns the new session id.
    fn open_session(&self, now: Instant) -> [u8; 16] {
        let mut exchange = XdrWriter::new();
        exchange.put_u32(NfsOp4::ExchangeId.code());
        exchange.put_fixed(&[1; 8]);
        exchange.put_opaque(b"fuzz client");
        // No flags, no state protection and no implementation id.
        for word in [0, 0, 0] {
            exchange.put_u32(word);
        }
        let mut reply = first_result(self.run(compound_body(exchange.as_slice()), now));
        let client_id = reply.u64().expect("EXCHANGE_ID names a client");
        let sequence = reply.u32().expect("EXCHANGE_ID names a sequence");
        let mut create = XdrWriter::new();
        create.put_u32(NfsOp4::CreateSession.code());
        create.put_u64(client_id);
        create.put_u32(sequence);
        create.put_u32(0);
        // Each channel: padding, request and reply sizes, cache size, operations, slots, no RDMA.
        for _ in 0..2 {
            for word in [0, 1 << 20, 1 << 20, 8192, 64, 4, 0] {
                create.put_u32(word);
            }
        }
        // The callback program and one AUTH_NONE security parameter.
        for word in [0, 1, flavor::NONE] {
            create.put_u32(word);
        }
        let mut reply = first_result(self.run(compound_body(create.as_slice()), now));
        reply.array::<16>().expect("CREATE_SESSION names a session")
    }

    /// Whether the backend still holds nothing an operation could have changed.
    fn untouched(&self) -> bool {
        let state = self.backend.state.lock();
        state.replayed.is_none()
            && state.created.is_empty()
            && state.writers.is_empty()
            && state.shares.is_empty()
            && state.locks.is_empty()
            && state.writes == 0
            && state.creates == 0
            && state.closes == 0
            && state.next_object == ROOT + 1
    }
}

/// The canonical form of a parsed call: its credential re-encoded and an empty verifier body.
fn encode_call(parsed: &RpcCall) -> Bytes {
    let mut writer = XdrWriter::new();
    let head = [
        parsed.xid,
        CALL,
        RPC_VERSION,
        parsed.program,
        parsed.version,
        parsed.procedure,
    ];
    for word in head {
        writer.put_u32(word);
    }
    let mut credential = XdrWriter::new();
    let credential_flavor = match &parsed.cred {
        RpcCred::None => flavor::NONE,
        RpcCred::Tls => flavor::TLS,
        RpcCred::Sys(sys) => {
            credential.put_u32(sys.stamp);
            credential.put_string(&sys.machine);
            credential.put_u32(sys.uid);
            credential.put_u32(sys.gid);
            credential.put_u32(sys.groups.len() as u32);
            for group in &sys.groups {
                credential.put_u32(*group);
            }
            flavor::SYS
        }
        RpcCred::Gss(header) => {
            for word in [
                header.version,
                header.procedure,
                header.sequence,
                header.service,
            ] {
                credential.put_u32(word);
            }
            credential.put_opaque(&header.context);
            flavor::GSS
        }
    };
    writer.put_u32(credential_flavor);
    writer.put_opaque(credential.as_slice());
    writer.put_u32(parsed.verifier_flavor);
    writer.put_opaque(&[]);
    writer.put_raw(&parsed.body);
    writer.into_bytes()
}

/// Everything a parsed call keeps of its record.
fn call_fields(parsed: &RpcCall) -> (u32, u32, u32, u32, &RpcCred, u32, &Bytes) {
    (
        parsed.xid,
        parsed.program,
        parsed.version,
        parsed.procedure,
        &parsed.cred,
        parsed.verifier_flavor,
        &parsed.body,
    )
}

/// The variable bytes an operation holds; each of them came from its own arguments.
fn held_bytes(operation: &Operation) -> usize {
    let attributes =
        attribute_set(operation).map_or(0, |set| set.values.len() + 4 * set.mask.len());
    let data = match operation {
        Operation::Putfh(data)
        | Operation::Lookup(data)
        | Operation::Remove(data)
        | Operation::Secinfo(data)
        | Operation::Write { data, .. } => data.len(),
        Operation::Rename { old, new } => old.len() + new.len(),
        Operation::Create { name, .. } => name.len(),
        Operation::Lockt { owner, .. }
        | Operation::Lock(LockArgs {
            locker: Locker::New { owner, .. },
            ..
        }) => owner.len(),
        Operation::Open(args) => match &args.claim {
            OpenClaim::Null(name) => args.owner.len() + name.len(),
            _ => args.owner.len(),
        },
        Operation::ExchangeId(args) => args.owner.len(),
        Operation::Getattr(request) => 4 * request.len(),
        Operation::Readdir(args) => 4 * args.request.len(),
        Operation::TestStateid(stateids) => 16 * stateids.len(),
        _ => 0,
    };
    attributes + data
}

/// The attribute set of a SETATTR, VERIFY, NVERIFY, CREATE or creating OPEN.
fn attribute_set(operation: &Operation) -> Option<&ClientAttributes> {
    match operation {
        Operation::Setattr { attributes, .. }
        | Operation::Verify(attributes)
        | Operation::Nverify(attributes)
        | Operation::Create { attributes, .. } => Some(attributes),
        Operation::Open(args) => match &args.create {
            OpenCreate::Unchecked(attributes)
            | OpenCreate::Guarded(attributes)
            | OpenCreate::ExclusiveAttributes(_, attributes) => Some(attributes),
            OpenCreate::None | OpenCreate::Exclusive(_) => None,
        },
        _ => None,
    }
}

/// A COMPOUND body of one operation with an empty tag and minor version 1.
fn compound_body(operation: &[u8]) -> Bytes {
    let mut writer = XdrWriter::new();
    writer.put_opaque(&[]);
    writer.put_u32(1);
    writer.put_u32(1);
    writer.put_raw(operation);
    writer.into_bytes()
}

/// The reader after a successful compound's header and its first result's status.
fn first_result(outcome: CompoundOutcome) -> XdrReader {
    let reply = match outcome {
        CompoundOutcome::Reply(reply) => reply,
        other => panic!("a session setup compound was refused: {other:?}"),
    };
    let mut reader = XdrReader::new(reply);
    assert_eq!(reader.u32(), Ok(0), "a session setup compound failed");
    reader
        .opaque(OPAQUE_LIMIT)
        .expect("a reply carries its tag");
    assert_eq!(reader.u32(), Ok(1), "a session setup has one result");
    reader.u32().expect("a result names its operation");
    assert_eq!(reader.u32(), Ok(0), "a session setup operation failed");
    reader
}

/// The input COMPOUND with the first SEQUENCE of `session` before its operations.
fn with_sequence(body: &Bytes, session: [u8; 16]) -> Option<Bytes> {
    let mut reader = XdrReader::new(body.clone());
    let tag = reader.opaque(OPAQUE_LIMIT).ok()?;
    let minor = reader.u32().ok()?;
    let count = reader.u32().ok()?;
    let mut writer = XdrWriter::new();
    writer.put_opaque(&tag);
    writer.put_u32(minor);
    writer.put_u32(count.saturating_add(1));
    writer.put_u32(NfsOp4::Sequence.code());
    writer.put_fixed(&session);
    // Sequence id 1 on slot 0, highest slot 0, and a cached reply.
    for word in [1, 0, 0] {
        writer.put_u32(word);
    }
    writer.put_bool(true);
    writer.put_raw(&reader.into_rest());
    Some(writer.into_bytes())
}

/// The status and the result count at the head of an encoded COMPOUND reply.
fn reply_head(reply: &Bytes) -> (u32, u32) {
    let mut reader = XdrReader::new(reply.clone());
    let status = reader.u32().expect("a reply has a status");
    reader
        .opaque(OPAQUE_LIMIT)
        .expect("a reply carries its tag");
    let count = reader.u32().expect("a reply counts its results");
    (status, count)
}
