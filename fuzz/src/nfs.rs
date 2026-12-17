//! Valid NFS records, RPC calls, operation arguments, COMPOUNDs and filehandles that seed the
//! nfs fuzz targets, built with the server's public encoders.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_nfs::filehandle::{Filehandle, FilehandleKey};
use aruna_nfs::rpc::{
    COMPOUND_PROCEDURE, NFS_PROGRAM, NFS_VERSION, NULL_PROCEDURE, RPC_VERSION, flavor,
};
use aruna_nfs::types::NfsOp4;
use aruna_nfs::xdr::XdrWriter;

/// The node secret the nfs fuzz entry point derives its filehandle key from.
const NODE_SECRET: [u8; 32] = [3; 32];

/// The seed corpora of the nfs targets, by target name.
pub fn seeds() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    let key = FilehandleKey::derive(&NODE_SECRET).expect("a fixed key derives");
    let root = key.seal(&Filehandle::pseudo_root()).to_vec();
    let mounts = key.seal(&Filehandle::mounts()).to_vec();
    let compound = compound(&root);
    let null = call(NULL_PROCEDURE, flavor::NONE, &[], &[]);
    let sys = call(
        COMPOUND_PROCEDURE,
        flavor::SYS,
        &sys_credential(),
        &compound,
    );
    vec![
        ("nfs_record", vec![record(&null), fragments(&sys)]),
        ("nfs_call", vec![null, sys]),
        ("nfs_arguments", arguments(&root)),
        ("nfs_compound", vec![compound]),
        ("nfs_filehandle", vec![root, mounts]),
    ]
}

/// An RPC call record with the given credential, an AUTH_NONE verifier and `body`.
fn call(procedure: u32, credential_flavor: u32, credential: &[u8], body: &[u8]) -> Vec<u8> {
    let xid = 7;
    let message_call = 0;
    let mut writer = XdrWriter::new();
    let head = [
        xid,
        message_call,
        RPC_VERSION,
        NFS_PROGRAM,
        NFS_VERSION,
        procedure,
        credential_flavor,
    ];
    for word in head {
        writer.put_u32(word);
    }
    writer.put_opaque(credential);
    writer.put_u32(flavor::NONE);
    writer.put_opaque(&[]);
    writer.put_raw(body);
    writer.as_slice().to_vec()
}

/// An AUTH_SYS credential body: stamp, machine name, uid, gid and one group.
fn sys_credential() -> Vec<u8> {
    let mut writer = XdrWriter::new();
    writer.put_u32(1);
    writer.put_string("client");
    for word in [1000, 1000, 1, 1000] {
        writer.put_u32(word);
    }
    writer.as_slice().to_vec()
}

/// `payload` as one last fragment.
fn record(payload: &[u8]) -> Vec<u8> {
    let mut out = (0x8000_0000 | payload.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(payload);
    out
}

/// `payload` in two fragments.
fn fragments(payload: &[u8]) -> Vec<u8> {
    let (first, second) = payload.split_at(payload.len() / 2);
    let mut out = (first.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(first);
    out.extend_from_slice(&record(second));
    out
}

/// A COMPOUND that puts the pseudo root, looks up the mounts directory and reads attributes.
fn compound(root: &[u8]) -> Vec<u8> {
    let mut writer = XdrWriter::new();
    writer.put_opaque(&[]);
    writer.put_u32(1);
    writer.put_u32(5);
    writer.put_u32(NfsOp4::Putfh.code());
    writer.put_opaque(root);
    writer.put_u32(NfsOp4::Getfh.code());
    writer.put_u32(NfsOp4::Lookup.code());
    writer.put_string("m");
    writer.put_u32(NfsOp4::Getattr.code());
    // One bitmap word naming the supported attributes and the type.
    writer.put_u32(1);
    writer.put_u32(0b11);
    writer.put_u32(NfsOp4::Savefh.code());
    writer.as_slice().to_vec()
}

/// Inputs of the arguments target: an operation number byte, then its XDR arguments.
fn arguments(root: &[u8]) -> Vec<Vec<u8>> {
    let mut sequence = XdrWriter::new();
    sequence.put_fixed(&[3; 16]);
    for word in [1, 0, 0] {
        sequence.put_u32(word);
    }
    sequence.put_bool(true);
    let mut putfh = XdrWriter::new();
    putfh.put_opaque(root);
    let mut open = XdrWriter::new();
    // Sequence id, both share accesses, no deny and client id 0, then the owner.
    for word in [0, 3, 0] {
        open.put_u32(word);
    }
    open.put_u64(0);
    open.put_opaque(b"owner");
    // OPEN4_CREATE as UNCHECKED4 with an empty attribute set, then CLAIM_NULL by name.
    for word in [1, 0, 0] {
        open.put_u32(word);
    }
    open.put_opaque(&[]);
    open.put_u32(0);
    open.put_string("file");
    let mut write = XdrWriter::new();
    write.put_u32(0);
    write.put_fixed(&[0; 12]);
    write.put_u64(0);
    write.put_u32(2);
    write.put_opaque(b"data");
    [
        (NfsOp4::Sequence, sequence),
        (NfsOp4::Putfh, putfh),
        (NfsOp4::Open, open),
        (NfsOp4::Write, write),
    ]
    .into_iter()
    .map(|(operation, writer)| [vec![operation.code() as u8], writer.as_slice().to_vec()].concat())
    .collect()
}
