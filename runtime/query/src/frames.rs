//! The control pipe protocol between the node and one query worker: length-prefixed JSON
//! frames, a build handshake first, then one request and one reply.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::{Read, Write};

use aruna_core::query::{QueryCredential, QueryError, QueryOutput, QueryTask};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// The build a worker must report before it is sent a credential: the same binary and protocol.
pub const BUILD_ID: &str = concat!(env!("CARGO_PKG_VERSION"), "/query-1");

/// Bytes one frame holds at most: a request or a reply with inline rows and their framing.
pub(crate) const MAX_FRAME: u32 = 256 << 20;

/// The worker's first frame.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    pub build: String,
}

/// Bounds the worker applies to itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerLimits {
    /// DataFusion's fair spill pool size.
    pub memory_bytes: u64,
    /// The resident size at which the worker aborts itself.
    pub resident_bytes: u64,
    pub spill_bytes: u64,
    /// The private directory the worker spills to; the supervisor removes it.
    pub spill_dir: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerRequest {
    /// The loopback S3 endpoint, such as `http://127.0.0.1:40123`.
    pub endpoint: String,
    pub credential: QueryCredential,
    pub limits: WorkerLimits,
    pub task: QueryTask,
}

pub type WorkerReply = Result<QueryOutput, QueryError>;

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("control pipe: {0}")]
    Io(#[from] std::io::Error),
    #[error("frame of {0} bytes exceeds the frame bound")]
    TooLarge(u64),
    #[error("frame encoding: {0}")]
    Encoding(#[from] serde_json::Error),
}

pub fn write_frame<T: Serialize>(writer: &mut impl Write, value: &T) -> Result<(), FrameError> {
    let bytes = serde_json::to_vec(value)?;
    let length = u32::try_from(bytes.len())
        .ok()
        .filter(|length| *length <= MAX_FRAME);
    let length = length.ok_or(FrameError::TooLarge(bytes.len() as u64))?;
    writer.write_all(&length.to_be_bytes())?;
    writer.write_all(&bytes)?;
    writer.flush()?;
    Ok(())
}

pub fn read_frame<T: DeserializeOwned>(reader: &mut impl Read) -> Result<T, FrameError> {
    let mut length = [0u8; 4];
    reader.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length);
    if length > MAX_FRAME {
        return Err(FrameError::TooLarge(u64::from(length)));
    }
    let mut bytes = vec![0u8; length as usize];
    reader.read_exact(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_round_trip() {
        let mut pipe = Vec::new();
        write_frame(
            &mut pipe,
            &Hello {
                build: BUILD_ID.to_string(),
            },
        )
        .unwrap();
        let reply: WorkerReply = Err(QueryError::Busy);
        write_frame(&mut pipe, &reply).unwrap();

        let mut reader = pipe.as_slice();
        let hello: Hello = read_frame(&mut reader).unwrap();
        let echoed: WorkerReply = read_frame(&mut reader).unwrap();

        assert_eq!(hello.build, BUILD_ID);
        assert_eq!(echoed, Err(QueryError::Busy));
        assert!(read_frame::<Hello>(&mut reader).is_err());
    }

    #[test]
    fn oversized_frames_refused() {
        let mut pipe = (MAX_FRAME + 1).to_be_bytes().to_vec();
        pipe.extend_from_slice(b"{}");
        assert!(matches!(
            read_frame::<Hello>(&mut pipe.as_slice()),
            Err(FrameError::TooLarge(_))
        ));
    }
}
