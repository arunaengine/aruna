//! Length-prefixed JSON frames: a four-byte big-endian payload length, then the payload, bounded
//! by `MAX_FRAME_BYTES`. Pure codec helpers shared by async channel readers and writers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::MAX_FRAME_BYTES;

/// Why a frame could not be written or read.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("a frame must carry at least one byte")]
    Empty,
    #[error("a frame of {size} bytes exceeds the limit of {MAX_FRAME_BYTES} bytes")]
    TooLarge { size: usize },
    /// The stream ended inside a frame.
    #[error("the stream ended inside a frame")]
    Truncated,
    #[error("the frame is no valid message: {0}")]
    Json(#[from] serde_json::Error),
    #[error("the stream failed: {0}")]
    Io(#[from] std::io::Error),
}

/// The payload length that a prefix announces, refused when it is empty or too large.
pub fn decode_frame_len(prefix: [u8; 4]) -> Result<usize, FrameError> {
    let size = u32::from_be_bytes(prefix) as usize;
    check_size(size)?;
    Ok(size)
}

/// The prefix and the payload as one buffer, ready to be written.
pub fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, FrameError> {
    check_size(payload.len())?;
    let size = u32::try_from(payload.len()).map_err(|_| FrameError::TooLarge {
        size: payload.len(),
    })?;
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&size.to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// The JSON of a message as a whole frame.
pub fn encode_message<T: Serialize>(message: &T) -> Result<Vec<u8>, FrameError> {
    encode_frame(&serde_json::to_vec(message)?)
}

/// A message from the payload of a frame.
pub fn decode_message<T: DeserializeOwned>(payload: &[u8]) -> Result<T, FrameError> {
    check_size(payload.len())?;
    Ok(serde_json::from_slice(payload)?)
}

fn check_size(size: usize) -> Result<(), FrameError> {
    match size {
        0 => Err(FrameError::Empty),
        size if size > MAX_FRAME_BYTES => Err(FrameError::TooLarge { size }),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::HostToCoordinator;

    fn split_frame(frame: &[u8]) -> Result<&[u8], FrameError> {
        let prefix: [u8; 4] = frame
            .get(..4)
            .and_then(|slice| slice.try_into().ok())
            .ok_or(FrameError::Truncated)?;
        let size = decode_frame_len(prefix)?;
        let payload = frame.get(4..).ok_or(FrameError::Truncated)?;
        if payload.len() < size {
            return Err(FrameError::Truncated);
        }
        Ok(&payload[..size])
    }

    #[test]
    fn round_trips_frames() {
        let first_frame = encode_message(&HostToCoordinator::Shutdown).expect("encodes");
        let second_frame = encode_message(&serde_json::json!({"a": 1})).expect("encodes");
        let first: HostToCoordinator =
            decode_message(split_frame(&first_frame).expect("splits")).expect("decodes");
        assert_eq!(first, HostToCoordinator::Shutdown);
        let second: serde_json::Value =
            decode_message(split_frame(&second_frame).expect("splits")).expect("decodes");
        assert_eq!(second, serde_json::json!({"a": 1}));
    }

    #[test]
    fn rejects_empty_frames() {
        assert!(matches!(encode_frame(b""), Err(FrameError::Empty)));
        assert!(matches!(decode_frame_len([0; 4]), Err(FrameError::Empty)));
        assert!(matches!(
            decode_message::<serde_json::Value>(b""),
            Err(FrameError::Empty)
        ));
    }

    #[test]
    fn bounds_frame_size() {
        let limit = u32::try_from(MAX_FRAME_BYTES).expect("fits");
        assert_eq!(
            decode_frame_len(limit.to_be_bytes()).ok(),
            Some(MAX_FRAME_BYTES)
        );
        let over = decode_frame_len((limit + 1).to_be_bytes());
        assert!(matches!(over, Err(FrameError::TooLarge { size }) if size == MAX_FRAME_BYTES + 1));
        let payload = vec![b' '; MAX_FRAME_BYTES + 1];
        assert!(matches!(
            encode_frame(&payload),
            Err(FrameError::TooLarge { .. })
        ));
        assert!(matches!(
            decode_frame_len(u32::MAX.to_be_bytes()),
            Err(FrameError::TooLarge { .. })
        ));
    }

    #[test]
    fn reports_truncated_streams() {
        assert!(matches!(split_frame(&[0u8, 0]), Err(FrameError::Truncated)));
        let mut frame = encode_message(&serde_json::json!({"key": "value"})).expect("encodes");
        frame.truncate(frame.len() - 3);
        assert!(matches!(split_frame(&frame), Err(FrameError::Truncated)));
    }

    #[test]
    fn rejects_invalid_json() {
        let frame = encode_frame(b"{not json").expect("encodes");
        let payload = split_frame(&frame).expect("splits");
        let read: Result<serde_json::Value, _> = decode_message(payload);
        assert!(matches!(read, Err(FrameError::Json(_))));
    }
}
