//! Declares crate-wide aliases for effects, transaction ids, storage keys and ULID ids.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use byteview::ByteView;
use smallvec::SmallVec;
use ulid::Ulid;

use crate::effects::Effect;

/// Operations consume events and emit effects; handles execute effects and
/// return `Event` result values. Durable domain event records originate from
/// operations/outbox flows, not from API/S3 request handlers.
pub type Effects = SmallVec<[Effect; 2]>;
pub type TxnId = Ulid;
pub type Key = ByteView;
pub type Value = ByteView;
/// The rows of one page and the key to continue after.
pub type PageRows = (Vec<(Key, Value)>, Option<Key>);
pub type KeySpace = &'static str;
pub type GroupId = Ulid;
pub type RoleId = Ulid;
