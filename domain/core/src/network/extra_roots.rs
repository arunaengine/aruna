//! Holds the CA certificates an operator adds to the trusted roots of outgoing connections.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

/// Extra trusted CA certificates, each DER encoded. A client adds them to the roots it trusts
/// already and never replaces those; none are set unless the operator names some.
#[derive(Clone, Debug, Default)]
pub struct ExtraRoots(Arc<[Vec<u8>]>);

impl ExtraRoots {
    pub fn new(certificates: Vec<Vec<u8>>) -> Self {
        Self(certificates.into())
    }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.0.iter().map(Vec::as_slice)
    }

    /// Every certificate in the type of one TLS client, which `read` builds from the DER bytes.
    pub fn parsed<T, E>(&self, read: impl Fn(&[u8]) -> Result<T, E>) -> Result<Vec<T>, E> {
        self.iter().map(read).collect()
    }
}
