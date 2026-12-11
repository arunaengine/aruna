//! Enrolled NFS client hosts: enrollment with proof of possession, key rotation, revocation,
//! listing, certificate lookup and unique loopback discovery.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::IpAddr;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id_mint::IdMint;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::vfs::{
    EnrolledHostRecord, HOST_TAG, MOUNT_TAG, NfsMountBinding, VfsKey, VfsRecord,
};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use ulid::Ulid;

use super::{STATE_PAGE, VfsError, record_of, revoke_call, state_page, state_read, state_row};

/// A new NFS client host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnrollInput {
    pub owner: UserId,
    pub fingerprints: Vec<[u8; 32]>,
    /// The key whose possession the API verified with a signed challenge.
    pub proven: [u8; 32],
    pub allowed_networks: Vec<String>,
    pub worker_pool: bool,
}

/// Enrolls a host for its verified owner with the one key it proved; one transaction checks
/// that no other live host holds that key and writes its row under a fresh host id.
#[derive(Debug, PartialEq)]
pub struct EnrollHostOperation {
    input: EnrollInput,
    ids: IdMint,
    now_ms: u64,
    host: Option<EnrolledHostRecord>,
    step: EnrollStep,
    scan: KeyScan,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EnrollStep {
    Scan,
    Row,
    Written,
}

impl Operation for EnrollHostOperation {
    type Output = EnrolledHostRecord;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<EnrolledHostRecord>, VfsError> {
        check_single(&self.input.fingerprints, &self.input.proven)?;
        check_networks(&self.input.allowed_networks)?;
        let host_id = self.ids.mint(self.now_ms);
        let host = EnrolledHostRecord {
            host_id,
            owner: self.input.owner,
            fingerprints: self.input.fingerprints.clone(),
            allowed_networks: self.input.allowed_networks.clone(),
            worker_pool: self.input.worker_pool,
            created_at_ms: self.now_ms,
            revoked_at_ms: None,
        };
        self.host = Some(host);
        Ok(Next::Call(self.scan.page()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<EnrolledHostRecord>, VfsError> {
        let host = self.host.as_ref().ok_or(VfsError::Conflict)?;
        match self.step {
            EnrollStep::Scan => {
                if !self.scan.read(result, host.host_id, &host.fingerprints)? {
                    return Ok(Next::Call(self.scan.page()));
                }
                self.step = EnrollStep::Row;
                Ok(Next::Call(state_read(&[VfsKey::Host(host.host_id)])?))
            }
            EnrollStep::Row => {
                let [row] = aruna_core::rows::values::<1>(result)?;
                if row.is_some() {
                    return Err(VfsError::Exists);
                }
                let write = state_row(&VfsKey::Host(host.host_id), host)?;
                self.step = EnrollStep::Written;
                Ok(Next::Call(IoCall::Write(vec![write])))
            }
            EnrollStep::Written => {
                result.done()?;
                self.host.take().map(Next::Done).ok_or(VfsError::Conflict)
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl EnrollHostOperation {
    pub fn new(input: EnrollInput) -> Self {
        Self {
            input,
            ids: IdMint::default(),
            now_ms: 0,
            host: None,
            step: EnrollStep::Scan,
            scan: KeyScan::default(),
        }
    }
}

/// What a host change does to the row of its verified owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostChange {
    /// New certificate keys, proven by one of them; established connections are revoked.
    Rotate {
        fingerprints: Vec<[u8; 32]>,
        proven: [u8; 32],
    },
    /// Ends the host and every connection and grant it holds.
    Revoke,
}

/// Changes a host for its verified owner only, then revokes the live grants it held. A
/// rotation keeps old keys or adds only the proven one, which no other live host may hold.
#[derive(Debug, PartialEq)]
pub struct HostChangeOperation {
    host_id: Ulid,
    caller: UserId,
    change: HostChange,
    now_ms: u64,
    host: Option<EnrolledHostRecord>,
    step: ChangeStep,
    scan: KeyScan,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChangeStep {
    Row,
    Scan,
    Written,
}

/// Rotates the certificate keys of a host; see [`HostChangeOperation`].
pub type RotateHostOperation = HostChangeOperation;
/// Revokes a host; see [`HostChangeOperation`].
pub type RevokeHostOperation = HostChangeOperation;

impl Operation for HostChangeOperation {
    type Output = EnrolledHostRecord;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<EnrolledHostRecord>, VfsError> {
        if let HostChange::Rotate {
            fingerprints,
            proven,
        } = &self.change
        {
            check_proof(fingerprints, proven)?;
        }
        Ok(Next::Call(state_read(&[VfsKey::Host(self.host_id)])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<EnrolledHostRecord>, VfsError> {
        match self.step {
            ChangeStep::Row => {
                let [row] = aruna_core::rows::values::<1>(result)?;
                let mut host = owned_host(row.as_ref(), self.caller)?;
                let HostChange::Rotate {
                    fingerprints,
                    proven,
                } = &self.change
                else {
                    host.revoked_at_ms = Some(self.now_ms);
                    self.host = Some(host);
                    return self.write_host();
                };
                // Every key the rotation adds must be the one it proved.
                let kept = |key: &[u8; 32]| host.fingerprints.contains(key) || key == proven;
                if !fingerprints.iter().all(kept) {
                    return Err(VfsError::Denied);
                }
                host.fingerprints = fingerprints.clone();
                self.host = Some(host);
                self.step = ChangeStep::Scan;
                Ok(Next::Call(self.scan.page()))
            }
            ChangeStep::Scan => {
                let keys =
                    (self.host.as_ref()).map_or_else(Vec::new, |host| host.fingerprints.clone());
                if !self.scan.read(result, self.host_id, &keys)? {
                    return Ok(Next::Call(self.scan.page()));
                }
                self.write_host()
            }
            ChangeStep::Written => {
                result.done()?;
                let host = self.host.take().ok_or(VfsError::Conflict)?;
                let revoke = revoke_call(Some(host.host_id), None);
                Ok(Next::Then {
                    output: host,
                    calls: vec![revoke],
                })
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

impl HostChangeOperation {
    pub fn new(host_id: Ulid, caller: UserId, change: HostChange) -> Self {
        Self {
            host_id,
            caller,
            change,
            now_ms: 0,
            host: None,
            step: ChangeStep::Row,
            scan: KeyScan::default(),
        }
    }

    fn write_host(&mut self) -> Result<Next<EnrolledHostRecord>, VfsError> {
        let host = self.host.as_ref().ok_or(VfsError::Conflict)?;
        let write = state_row(&VfsKey::Host(self.host_id), host)?;
        self.step = ChangeStep::Written;
        Ok(Next::Call(IoCall::Write(vec![write])))
    }
}

/// Reads one host of its owner.
#[derive(Debug, PartialEq)]
pub struct GetHostOperation {
    host_id: Ulid,
    caller: UserId,
}

impl Operation for GetHostOperation {
    type Output = EnrolledHostRecord;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<EnrolledHostRecord>, VfsError> {
        Ok(Next::Call(state_read(&[VfsKey::Host(self.host_id)])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<EnrolledHostRecord>, VfsError> {
        let [row] = aruna_core::rows::values::<1>(result)?;
        let host = record_of::<EnrolledHostRecord>(row.as_ref())?.ok_or(VfsError::NotFound)?;
        match host.owner == self.caller {
            true => Ok(Next::Done(host)),
            false => Err(VfsError::NotFound),
        }
    }
}

impl GetHostOperation {
    pub fn new(host_id: Ulid, caller: UserId) -> Self {
        Self { host_id, caller }
    }
}

/// Reads one host row whoever owns it; `None` when it was never enrolled.
#[derive(Debug, PartialEq)]
pub struct LookupHostOperation {
    host_id: Ulid,
}

impl Operation for LookupHostOperation {
    type Output = Option<EnrolledHostRecord>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<EnrolledHostRecord>>, VfsError> {
        Ok(Next::Call(state_read(&[VfsKey::Host(self.host_id)])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<EnrolledHostRecord>>, VfsError> {
        let [row] = aruna_core::rows::values::<1>(result)?;
        Ok(Next::Done(record_of::<EnrolledHostRecord>(row.as_ref())?))
    }
}

impl LookupHostOperation {
    pub fn new(host_id: Ulid) -> Self {
        Self { host_id }
    }
}

/// One page of a caller's rows and where the next one starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminPage<T> {
    pub items: Vec<T>,
    pub next: Option<Ulid>,
}

/// The owner and host of a listed row.
pub trait OwnedRow: VfsRecord {
    const TAG: u8;
    fn owner(&self) -> UserId;
    fn host(&self) -> Ulid;
    fn row_id(&self) -> Ulid;
    /// A revoked row stays as a tombstone and is never listed.
    fn active(&self) -> bool {
        true
    }
}

impl OwnedRow for EnrolledHostRecord {
    const TAG: u8 = HOST_TAG;
    fn owner(&self) -> UserId {
        self.owner
    }
    fn host(&self) -> Ulid {
        self.host_id
    }
    fn row_id(&self) -> Ulid {
        self.host_id
    }
}

impl OwnedRow for NfsMountBinding {
    const TAG: u8 = MOUNT_TAG;
    fn owner(&self) -> UserId {
        self.owner
    }
    fn host(&self) -> Ulid {
        self.host_id
    }
    fn row_id(&self) -> Ulid {
        self.mount_id
    }
    fn active(&self) -> bool {
        self.revoked_at_ms.is_none()
    }
}

/// Pages through the rows of one tag, keeping those matching owner and optional host filter.
#[derive(Debug, PartialEq)]
pub struct OwnedRowsOperation<T> {
    tag: u8,
    caller: UserId,
    host_id: Option<Ulid>,
    after: Option<Ulid>,
    limit: usize,
    found: Vec<T>,
}

/// Lists a caller's hosts; see [`OwnedRowsOperation`].
pub type ListHostsOperation = OwnedRowsOperation<EnrolledHostRecord>;

impl<T> Operation for OwnedRowsOperation<T>
where
    T: OwnedRow + Send + std::fmt::Debug + PartialEq + 'static,
{
    type Output = AdminPage<T>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<AdminPage<T>>, VfsError> {
        Ok(Next::Call(self.page()))
    }

    /// Keeps reading pages until one holds a caller's row or the rows end.
    fn next(&mut self, result: IoResult) -> Result<Next<AdminPage<T>>, VfsError> {
        let (rows, next) = result.page()?;
        let full = rows.len() >= self.limit;
        for (_, value) in rows {
            let Some(row) = record_of::<T>(Some(&value))? else {
                continue;
            };
            self.after = Some(row.row_id());
            let host = self.host_id.is_none_or(|host_id| row.host() == host_id);
            if row.active() && row.owner() == self.caller && host {
                self.found.push(row);
            }
        }
        let more = next.is_some() && full;
        if self.found.is_empty() && more {
            return Ok(Next::Call(self.page()));
        }
        Ok(Next::Done(AdminPage {
            items: std::mem::take(&mut self.found),
            next: more.then_some(self.after).flatten(),
        }))
    }
}

impl<T: OwnedRow> OwnedRowsOperation<T> {
    pub fn new(caller: UserId, host_id: Option<Ulid>, after: Option<Ulid>, limit: usize) -> Self {
        Self {
            tag: T::TAG,
            caller,
            host_id,
            after,
            limit: limit.clamp(1, STATE_PAGE),
            found: Vec::new(),
        }
    }

    fn page(&self) -> IoCall {
        let after = self
            .after
            .map(|id| Key::from([&[self.tag][..], &id.to_bytes()].concat()));
        state_page(vec![self.tag], after, self.limit)
    }
}

/// Finds the first unrevoked enrolled host carrying a certificate SPKI SHA-256 fingerprint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FindHostOperation {
    fingerprint: [u8; 32],
    after: Option<Key>,
}

impl Operation for FindHostOperation {
    type Output = Option<EnrolledHostRecord>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<EnrolledHostRecord>>, VfsError> {
        Ok(Next::Call(self.page()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<EnrolledHostRecord>>, VfsError> {
        let (rows, next) = result.page()?;
        let full = rows.len() >= STATE_PAGE;
        for (key, value) in rows {
            self.after = Some(key);
            let Some(host) = record_of::<EnrolledHostRecord>(Some(&value))? else {
                continue;
            };
            if host.revoked_at_ms.is_none() && host.fingerprints.contains(&self.fingerprint) {
                return Ok(Next::Done(Some(host)));
            }
        }
        if next.is_none() || !full {
            return Ok(Next::Done(None));
        }
        Ok(Next::Call(self.page()))
    }
}

impl FindHostOperation {
    pub fn new(fingerprint: [u8; 32]) -> Self {
        Self {
            fingerprint,
            after: None,
        }
    }

    fn page(&self) -> IoCall {
        state_page(vec![HOST_TAG], self.after.clone(), STATE_PAGE)
    }
}

/// Finds the one unrevoked enrolled host whose networks hold a loopback peer. A peer on any
/// other address, or one that several hosts' networks hold, finds no host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoopbackHostOperation {
    peer: IpAddr,
    after: Option<Key>,
    found: Option<EnrolledHostRecord>,
}

impl Operation for LoopbackHostOperation {
    type Output = Option<EnrolledHostRecord>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<EnrolledHostRecord>>, VfsError> {
        if !self.peer.to_canonical().is_loopback() {
            return Ok(Next::Done(None));
        }
        Ok(Next::Call(self.page()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<EnrolledHostRecord>>, VfsError> {
        let (rows, next) = result.page()?;
        let full = rows.len() >= STATE_PAGE;
        let peer = self.peer.to_canonical();
        for (key, value) in rows {
            self.after = Some(key);
            let Some(host) = record_of::<EnrolledHostRecord>(Some(&value))? else {
                continue;
            };
            let mut networks = host.allowed_networks.iter();
            if host.revoked_at_ms.is_some() || !networks.any(|net| network_holds(net, peer)) {
                continue;
            }
            // A second match is ambiguous, so the lookup fails closed.
            if self.found.replace(host).is_some() {
                return Ok(Next::Done(None));
            }
        }
        if next.is_none() || !full {
            return Ok(Next::Done(self.found.take()));
        }
        Ok(Next::Call(self.page()))
    }
}

impl LoopbackHostOperation {
    pub fn new(peer: IpAddr) -> Self {
        Self {
            peer,
            after: None,
            found: None,
        }
    }

    fn page(&self) -> IoCall {
        state_page(vec![HOST_TAG], self.after.clone(), STATE_PAGE)
    }
}

/// Whether `text` is a network in CIDR notation, such as `10.0.0.0/8` or `fd00::/8`.
pub fn valid_network(text: &str) -> bool {
    let Some((address, prefix)) = text.split_once('/') else {
        return false;
    };
    let (Ok(address), Ok(prefix)) = (address.parse::<IpAddr>(), prefix.parse::<u8>()) else {
        return false;
    };
    match address {
        IpAddr::V4(_) => prefix <= 32,
        IpAddr::V6(_) => prefix <= 128,
    }
}

pub(crate) fn check_networks(networks: &[String]) -> Result<(), VfsError> {
    match networks.iter().all(|network| valid_network(network)) {
        true => Ok(()),
        false => Err(VfsError::InvalidName),
    }
}

/// The host row of `host_id`, live and owned by `caller`.
pub(crate) fn owned_host(
    value: Option<&Value>,
    caller: UserId,
) -> Result<EnrolledHostRecord, VfsError> {
    let host = record_of::<EnrolledHostRecord>(value)?.ok_or(VfsError::NotFound)?;
    if host.revoked_at_ms.is_some() {
        return Err(VfsError::NotFound);
    }
    match host.owner == caller {
        true => Ok(host),
        false => Err(VfsError::Denied),
    }
}

/// The host row of `host_id`, live and enrolled as a trusted worker pool.
pub(crate) fn pool_host(value: Option<&Value>) -> Result<EnrolledHostRecord, VfsError> {
    let host = record_of::<EnrolledHostRecord>(value)?.ok_or(VfsError::NotFound)?;
    match host.worker_pool && host.revoked_at_ms.is_none() {
        true => Ok(host),
        false => Err(VfsError::Denied),
    }
}

/// Pages through every host row; a key an unrevoked other host holds refuses with `Exists`.
/// The pages are read inside the writing transaction, so a concurrent claim conflicts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct KeyScan {
    after: Option<Key>,
}

impl KeyScan {
    fn page(&self) -> IoCall {
        state_page(vec![HOST_TAG], self.after.clone(), STATE_PAGE)
    }

    /// Whether every host row was read.
    fn read(&mut self, result: IoResult, own: Ulid, keys: &[[u8; 32]]) -> Result<bool, VfsError> {
        let (rows, next) = result.page()?;
        let full = rows.len() >= STATE_PAGE;
        for (key, value) in rows {
            self.after = Some(key);
            let Some(host) = record_of::<EnrolledHostRecord>(Some(&value))? else {
                continue;
            };
            let live = host.host_id != own && host.revoked_at_ms.is_none();
            if live && host.fingerprints.iter().any(|held| keys.contains(held)) {
                return Err(VfsError::Exists);
            }
        }
        Ok(next.is_none() || !full)
    }
}

/// A new enrollment names exactly the one key whose possession it proved.
fn check_single(fingerprints: &[[u8; 32]], proven: &[u8; 32]) -> Result<(), VfsError> {
    match fingerprints == [*proven] {
        true => Ok(()),
        false => Err(VfsError::Denied),
    }
}

/// A host's proof of possession must name one of its accepted certificate keys.
fn check_proof(fingerprints: &[[u8; 32]], proven: &[u8; 32]) -> Result<(), VfsError> {
    match fingerprints.contains(proven) {
        true => Ok(()),
        false => Err(VfsError::Denied),
    }
}

/// Whether `network` in CIDR notation contains `address`.
fn network_holds(network: &str, address: IpAddr) -> bool {
    let Some((base, prefix)) = network.split_once('/') else {
        return false;
    };
    let (Ok(base), Ok(prefix)) = (base.parse::<IpAddr>(), prefix.parse::<u32>()) else {
        return false;
    };
    match (base, address) {
        (IpAddr::V4(base), IpAddr::V4(address)) if prefix <= 32 => {
            let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
            u32::from(base) & mask == u32::from(address) & mask
        }
        (IpAddr::V6(base), IpAddr::V6(address)) if prefix <= 128 => {
            let mask = u128::MAX.checked_shl(128 - prefix).unwrap_or(0);
            u128::from(base) & mask == u128::from(address) & mask
        }
        _ => false,
    }
}

#[cfg(test)]
#[path = "hosts_tests.rs"]
pub(crate) mod tests;
