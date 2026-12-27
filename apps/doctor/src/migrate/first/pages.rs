//! Finds the input pages only removed job families name, so the migration deletes them with
//! their families as a runtime prune would, and the layout 1 pages no family here names.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::keyspaces::INPUT_PAGE_KEYSPACE;
use aruna_core::structs::execution::job::family::{
    JobFamilyRecord, JobRecordEnvelope, SubmissionId,
};
use aruna_core::structs::execution::job::pages::{InputPage, PageManifest, encoded_digest};
use aruna_core::structs::execution::job::record_keys::submission_prefix;
use aruna_ops_work::jobs::records::pages::page_key;
use aruna_ops_work::jobs::records::prune::pages::{Chain, PageOwners};
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, Readable};

use super::families::exact;
use super::{compute, decode_error, row_note, session_refs};
use crate::explorer::ExplorerError;

/// Keys of the input pages that only the records in `removed` name, among the chains every
/// family of their submissions names. `rewrites` are the upgraded records of families that stay.
pub(super) fn owned_pages(
    db: &OptimisticTxDatabase,
    records: &OptimisticTxKeyspace,
    removed: &BTreeSet<Vec<u8>>,
    rewrites: &[(Vec<u8>, Vec<u8>)],
) -> Result<Vec<Vec<u8>>, ExplorerError> {
    let rewrites: BTreeMap<&[u8], &[u8]> = rewrites
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    let submissions: BTreeSet<[u8; 32]> = removed
        .iter()
        .filter_map(|key| key.get(..32)?.try_into().ok())
        .collect();
    let pages = db.keyspace(INPUT_PAGE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let read = db.read_tx();
    let mut keys = Vec::new();
    for submission in submissions.into_iter().map(SubmissionId) {
        let mut owners = PageOwners::default();
        for entry in read.prefix(records, submission_prefix(submission)) {
            let (key, stored) = entry.into_inner()?;
            let value = rewrites.get(key.as_ref()).copied().unwrap_or(&stored);
            let Some(manifest) = manifest(value) else {
                continue;
            };
            let mut chain = Chain::new(manifest, removed.contains(key.as_ref()));
            while let Some(digest) = chain.pending() {
                let row_key = page_key(&submission, &digest);
                let page = match read.get(&pages, &row_key)? {
                    Some(row) => known_page(&row, &digest).map(|(page, _)| Some(page)),
                    None => Some(None),
                };
                let page = page.ok_or_else(|| {
                    decode_error(INPUT_PAGE_KEYSPACE, &row_key, "matches no known shape")
                })?;
                chain.read(page.as_ref());
            }
            owners.add(chain);
        }
        keys.extend(
            owners
                .owned()
                .map(|digest| page_key(&submission, digest).to_vec()),
        );
    }
    Ok(keys)
}

/// Keys of the layout 1 pages the current release cannot read that no removed family owns, such
/// as the pages an ingress keeps for a holder. Their grants predate the session, and their
/// families go at this upgrade on the nodes that hold them. A page of no known shape is noted.
pub(super) fn stale_pages(
    db: &OptimisticTxDatabase,
    removed: Option<&BTreeSet<Vec<u8>>>,
    unknown: &mut Vec<String>,
) -> Result<Vec<Vec<u8>>, ExplorerError> {
    let pages = db.keyspace(INPUT_PAGE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let mut stale = Vec::new();
    for entry in db.read_tx().iter(&pages) {
        let (key, value) = entry.into_inner()?;
        if removed.is_some_and(|keys| keys.contains(key.as_ref())) {
            continue;
        }
        // A page key is its submission and the digest of the page's stored bytes.
        let digest = key
            .get(32..)
            .and_then(|digest| <[u8; 32]>::try_from(digest).ok());
        match digest.and_then(|digest| known_page(&value, &digest)) {
            Some((_, false)) => {}
            Some((_, true)) => stale.push(key.to_vec()),
            None => unknown.push(row_note(
                INPUT_PAGE_KEYSPACE,
                &key,
                "matches no known shape",
            )),
        }
    }
    Ok(stale)
}

/// A stored page read into the current shape, and whether layout 1 stored it before the session
/// of its read grants. All its stored bytes must hash to the digest it is kept under, and either
/// shape must read all of them. The current shape must also encode back to that digest.
fn known_page(row: &[u8], digest: &[u8; 32]) -> Option<(InputPage, bool)> {
    if encoded_digest(row) != *digest {
        return None;
    }
    if let Some(page) = exact::<InputPage>(row)
        && page.digest().is_ok_and(|canonical| canonical == *digest)
    {
        return Some((page, false));
    }
    let page = session_refs::decode::<InputPage>(row, session_refs::LAYOUT_ONE).ok()?;
    Some((page, true))
}

/// The page manifest a spec or launch names, read in the current or the alpha.206 layout. The
/// alpha.134 layout predates pages.
fn manifest(value: &[u8]) -> Option<PageManifest> {
    let Some(envelope) = exact::<JobRecordEnvelope>(value) else {
        return compute::input_pages(value);
    };
    match envelope.record {
        JobFamilyRecord::Spec(spec) => spec.input_pages,
        JobFamilyRecord::Launch(launch) => launch.input_pages,
        _ => None,
    }
}
