//! Lists the links of each document in few rows, where the old node had a row for each link.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{Fate, NewRows, RowError, Run};
use aruna_core::keyspaces::IRI_INDEX_KEYSPACE;
use aruna_core::storage_entries::iri_reference_document;
use aruna_core::types::Key;
use aruna_ops_data::metadata::iri_index::list_rows;
use commonstorage::backup::BackupError;
use ulid::Ulid;

/// Gathers the postings that the keyspace `name` holds for a document, whose rows follow each other.
pub(super) fn list_postings(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    let mut listed: Option<(Ulid, Vec<Key>)> = None;
    run.each_row(name, |new, key, value| {
        let Some((document_id, posting)) = key.split_first_chunk() else {
            return Err(RowError::unreadable("its key is too short"));
        };
        let document_id = Ulid::from_bytes(*document_id);
        if iri_reference_document(posting) != Some(document_id) || !value.is_empty() {
            return Err(RowError::unreadable("it names no posting of its document"));
        }
        if old.get(IRI_INDEX_KEYSPACE, posting)?.is_none() {
            return Err(RowError::unreadable("the posting it names has no row"));
        }
        match &mut listed {
            Some((document, postings)) if *document == document_id => postings.push(posting.into()),
            _ => {
                let done = listed.replace((document_id, vec![posting.into()]));
                write_list(new, done)?;
            }
        }
        Ok(Fate::Rewritten)
    })?;
    write_list(&mut run.new, listed)
}

fn write_list(new: &mut NewRows, listed: Option<(Ulid, Vec<Key>)>) -> Result<(), BackupError> {
    let Some((document_id, postings)) = listed else {
        return Ok(());
    };
    for entry in list_rows(document_id, &postings) {
        new.write_entry(entry)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::tests::OldFolder;
    use super::*;
    use crate::bundle::tests::insert;
    use crate::copy::tests::node_rows;
    use crate::tests::fixtures::{named_kind, open_database};
    use aruna_core::keyspaces::DOCUMENT_IRI_KEYSPACE;
    use std::collections::{BTreeMap, BTreeSet};

    /// The rows of the index that the new list rows name, as the node reads them.
    fn listed(rows: &crate::copy::tests::NodeRows) -> BTreeSet<Vec<u8>> {
        let postings = rows.iter().flat_map(|((_, key), value)| {
            let (document, number) = key.split_at(16);
            assert_eq!(number.len(), 4);
            assert!(!value.is_empty() && value.len().is_multiple_of(64));
            let postings = value.chunks(64);
            postings.map(move |posting| [posting, document].concat())
        });
        postings.collect()
    }

    #[test]
    fn lists_every_posting() {
        for (number, expected) in [(1, 253), (2, 253), (3, 273), (4, 313), (5, 293), (6, 217)] {
            let old = OldFolder::new(named_kind(), number);
            let new = old.step(DOCUMENT_IRI_KEYSPACE);
            assert_eq!(new.unreadable, Vec::<String>::new());
            let index = node_rows(&old.from).into_keys();
            let index = index.filter(|(space, _)| space == IRI_INDEX_KEYSPACE);
            let index: BTreeSet<_> = index.map(|(_, key)| key).collect();
            assert_eq!(index.len(), expected);
            assert_eq!(listed(&new.rows), index);
        }
    }

    #[test]
    fn splits_long_lists() {
        let old = OldFolder::new(named_kind(), 1);
        let document = Ulid::from_parts(1, 1).to_bytes();
        let database = open_database(&old.from);
        for number in 0..1025_u32 {
            let posting = [&[0; 60][..], &number.to_be_bytes(), &document].concat();
            insert(&database, IRI_INDEX_KEYSPACE, &posting, b"");
            let key = [&document[..], &posting].concat();
            insert(&database, DOCUMENT_IRI_KEYSPACE, &key, b"");
        }
        drop(database);
        let rows = old.step(DOCUMENT_IRI_KEYSPACE).rows;
        let sizes: BTreeMap<_, _> = rows
            .iter()
            .filter(|((_, key), _)| key.starts_with(&document))
            .map(|((_, key), value)| (key[16..].to_vec(), value.len() / 64))
            .collect();
        let expected = [(vec![0; 4], 1024), (vec![0, 0, 0, 1], 1)];
        assert_eq!(sizes, BTreeMap::from(expected));
    }

    #[test]
    fn refuses_lost_postings() {
        let old = OldFolder::new(named_kind(), 1);
        let document = Ulid::from_parts(1, 1).to_bytes();
        let key = [&document[..], &[0; 64], &document].concat();
        insert(&open_database(&old.from), DOCUMENT_IRI_KEYSPACE, &key, b"");
        let odd = old.step(DOCUMENT_IRI_KEYSPACE).unreadable;
        assert!(
            odd[0].starts_with("1 rows") && odd[0].contains("has no row"),
            "{odd:?}"
        );
    }
}
