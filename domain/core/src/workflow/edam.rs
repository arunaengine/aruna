//! Embedded EDAM format ontology lookup, search and cursor pagination.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::OnceLock;

/// Format branch of EDAM, released under CC BY-SA 4.0; see LICENSE-EDAM.
const FORMATS_TSV: &str = include_str!("edam_formats.tsv");

/// Base IRI prefix for canonical EDAM term URIs.
pub const EDAM_PREFIX: &str = "http://edamontology.org/";
/// Maximum EDAM format terms returned per page.
pub const MAX_EDAM_LIMIT: usize = 500;

/// One non-deprecated EDAM format term.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdamFormat {
    pub id: String,
    pub uri: String,
    pub label: String,
    pub parents: Vec<String>,
}

/// One page of matching EDAM format terms.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdamFormatPage {
    pub items: Vec<&'static EdamFormat>,
    pub next_cursor: Option<String>,
    pub total: usize,
}

struct ParsedCatalog {
    release: String,
    formats: Vec<EdamFormat>,
}

fn catalog() -> &'static ParsedCatalog {
    static CATALOG: OnceLock<ParsedCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| parse_catalog(FORMATS_TSV))
}

fn parse_catalog(text: &str) -> ParsedCatalog {
    let mut release = String::new();
    let mut formats = Vec::new();
    for line in text.lines() {
        if let Some(comment) = line.strip_prefix("# EDAM ") {
            release = comment.split(' ').next().unwrap_or_default().to_owned();
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let mut columns = line.split('\t');
        let (Some(id), Some(label)) = (columns.next(), columns.next()) else {
            continue;
        };
        if !id.starts_with("format_") {
            continue;
        }
        let parents = columns
            .next()
            .unwrap_or_default()
            .split_whitespace()
            .map(str::to_owned)
            .collect();
        formats.push(EdamFormat {
            id: id.to_owned(),
            uri: format!("{EDAM_PREFIX}{id}"),
            label: label.to_owned(),
            parents,
        });
    }
    formats.sort_by(|left, right| left.id.cmp(&right.id));
    ParsedCatalog { release, formats }
}

/// The embedded EDAM release tag, such as `1.25.20260626T1230Z`.
pub fn edam_release() -> &'static str {
    &catalog().release
}

/// All embedded EDAM format terms, sorted by short identifier.
pub fn edam_formats() -> &'static [EdamFormat] {
    &catalog().formats
}

/// Searches EDAM format terms by case-insensitive whitespace words and pages by exclusive `id`.
pub fn search_formats(query: Option<&str>, cursor: Option<&str>, limit: usize) -> EdamFormatPage {
    let words: Vec<String> = query
        .unwrap_or_default()
        .split_whitespace()
        .map(str::to_lowercase)
        .collect();
    let matches: Vec<&'static EdamFormat> = edam_formats()
        .iter()
        .filter(|term| matches_words(term, &words))
        .collect();
    let total = matches.len();
    let mut rest = matches
        .into_iter()
        .filter(|term| cursor.is_none_or(|after| term.id.as_str() > after))
        .peekable();
    let cap = limit.clamp(1, MAX_EDAM_LIMIT);
    let mut items = Vec::with_capacity(cap.min(total));
    let mut last = None;
    while items.len() < cap {
        let Some(term) = rest.next() else {
            break;
        };
        last = Some(term.id.clone());
        items.push(term);
    }
    let next_cursor = rest.peek().and(last);
    EdamFormatPage {
        items,
        next_cursor,
        total,
    }
}

fn matches_words(term: &EdamFormat, words: &[String]) -> bool {
    if words.is_empty() {
        return true;
    }
    let id = term.id.to_lowercase();
    let uri = term.uri.to_lowercase();
    let label = term.label.to_lowercase();
    words
        .iter()
        .all(|word| id.contains(word) || uri.contains(word) || label.contains(word))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_embedded_formats() {
        assert_eq!(edam_release(), "1.25.20260626T1230Z");
        let formats = edam_formats();
        assert_eq!(formats.len(), 633);
        let bam = formats
            .iter()
            .find(|term| term.id == "format_2572")
            .expect("BAM format present");
        assert_eq!(bam.label, "BAM");
        assert_eq!(bam.uri, "http://edamontology.org/format_2572");
        assert_eq!(bam.parents, ["format_2057", "format_2333", "format_2920"]);
    }

    #[test]
    fn filters_and_pages() {
        let fastq = search_formats(Some("fastq"), None, 50);
        assert!(fastq.total >= 1);
        assert!(fastq.items.iter().any(|term| term.id == "format_1930"));

        let first = search_formats(None, None, 2);
        assert_eq!(first.total, 633);
        assert_eq!(first.items.len(), 2);
        let cursor = first.next_cursor.as_deref().expect("cursor after page 1");
        assert_eq!(cursor, first.items[1].id);

        let second = search_formats(None, Some(cursor), 2);
        assert_eq!(second.total, 633);
        assert_eq!(second.items.len(), 2);
        assert!(second.items[0].id.as_str() > cursor);

        let multi = search_formats(Some("format_2572 bam"), None, 10);
        assert_eq!(multi.total, 1);
        assert_eq!(multi.items[0].id, "format_2572");
        assert_eq!(multi.next_cursor, None);
    }
}
